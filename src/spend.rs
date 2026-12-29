use std::{
    collections::HashMap,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::http::StatusCode;
use serde::{Deserialize, de::DeserializeOwned};

use crate::{telemetry::Faults, upstream::Failure};

#[derive(Deserialize)]
struct Scopes<T> {
    app: HashMap<String, T>,
    provider: HashMap<String, T>,
}

#[derive(Deserialize)]
struct Cap {
    period: String,
    hard: Option<u64>,
    token_hard: Option<u64>,
    reserve_micro_usd: Option<u64>,
}

#[derive(Deserialize)]
struct Snapshot {
    recorded_at: u64,
    #[serde(default)]
    priced_request_ids: std::collections::HashSet<String>,
    periods: HashMap<String, Period>,
}

#[derive(Deserialize)]
struct Period {
    start: u64,
    end: u64,
    app_tokens: Option<HashMap<String, u64>>,
    #[serde(flatten)]
    totals: Scopes<u64>,
}

// A reservation is an optional operator-supplied upper bound per attempt.
// The live request stamps the marker at response completion. Hold a
// conservative tail for delayed/unknown usage, or retire on explicit pricing.
pub struct Ledger {
    rows: tokio::sync::Mutex<HashMap<String, Liability>>,
    faults: Faults<&'static str>,
}
impl Default for Ledger {
    fn default() -> Self {
        Self {
            rows: Default::default(),
            faults: Faults::new(),
        }
    }
}
#[derive(Default)]
pub struct Completion(std::sync::Arc<std::sync::OnceLock<std::time::Instant>>);
impl Drop for Completion {
    fn drop(&mut self) {
        let _ = self.0.set(std::time::Instant::now());
    }
}
struct Liability {
    app: String,
    provider: String,
    amounts: [u64; 2],
    finished: std::sync::Arc<std::sync::OnceLock<std::time::Instant>>,
}
impl Cap {
    fn bound(&self) -> u64 {
        if self.hard.is_some() {
            self.reserve_micro_usd.unwrap_or(0)
        } else {
            0
        }
    }
}
impl Ledger {
    /// Callers only learn that the ledger is unavailable. The log says why.
    fn unavailable(&self, subject: &str, reason: &'static str) -> Failure {
        if self.faults.set(subject, Some(reason)) {
            eprintln!("svincolo: spending ledger unavailable: {subject} {reason}");
        }
        Failure {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "spend_state_unavailable",
            message: "The spending ledger is unavailable.",
            reached: "false",
            retry_after: Some(30),
        }
    }

    fn available(&self, subject: &str) {
        if self.faults.set(subject, None) {
            eprintln!("svincolo: spending ledger available again: {subject}");
        }
    }

    async fn read<T: DeserializeOwned>(&self, dir: &Path, name: &str) -> Result<T, Failure> {
        let bytes = tokio::fs::read(dir.join(name)).await.map_err(|error| {
            let missing = error.kind() == std::io::ErrorKind::NotFound;
            self.unavailable(
                name,
                if missing {
                    "is missing"
                } else {
                    "is unreadable"
                },
            )
        })?;
        serde_json::from_slice(&bytes).map_err(|_| self.unavailable(name, "is malformed"))
    }

    pub async fn check(
        &self,
        dir: &Path,
        app: &str,
        provider: &str,
        request_id: &str,
        marker: &Completion,
        deadline: tokio::time::Instant,
    ) -> Result<(), Failure> {
        let limits: Scopes<Cap> = self.read(dir, "limits.json").await?;
        self.available("limits.json");
        let caps = [
            limits
                .app
                .get(app)
                .filter(|cap| cap.hard.is_some() || cap.token_hard.is_some()),
            limits
                .provider
                .get(provider)
                .filter(|cap| cap.hard.is_some()),
        ];
        if caps.iter().all(Option::is_none) {
            return Ok(());
        }
        let bounds = caps.map(|c| c.map_or(0, Cap::bound));
        // Serialize only installations that explicitly use reservations. Read
        // after locking so a competing task cannot reconcile against newer totals
        // while this task is making its decision from an older snapshot.
        let mut liabilities = if bounds != [0, 0] {
            Some(self.rows.lock().await)
        } else {
            None
        };
        const USAGE: &str = "usage.json";
        let state: Snapshot = self.read(dir, USAGE).await?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        // The collector may run on a host whose clock is slightly ahead.
        if state.recorded_at > now + 5 {
            return Err(self.unavailable(USAGE, "is ahead of this clock"));
        }
        if now.saturating_sub(state.recorded_at) > 120 {
            return Err(self.unavailable(USAGE, "is older than 120 seconds"));
        }
        self.available(USAGE);
        let mut pending = [0u64; 2];
        if let Some(rows) = liabilities.as_mut() {
            rows.retain(|id, row| {
                if state.priced_request_ids.contains(id) {
                    return false;
                }
                if row
                    .finished
                    .get()
                    .is_some_and(|at| at.elapsed().as_secs() >= 600)
                {
                    return false;
                }
                if row.app == app {
                    pending[0] = pending[0].saturating_add(row.amounts[0]);
                }
                if row.provider == provider {
                    pending[1] = pending[1].saturating_add(row.amounts[1]);
                }
                true
            });
        }
        let mut wait = 0;
        let mut exhausted = false;
        let mut token_stop = false;
        let mut app_stop = false;
        for (i, cap) in caps.into_iter().enumerate() {
            let Some(cap) = cap else { continue };
            // Other periods can be fine, so each has its own state.
            let subject = format!("{USAGE} period {}", cap.period);
            let period = state
                .periods
                .get(&cap.period)
                .ok_or_else(|| self.unavailable(&subject, "is missing"))?;
            if !(period.start..period.end).contains(&now) {
                return Err(self.unavailable(&subject, "does not cover the current time"));
            }
            self.available(&subject);
            let used = if i == 0 {
                period.totals.app.get(app)
            } else {
                period.totals.provider.get(provider)
            }
            .copied()
            .unwrap_or(0);
            if i == 0
                && let Some(max) = cap.token_hard
            {
                let subject = format!("{subject} app_tokens");
                let tokens = period
                    .app_tokens
                    .as_ref()
                    .ok_or_else(|| self.unavailable(&subject, "is missing"))?
                    .get(app)
                    .copied()
                    .unwrap_or(0);
                self.available(&subject);
                if tokens >= max {
                    exhausted = true;
                    token_stop = true;
                    wait = wait.max(period.end - now);
                }
            }
            if let Some(max) = cap.hard {
                if used >= max {
                    exhausted = true;
                    wait = wait.max(period.end - now);
                } else if bounds[i] > 0
                    && u128::from(used) + u128::from(pending[i]) + u128::from(bounds[i])
                        > u128::from(max)
                {
                    // Without other requests, waiting frees nothing.
                    exhausted |= pending[i] == 0;
                    wait = wait.max(30.min(period.end - now));
                }
            }
            app_stop |= i == 0 && wait > 0;
        }
        if wait > 0 {
            return Err(Failure {
                status: StatusCode::PAYMENT_REQUIRED,
                code: if token_stop {
                    "token_cap_reached"
                } else if !app_stop {
                    "provider_spend_cap_reached"
                } else {
                    "spend_cap_reached"
                },
                message: if token_stop {
                    "The application token quota was reached."
                } else if !exhausted {
                    "Requests in progress already reserve the remaining budget; retry shortly."
                } else {
                    "An application or provider spending cap was reached."
                },
                reached: "false",
                retry_after: Some(wait),
            });
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Failure::timeout("false"));
        }
        if let Some(mut rows) = liabilities {
            const TABLE: &str = "reservation table";
            const LIMIT: usize = 32768;
            if rows.len() >= LIMIT && !rows.contains_key(request_id) {
                return Err(self.unavailable(TABLE, "is full"));
            }
            // A full table gains and loses single rows all the time.
            if rows.len() < LIMIT / 2 {
                self.available(TABLE);
            }
            let row = rows
                .entry(request_id.to_owned())
                .or_insert_with(|| Liability {
                    app: app.into(),
                    provider: provider.into(),
                    amounts: [0, 0],
                    finished: marker.0.clone(),
                });
            row.finished = marker.0.clone();
            for (sum, bound) in row.amounts.iter_mut().zip(bounds) {
                *sum = sum.saturating_add(bound);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn check(dir: &Path, app: &str, provider: &str) -> Result<(), Failure> {
        Ledger::default()
            .check(
                dir,
                app,
                provider,
                "test",
                &Completion::default(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            )
            .await
    }
    #[tokio::test]
    async fn reservations_are_atomic_and_retired_by_priced_ids() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let policy = json!({"app":{"a":{"period":"day","hard":10,"reserve_micro_usd":6,"token_hard":10}},"provider":{}});
        std::fs::write(dir.path().join("limits.json"), policy.to_string()).unwrap();
        let publish = |tokens, ids: Vec<&str>| {
            let snapshot = json!({"recorded_at":now,"priced_request_ids":ids,"periods":{"day":{"start":now-1,"end":now+300,"app":{"a":1},"provider":{},"app_tokens":{"a":tokens}}}});
            std::fs::write(dir.path().join("usage.json"), snapshot.to_string()).unwrap();
        };
        let ledger = Ledger::default();
        let marker = Completion::default();
        publish(0, vec![]);
        let call = |id| {
            ledger.check(
                dir.path(),
                "a",
                "p",
                id,
                &marker,
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            )
        };
        assert!(
            ledger
                .check(
                    dir.path(),
                    "a",
                    "p",
                    "late",
                    &marker,
                    tokio::time::Instant::now()
                )
                .await
                .is_err()
        );
        assert!(ledger.rows.lock().await.is_empty());
        let (a, b) = tokio::join!(call("first"), call("next"));
        assert_ne!(a.is_ok(), b.is_ok());
        let refused = a.and(b).err().unwrap();
        assert_eq!(refused.code, "spend_cap_reached");
        assert_eq!(refused.retry_after, Some(30));
        assert!(refused.message.contains("in progress"));
        publish(0, vec!["first", "next"]);
        assert!(call("third").await.is_ok());
        publish(10, vec!["third"]);
        assert_eq!(
            call("fourth").await.err().unwrap().code,
            "token_cap_reached"
        );
    }

    #[tokio::test]
    async fn checks_both_scopes_at_equality_and_ignores_soft_only_rules() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let limits = json!({"app":{"app-a":{"hard":25,"period":"day"},"soft":{"soft":1,"hard":null,"period":"week"}},
                            "provider":{"cloud":{"hard":50,"period":"month"}}});
        let period =
            json!({"start":now-60,"end":now+120,"app":{"app-a":25},"provider":{"cloud":50}});
        std::fs::write(path.join("limits.json"), limits.to_string()).unwrap();
        let snapshot = json!({"recorded_at":now,"periods":{"day":period,"month":period}});
        std::fs::write(path.join("usage.json"), snapshot.to_string()).unwrap();
        for (caller, provider) in [("app-a", "local"), ("soft", "cloud")] {
            let error = check(path, caller, provider).await.err().unwrap();
            assert_eq!(error.status, StatusCode::PAYMENT_REQUIRED);
            assert_eq!(error.reached, "false");
            assert_eq!(
                error.code,
                if caller == "soft" {
                    "provider_spend_cap_reached"
                } else {
                    "spend_cap_reached"
                }
            );
            assert!(error.retry_after.is_some());
            assert!(error.message.ends_with("spending cap was reached."));
        }
        assert!(check(path, "soft", "local").await.is_ok());
        // Only a snapshot in this range is trusted, whatever it then decides.
        for (recorded_at, trusted) in [
            (now + 3, true),
            (now + 30, false),
            (now - 100, true),
            (now - 121, false),
        ] {
            let snapshot = json!({"recorded_at":recorded_at,"periods":{"day":period}});
            std::fs::write(path.join("usage.json"), snapshot.to_string()).unwrap();
            let status = check(path, "app-a", "local").await.err().unwrap().status;
            assert_eq!(status == StatusCode::PAYMENT_REQUIRED, trusted);
            assert_eq!(status == StatusCode::SERVICE_UNAVAILABLE, !trusted);
        }
        std::fs::remove_file(path.join("usage.json")).unwrap();
        assert!(check(path, "soft", "local").await.is_ok());
        assert_eq!(
            check(path, "app-a", "local").await.err().unwrap().status,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn records_why_the_ledger_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let ledger = Ledger::default();
        let refused = async |file: &str, content: String, subject: &str, reason| {
            std::fs::write(path.join(file), content).unwrap();
            let error = ledger
                .check(
                    path,
                    "a",
                    "p",
                    "id",
                    &Completion::default(),
                    tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                )
                .await
                .err()
                .unwrap();
            assert_eq!(error.message, "The spending ledger is unavailable.");
            // The same reason is no news once it is recorded.
            assert!(!ledger.faults.set(subject, Some(reason)), "{reason}");
        };
        refused("other", String::new(), "limits.json", "is missing").await;
        refused("limits.json", "{".into(), "limits.json", "is malformed").await;
        let limits = json!({"app":{"a":{"period":"day","token_hard":1}},"provider":{}});
        refused(
            "limits.json",
            limits.to_string(),
            "usage.json",
            "is missing",
        )
        .await;
        assert!(!ledger.faults.set("limits.json", None));
        let day = json!({"start":now-9,"end":now-1,"app":{},"provider":{}});
        let open = json!({"start":now-9,"end":now+99,"app":{},"provider":{}});
        for (age, periods, subject, reason) in [
            (-30, json!({}), "usage.json", "is ahead of this clock"),
            (130, json!({}), "usage.json", "is older than 120 seconds"),
            (0, json!({}), "usage.json period day", "is missing"),
            (
                0,
                json!({"day":day}),
                "usage.json period day",
                "does not cover the current time",
            ),
            (
                0,
                json!({"day":open}),
                "usage.json period day app_tokens",
                "is missing",
            ),
        ] {
            let usage = json!({"recorded_at":now as i64 - age,"periods":periods});
            refused("usage.json", usage.to_string(), subject, reason).await;
        }
        assert!(!ledger.faults.set("usage.json", None));
        assert!(!ledger.faults.set("usage.json period day", None));
    }
}

#[cfg(test)]
mod reservation_tests {
    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn active_retry_keeps_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let policy = |hard| {
            std::fs::write(dir.path().join("limits.json"),json!({"app":{"a":{"period":"day","hard":hard,"reserve_micro_usd":6}},"provider":{}}).to_string()).unwrap()
        };
        let publish = |used| {
            std::fs::write(dir.path().join("usage.json"),json!({"recorded_at":now,"periods":{"day":{"start":now-1,"end":now+300,"app":{"a":used},"provider":{}}}}).to_string()).unwrap()
        };
        let ledger = Ledger::default();
        let first = Completion::default();
        let retry = Completion::default();
        let next = Completion::default();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        policy(12);
        publish(0);
        assert!(
            ledger
                .check(dir.path(), "a", "p", "job", &first, deadline)
                .await
                .is_ok()
        );
        assert!(
            ledger
                .check(dir.path(), "a", "p", "job", &retry, deadline)
                .await
                .is_ok()
        );
        publish(1);
        assert!(
            ledger
                .check(dir.path(), "a", "p", "other", &next, deadline)
                .await
                .is_err()
        );
        // Simulate first response completed 601 seconds ago, retry still running.
        first
            .0
            .set(std::time::Instant::now() - std::time::Duration::from_secs(601))
            .unwrap();
        assert!(retry.0.get().is_none());
        assert!(
            ledger
                .check(dir.path(), "a", "p", "other", &next, deadline)
                .await
                .is_err()
        );
    }
}
