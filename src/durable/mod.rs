//! Durable mode uses one admission queue across response modes and replicas.
//! PostgreSQL session ownership distinguishes abandoned calls from live streams.
use super::*;
use axum::http::{HeaderName, request::Parts};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    error::Error as _,
    ops::{Deref, DerefMut},
    sync::{Mutex, Weak},
};
use tokio::sync::{Notify, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tokio_postgres::{Client, Config as Session, Error, NoTls, Row, Statement};

mod result;
mod worker;
pub(super) use worker::{metrics, run};

pub(super) const AUTH: Fault = Fault::local(
    401,
    "caller_key_unknown",
    "A configured caller is required.",
);
pub(super) const OFFLINE: Fault =
    Fault::local(503, "queue_unavailable", "Durable queue unavailable.");
const EXPIRED: Fault = Fault::local(429, "queue_timeout", "Queue deadline expired.");
const INVALID: Fault = Fault::local(400, "invalid_job", "Invalid job parameters.");
const BAD_KEY: Fault = Fault {
    param: Some("Idempotency-Key"),
    ..Fault::local(
        400,
        "invalid_job",
        "Use one Idempotency-Key of 1 to 256 bytes.",
    )
};
const NO_WAIT: Fault = Fault {
    param: Some("x-svincolo-max-wait-ms"),
    ..Fault::local(
        400,
        "invalid_job",
        "x-svincolo-max-wait-ms must be positive in durable mode.",
    )
};
const FULL: Fault = Fault::local(429, "queue_full", "Durable queue capacity exhausted.");
pub(super) const CALLER_FULL: Fault = Fault::local(
    429,
    "queue_full",
    "This caller's share of the durable queue is full.",
);
// The server cancels a statement at this age. Keep it in step with the
// session setting. An operation that outlives it has lost the server.
const STATEMENT_LIMIT: Duration = Duration::from_secs(10);

pub(crate) struct Store {
    // Transactions take the write side. Single statements share the read side,
    // so they pipeline on the connection but can never join a transaction.
    // Use shared() and exclusive() so that a hung operation is noticed.
    db: RwLock<Client>,
    operations: Mutex<Vec<Weak<Instant>>>,
    sql: Statements,
    wake: Notify,
    progress: Mutex<HashMap<String, Weak<Notify>>>,
}
struct Operation<G> {
    db: G,
    _since: Arc<Instant>,
}
impl<G: Deref<Target = Client>> Deref for Operation<G> {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.db
    }
}
impl<G: DerefMut<Target = Client>> DerefMut for Operation<G> {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.db
    }
}
// Every request runs these. Preparing them once saves a round trip and a plan.
struct Statements {
    count: Statement,
    submit: Statement,
    claim: Statement,
    send: Statement,
    head: Statement,
    chunk: Statement,
    finish: Statement,
    recover: Statement,
    status: Statement,
    next: Statement,
}
impl Statements {
    async fn prepare(db: &Client) -> Result<Self, Error> {
        // Until a job finishes, losing its head or chunks in a database crash
        // leaves it uncertain anyway. The finishing commit flushes them all.
        Ok(Self {
            count: db
                .prepare(
                    "SELECT count(*),count(*) FILTER(WHERE actor=$2),
             (SELECT ceil(extract(epoch FROM resume_at-now())*1000)::bigint
              FROM sv_limits WHERE upstream=$1)
             FROM sv_jobs WHERE upstream=$1 AND state='queued' AND deadline>clock_timestamp()",
                )
                .await?,
            submit: db.prepare(include_str!("submit.sql")).await?,
            claim: db.prepare(include_str!("claim.sql")).await?,
            send: db.prepare(include_str!("send.sql")).await?,
            head: db
                .prepare(
                    "UPDATE sv_jobs SET status=$2,headers=$3
             FROM set_config('synchronous_commit','off',true) WHERE id=$1",
                )
                .await?,
            chunk: db
                .prepare(
                    "INSERT INTO sv_chunks SELECT $1::text,$2::integer,$3::bytea
             FROM set_config('synchronous_commit','off',true)",
                )
                .await?,
            finish: db
                .prepare(
                    "UPDATE sv_jobs SET state=$2,finished=now(),payload=NULL,request=NULL WHERE id=$1",
                )
                .await?,
            recover: db
                .prepare(
                    "UPDATE sv_limits SET capacity=least(capacity+1,$2)
             WHERE upstream=$1 AND resume_at<=now() AND capacity<$2",
                )
                .await?,
            status: db
                .prepare(
                    "SELECT state,status,headers,attempts,worker=pg_backend_pid(),
             ceil(extract(epoch FROM greatest(ready,resume_at)-now()))::bigint,
             EXISTS(SELECT FROM sv_chunks WHERE job=id)
             FROM sv_jobs LEFT JOIN sv_limits USING(upstream) WHERE id=$1 AND actor=$2",
                )
                .await?,
            next: db
                .prepare(
                    "SELECT state,data,worker=pg_backend_pid() FROM sv_jobs LEFT JOIN LATERAL (
              SELECT seq,data,sum(octet_length(data)) OVER(ORDER BY seq)-octet_length(data) AS earlier
              FROM (SELECT seq,data FROM sv_chunks WHERE job=id AND seq>=$2 ORDER BY seq LIMIT 256) n
             ) batch ON earlier<262144 WHERE id=$1 ORDER BY seq",
                )
                .await?,
        })
    }
}
pub(super) struct Job {
    pub id: String,
    pub attempt: i32,
    pub actor: String,
    pub alternate: Option<String>,
}
pub(super) struct Submission<'a> {
    pub parts: &'a Parts,
    pub body: &'a [u8],
    pub caller: &'a Caller,
    pub route: &'a Route,
    pub alternate: Option<&'a str>,
    pub fallback: Option<(&'a str, &'a str)>,
    pub model: &'a str,
    pub priority: Priority,
    pub wait: u64,
    pub max: usize,
}

type Fields = Vec<(String, Vec<u8>)>;
#[derive(Clone, Serialize, Deserialize)]
struct Message {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fallback: Option<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alternate: Option<String>,
    uri: String,
    headers: Fields,
}

impl Message {
    // Routing choices are the operator's. They must not make an identical
    // request look different after a mapping changes.
    fn fingerprint(&self, body: &[u8]) -> Vec<u8> {
        digest(
            &Self {
                fallback: None,
                alternate: None,
                ..self.clone()
            }
            .encode(),
            body,
        )
    }
    fn encode(&self) -> String {
        serde_json::to_string(self).unwrap()
    }
}
fn digest(request: &str, body: &[u8]) -> Vec<u8> {
    Sha256::new()
        .chain_update(request)
        .chain_update(body)
        .finalize()
        .to_vec()
}

fn restore(fields: &Fields) -> Option<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (k, v) in fields {
        headers.append(
            HeaderName::from_bytes(k.as_bytes()).ok()?,
            HeaderValue::from_bytes(v).ok()?,
        );
    }
    Some(headers)
}
pub(super) fn wants_async(headers: &HeaderMap) -> bool {
    headers.get_all("prefer").iter().any(|v| {
        v.as_bytes()
            .split(|b| *b == b',')
            .any(|p| p.trim_ascii().eq_ignore_ascii_case(b"respond-async"))
    })
}
fn estimate(body: &[u8]) -> i64 {
    let output = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| {
            ["max_tokens", "max_completion_tokens", "max_output_tokens"]
                .into_iter()
                .filter_map(|k| v[k].as_u64())
                .max()
                .map(|n| n.saturating_mul(v["n"].as_u64().unwrap_or(1)))
        })
        .unwrap_or(0);
    output
        .saturating_add(body.len().div_ceil(4) as u64)
        .min(i64::MAX as u64) as i64
}

/// Settings that need the database, or that it needs. The database is opened
/// once at startup, so a reload must fit what is there.
pub(crate) fn check(cfg: &Config, database: bool) -> Result<(), String> {
    let conflict = if database {
        cfg.callers
            .is_empty()
            .then_some("durable queue requires authenticated callers")
    } else if !cfg.chat_fallbacks.is_empty() {
        Some("chat_fallbacks requires SVINCOLO_DATABASE_URL")
    } else {
        cfg.routes
            .values()
            .any(|r| r.upstream.tokens_per_minute.is_some())
            .then_some("tokens_per_minute requires SVINCOLO_DATABASE_URL")
    };
    conflict.map_or(Ok(()), |reason| Err(reason.into()))
}

impl Store {
    /// Wakes readers of a job that this process is executing.
    fn progress(&self, id: &str) -> Arc<Notify> {
        let mut jobs = self.progress.lock().unwrap();
        if let Some(notify) = jobs.get(id).and_then(Weak::upgrade) {
            return notify;
        }
        jobs.retain(|_, notify| notify.strong_count() > 0);
        let notify = Arc::new(Notify::new());
        jobs.insert(id.to_owned(), Arc::downgrade(&notify));
        notify
    }

    async fn shared(&self) -> Operation<RwLockReadGuard<'_, Client>> {
        let db = self.db.read().await;
        Operation {
            db,
            _since: self.track(),
        }
    }

    async fn exclusive(&self) -> Operation<RwLockWriteGuard<'_, Client>> {
        let db = self.db.write().await;
        Operation {
            db,
            _since: self.track(),
        }
    }

    fn track(&self) -> Arc<Instant> {
        let since = Arc::new(Instant::now());
        let mut operations = self.operations.lock().unwrap();
        operations.retain(|operation| operation.strong_count() > 0);
        operations.push(Arc::downgrade(&since));
        since
    }

    fn stalled(&self, limit: Duration) -> bool {
        let operations = self.operations.lock().unwrap();
        operations
            .iter()
            .filter_map(Weak::upgrade)
            .any(|since| since.elapsed() > limit)
    }

    pub(super) fn unresponsive(&self) -> bool {
        self.stalled(STATEMENT_LIMIT)
    }

    /// Resolves when the session closed or the server stopped answering.
    pub(super) async fn disconnected(&self) {
        // Never wait for the lock here. A hung operation holds it.
        while !self.db.try_read().is_ok_and(|db| db.is_closed()) {
            if self.stalled(STATEMENT_LIMIT * 2) {
                eprintln!("svincolo: durable database stopped answering");
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    pub(crate) async fn authorize_send(
        &self,
        id: &str,
        repair: bool,
    ) -> Result<(), upstream::Failure> {
        let result = async {
            let mut db = self.exclusive().await;
            let tx = db.transaction().await?;
            tx.batch_execute("SELECT pg_advisory_xact_lock(861017)")
                .await?;
            let n = tx.execute(&self.sql.send, &[&id, &repair]).await?;
            tx.commit().await?;
            Ok::<_, Error>(n)
        }
        .await;
        match result {
            Ok(1) => Ok(()),
            Ok(_) if repair => Err(upstream::Failure {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "durable_rate_limit",
                message: "Shared upstream allowance exhausted.",
                reached: "true",
                retry_after: Some(1),
            }),
            // The claim already applied the shared rates to a first attempt.
            Ok(_) => Err(upstream::Failure {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: EXPIRED.code,
                message: EXPIRED.message,
                reached: "false",
                retry_after: Some(1),
            }),
            Err(e) => {
                log_fault("send", &e);
                Err(upstream::Failure {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    code: "queue_unavailable",
                    message: "Cannot record dispatch.",
                    reached: if repair { "true" } else { "false" },
                    retry_after: Some(1),
                })
            }
        }
    }

    pub(super) async fn open(cfg: &Config) -> Result<Option<Arc<Self>>, String> {
        let url = std::env::var_os("SVINCOLO_DATABASE_URL");
        check(cfg, url.is_some())?;
        let Some(url) = url else {
            return Ok(None);
        };
        let failed = |what: &'static str| move |e: Error| format!("{what} ({})", cause(&e));
        let mut session: Session = url
            .to_str()
            .ok_or("invalid database URL")?
            .parse()
            .map_err(failed("durable database connection failed"))?;
        // Notice a host that vanished without closing the socket. Values from
        // the connection string win. Two hours is the driver's idle default.
        if session.get_tcp_user_timeout().is_none() {
            session.tcp_user_timeout(STATEMENT_LIMIT);
        }
        if session.get_keepalives_idle() == Duration::from_secs(2 * 60 * 60) {
            session.keepalives_idle(Duration::from_secs(10));
        }
        if session.get_keepalives_interval().is_none() {
            session.keepalives_interval(Duration::from_secs(3));
        }
        if session.get_keepalives_retries().is_none() {
            session.keepalives_retries(3);
        }
        let (db, connection) = session
            .connect(NoTls)
            .await
            .map_err(failed("durable database connection failed"))?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                log_fault("session", &e);
            }
        });
        db.batch_execute("SET statement_timeout='10s'; SET synchronous_commit=on")
            .await
            .map_err(failed("queue session setup failed"))?;
        db.batch_execute(include_str!("schema.sql"))
            .await
            .map_err(failed("durable schema setup failed"))?;
        let sql = Statements::prepare(&db)
            .await
            .map_err(failed("durable statement setup failed"))?;
        Ok(Some(Arc::new(Self {
            db: RwLock::new(db),
            operations: Mutex::default(),
            sql,
            wake: Notify::new(),
            progress: Mutex::default(),
        })))
    }

    pub(super) async fn submit(&self, s: Submission<'_>) -> Result<(String, String, bool), Fault> {
        let h = &s.parts.headers;
        let key = single_header(h, "idempotency-key")
            .map_err(|()| BAD_KEY)?
            .map(|value| {
                if value.is_empty() || value.len() > 256 {
                    return Err(BAD_KEY);
                }
                Ok(Sha256::digest(value).to_vec())
            })
            .transpose()?;
        if s.wait == 0 {
            return Err(NO_WAIT);
        }
        let mut headers: Fields = h
            .iter()
            .filter(|(k, _)| {
                matches!(
                    k.as_str(),
                    "content-type"
                        | "accept"
                        | "anthropic-version"
                        | "anthropic-beta"
                        | "openai-beta"
                        | "x-svincolo-require-locality"
                        | "x-svincolo-no-retry"
                        | "x-svincolo-timeout-ms"
                )
            })
            .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
            .collect();
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        headers.push((
            "x-svincolo-expect-route-revision".into(),
            s.route.revision.as_bytes().to_vec(),
        ));
        let message = Message {
            fallback: s
                .fallback
                .map(|(name, rev)| (name.to_owned(), rev.to_owned())),
            alternate: s.alternate.map(str::to_owned),
            uri: s.parts.uri.path_and_query().ok_or(INVALID)?.to_string(),
            headers,
        };
        let request = message.encode();
        let fingerprint = message.fingerprint(s.body);
        let u = &s.route.upstream;
        let c = s.caller;
        let actor = c.name.clone();
        let asynchronous = wants_async(h);
        let tokens = if u.tokens_per_minute.is_some() {
            estimate(s.body)
        } else {
            0
        };
        let tpm = u.tokens_per_minute.map(|n| i64::from(n.get()));
        if tpm.is_some_and(|max| tokens > max) {
            return Err(Fault::local(
                413,
                "token_limit",
                "The estimated tokens of this request exceed the upstream's tokens_per_minute limit.",
            ));
        }
        let cap = u.max_concurrent.unwrap_or(s.max) as i32;
        let actor_cap = c.max_concurrent.unwrap_or(s.max) as i32;
        let rpm = u.requests_per_minute.map(|n| i64::from(n.get()));
        let actor_rpm = c.requests_per_minute.map(|n| i64::from(n.get()));
        let aging = if s.priority == Priority::Background {
            u.background_aging_ms.unwrap_or(5000) as i64
        } else {
            0
        };
        let id = Uuid::new_v4().to_string();
        let db_fault = db_fault("submit");
        let mut db = self.exclusive().await;
        let tx = db.transaction().await.map_err(db_fault)?;
        tx.batch_execute("SELECT pg_advisory_xact_lock(861017)")
            .await
            .map_err(db_fault)?;
        if let Some(key) = key.as_ref()
            && let Some(row) = tx
                .query_opt(
                    "SELECT id,fingerprint FROM sv_jobs WHERE actor=$1 AND idem=$2",
                    &[&actor, key],
                )
                .await
                .map_err(db_fault)?
        {
            // Releases up to 2026.12.8 included the routing choice. Accept
            // that form until their retained jobs are gone.
            let stored: Vec<u8> = row.get(1);
            if stored != fingerprint && stored != digest(&request, s.body) {
                return Err(Fault::local(
                    409,
                    "idempotency_conflict",
                    "Key already used for a different request.",
                ));
            }
            return Ok((row.get(0), actor, asynchronous));
        }
        let count = tx
            .query_one(&self.sql.count, &[&u.name, &actor])
            .await
            .map_err(db_fault)?;
        // The provider named a time past the deadline, so waiting cannot help.
        // Jobs with a fallback are still accepted.
        let cooldown = count.get::<_, Option<i64>>(2).unwrap_or(0).max(0) as u64;
        if cooldown > s.wait && s.fallback.is_none() {
            return Err(Fault {
                retry_after: Some(cooldown.div_ceil(1000)),
                ..Fault::local(
                    429,
                    "upstream_cooldown",
                    "The provider asked for a pause longer than this job may wait.",
                )
            });
        }
        let limit = if u.queue_limit == 0 {
            100
        } else {
            u.queue_limit
        } as i64;
        if count.get::<_, i64>(0) >= limit {
            return Err(FULL);
        }
        if count.get::<_, i64>(1) >= c.durable_queue_limit.map_or(limit, |n| i64::from(n.get())) {
            return Err(CALLER_FULL);
        }
        tx.execute(
            &self.sql.submit,
            &[
                &id,
                &actor,
                &key,
                &fingerprint,
                &u.name,
                &s.model,
                &request,
                &s.body,
                &(s.wait as i64),
                &aging,
                &cap,
                &actor_cap,
                &rpm,
                &actor_rpm,
                &tpm,
                &tokens,
            ],
        )
        .await
        .map_err(db_fault)?;
        tx.commit().await.map_err(db_fault)?;
        self.wake.notify_one();
        Ok((id, actor, asynchronous))
    }
}
/// Names a failure without free server text, which can carry stored values.
fn cause(e: &Error) -> String {
    if let Some(code) = e.code() {
        return format!("SQLSTATE {}", code.code());
    }
    // The driver's own messages are fixed labels.
    match e.source().and_then(|e| e.downcast_ref::<io::Error>()) {
        Some(io) => format!("{e}: {}", io.kind()),
        None => e.to_string(),
    }
}
fn log_fault(operation: &str, e: &Error) {
    eprintln!("svincolo: durable {operation} failed ({})", cause(e));
}
fn db_fault(operation: &'static str) -> impl Fn(Error) -> Fault + Copy {
    move |e| {
        log_fault(operation, &e);
        OFFLINE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_ignores_the_fallback_mapping() {
        let plain = Message {
            fallback: None,
            alternate: None,
            uri: "/v1/chat/completions".into(),
            headers: vec![("accept".into(), b"*/*".to_vec())],
        };
        let mapped = Message {
            fallback: Some(("reserve".into(), "revision".into())),
            ..plain.clone()
        };
        assert_eq!(plain.fingerprint(b"{}"), mapped.fingerprint(b"{}"));
        assert_ne!(plain.fingerprint(b"{}"), plain.fingerprint(b"[]"));
        // Jobs stored by earlier releases without a fallback keep matching.
        assert_eq!(plain.fingerprint(b"{}"), digest(&plain.encode(), b"{}"));
    }
}
