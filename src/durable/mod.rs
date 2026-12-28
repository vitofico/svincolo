//! Durable mode uses one admission queue across response modes and replicas.
//! PostgreSQL session ownership distinguishes abandoned calls from live streams.
use super::*;
use axum::http::{HeaderName, request::Parts};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Mutex, Weak},
};
use tokio::sync::{Notify, RwLock};
use tokio_postgres::{Client, Error, NoTls, Row, Statement};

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
const INVALID: Fault = Fault::local(400, "invalid_job", "Invalid job parameters.");
const FULL: Fault = Fault::local(429, "queue_full", "Durable queue capacity exhausted.");
pub(crate) struct Store {
    // Transactions take the write side. Single statements share the read side,
    // so they pipeline on the connection but can never join a transaction.
    db: RwLock<Client>,
    sql: Statements,
    wake: Notify,
    progress: Mutex<HashMap<String, Weak<Notify>>>,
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
                    "SELECT count(*),count(*) FILTER(WHERE actor=$2)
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
                    "SELECT state,status,headers,attempts,worker=pg_backend_pid()
             FROM sv_jobs WHERE id=$1 AND actor=$2",
                )
                .await?,
            next: db
                .prepare(
                    "SELECT state,data,worker=pg_backend_pid()
             FROM sv_jobs LEFT JOIN sv_chunks ON job=id AND seq=$2 WHERE id=$1",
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
#[derive(Serialize, Deserialize)]
struct Message {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fallback: Option<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alternate: Option<String>,
    uri: String,
    headers: Fields,
}

fn restore(fields: Fields) -> Option<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (k, v) in fields {
        headers.append(
            HeaderName::from_bytes(k.as_bytes()).ok()?,
            HeaderValue::from_bytes(&v).ok()?,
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

    pub(super) async fn disconnected(&self) {
        while !self.db.read().await.is_closed() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    pub(crate) async fn authorize_send(
        &self,
        id: &str,
        repair: bool,
    ) -> Result<(), upstream::Failure> {
        let result = async {
            let mut db = self.db.write().await;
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
            Ok(_) => Err(upstream::Failure {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "durable_rate_limit",
                message: "Shared upstream allowance exhausted.",
                reached: if repair { "true" } else { "false" },
                retry_after: Some(1),
            }),
            Err(e) => {
                db_fault(e);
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
        let Some(url) = std::env::var_os("SVINCOLO_DATABASE_URL") else {
            if !cfg.chat_fallbacks.is_empty() {
                return Err("chat_fallbacks requires SVINCOLO_DATABASE_URL".into());
            }
            if cfg
                .routes
                .values()
                .any(|r| r.upstream.tokens_per_minute.is_some())
            {
                return Err("tokens_per_minute requires SVINCOLO_DATABASE_URL".into());
            }
            return Ok(None);
        };
        if cfg.callers.is_empty() {
            return Err("durable queue requires authenticated callers".into());
        }
        let (db, connection) =
            tokio_postgres::connect(url.to_str().ok_or("invalid database URL")?, NoTls)
                .await
                .map_err(|_| "durable database connection failed")?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        db.batch_execute("SET statement_timeout='10s'; SET synchronous_commit=on")
            .await
            .map_err(|_| "queue session setup failed")?;
        db.batch_execute(include_str!("schema.sql"))
            .await
            .map_err(|_| "durable schema setup failed")?;
        let sql = Statements::prepare(&db)
            .await
            .map_err(|_| "durable statement setup failed")?;
        Ok(Some(Arc::new(Self {
            db: RwLock::new(db),
            sql,
            wake: Notify::new(),
            progress: Mutex::default(),
        })))
    }

    pub(super) async fn submit(&self, s: Submission<'_>) -> Result<(String, String, bool), Fault> {
        let h = &s.parts.headers;
        let key = single_header(h, "idempotency-key")
            .map_err(|_| INVALID)?
            .map(|value| {
                if value.is_empty() || value.len() > 256 {
                    return Err(INVALID);
                }
                Ok(Sha256::digest(value).to_vec())
            })
            .transpose()?;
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
        let request = serde_json::to_string(&Message {
            fallback: s
                .fallback
                .map(|(name, rev)| (name.to_owned(), rev.to_owned())),
            alternate: s.alternate.map(str::to_owned),
            uri: s.parts.uri.path_and_query().ok_or(INVALID)?.to_string(),
            headers,
        })
        .map_err(|_| INVALID)?;
        let fingerprint = Sha256::new()
            .chain_update(request.as_bytes())
            .chain_update(s.body)
            .finalize()
            .to_vec();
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
                429,
                "token_limit",
                "Request exceeds the token budget.",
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
        let mut db = self.db.write().await;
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
            if row.get::<_, Vec<u8>>(1) != fingerprint {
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
        let limit = if u.queue_limit == 0 {
            100
        } else {
            u.queue_limit
        } as i64;
        if count.get::<_, i64>(0) >= limit
            || count.get::<_, i64>(1) >= c.durable_queue_limit.map_or(limit, |n| i64::from(n.get()))
        {
            return Err(FULL);
        }
        if s.wait == 0 {
            return Err(INVALID);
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
fn db_fault(e: Error) -> Fault {
    eprintln!("svincolo: durable operation failed ({:?})", e.code());
    OFFLINE
}
