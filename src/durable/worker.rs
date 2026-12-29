use super::*;
use serde_json::{Value, json};
use tokio::{
    task::{self, JoinError},
    time::{Interval, MissedTickBehavior},
};
use tokio_postgres::SimpleQueryMessage;

/// The job that each running task owns.
type Executing = HashMap<task::Id, String>;

/// The longest wait before looking for jobs and slots of other replicas.
const CLAIM_PAUSE: Duration = Duration::from_secs(1);
/// The shortest one, as every charge of a busy minute can end a rate window.
const CLAIM_REST: Duration = Duration::from_millis(100);
/// How often a stream may store what arrived, and the size that never waits.
const STORE_INTERVAL: Duration = Duration::from_millis(25);
const STORE_BYTES: usize = 64 * 1024;
const MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;

enum Claim {
    Job(Row),
    /// No job can become ready in this time without an announcement here.
    Idle(Duration),
}

pub(in crate::server) async fn run(app: Arc<App>) {
    let mut tasks = JoinSet::new();
    tokio::select! {
        () = work(&app, &mut tasks) => {},
        () = app.cut.cancelled() => tasks.shutdown().await,
    }
}

async fn work(app: &Arc<App>, tasks: &mut JoinSet<()>) {
    let store = app.store.as_ref().unwrap();
    let mut executing = Executing::new();
    let mut maintenance = every(Duration::from_millis(500));
    let mut retention = every(Duration::from_secs(60));
    let [mut claims, mut recovery, mut cleanup] =
        ["claim", "maintenance", "retention"].map(Faults::new);
    let mut claim_at = Instant::now();
    let mut drain = app.draining.subscribe();
    while !*drain.borrow() {
        let max = app.current.borrow().config.max_in_flight;
        let room = tasks.len() < max && app.active.used() < max;
        if room && Instant::now() >= claim_at {
            match claim(store).await {
                Ok(Claim::Job(row)) => {
                    claims.clear();
                    let id = row.get("id");
                    let task = tasks.spawn(execute(app.clone(), row));
                    executing.insert(task.id(), id);
                    continue;
                }
                Ok(Claim::Idle(pause)) => {
                    claims.clear();
                    claim_at = Instant::now() + pause;
                }
                Err(e) => {
                    claim_at = Instant::now() + claims.record(&e);
                    if store.shared().await.is_closed() {
                        break;
                    }
                }
            }
        }
        // Without room only a finished task can help, and it ends the wait.
        let next = if room {
            claim_at
        } else {
            Instant::now() + CLAIM_PAUSE
        };
        let ready = tokio::select! {
            _ = drain.changed() => break,
            _ = maintenance.tick() => match maintain(store, &executing).await {
                Ok(moved) => {
                    recovery.clear();
                    moved
                },
                Err(e) => {
                    recovery.record(&e);
                    false
                },
            },
            _ = retention.tick() => match retire(store).await {
                Ok(more) => {
                    cleanup.clear();
                    if more {retention.reset_immediately();}
                    false
                },
                Err(e) => {
                    cleanup.record(&e);
                    false
                },
            },
            Some(ended) = tasks.join_next_with_id() => {
                settle(&mut executing, ended);
                true
            },
            () = store.wake.notified() => true,
            () = tokio::time::sleep_until(next.into()) => false,
        };
        // A failing claim keeps its own pace.
        if ready && claims.count == 0 {
            claim_at = Instant::now();
        }
    }
    while let Some(ended) = tasks.join_next_with_id().await {
        settle(&mut executing, ended);
        if let Err(e) = abandon(store, &executing).await {
            recovery.record(&e);
        }
    }
}

fn settle(executing: &mut Executing, ended: Result<(task::Id, ()), JoinError>) {
    match ended {
        Ok((task, ())) => {
            executing.remove(&task);
        }
        Err(e) => {
            let job = executing.remove(&e.id()).unwrap_or_default();
            eprintln!("svincolo: durable worker task failed (job {job})");
        }
    }
}

fn every(period: Duration) -> Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}

/// Collapses the log of a repeated failure and spaces out the retries.
struct Faults {
    operation: &'static str,
    count: u32,
    logged: Instant,
}
impl Faults {
    fn new(operation: &'static str) -> Self {
        Self {
            operation,
            count: 0,
            logged: Instant::now(),
        }
    }
    fn record(&mut self, e: &Error) -> Duration {
        self.count = self.count.saturating_add(1);
        if self.count == 1 {
            log_fault(self.operation, e);
            self.logged = Instant::now();
        } else if self.logged.elapsed() >= Duration::from_secs(30) {
            eprintln!(
                "svincolo: durable {} still failing after {} attempts ({})",
                self.operation,
                self.count,
                cause(e)
            );
            self.logged = Instant::now();
        }
        Duration::from_millis(100 << (self.count - 1).min(6)).min(Duration::from_secs(5))
    }
    fn clear(&mut self) {
        if self.count > 0 {
            eprintln!(
                "svincolo: durable {} recovered after {} failures",
                self.operation, self.count
            );
            self.count = 0;
        }
    }
}

// Claims filter charges by time, so removing them late changes no decision.
async fn retire(store: &Store) -> Result<bool, Error> {
    const BATCH: i64 = 50;
    let db = store.shared().await;
    db.batch_execute("DELETE FROM sv_charges WHERE at<=now()-interval '1 minute'")
        .await?;
    let removed = db.execute(include_str!("retention.sql"), &[&BATCH]).await?;
    Ok(removed == BATCH as u64)
}

/// Moves jobs whose worker or deadline is gone, and names each of them. Tells
/// whether any moved, since that can free a slot or requeue a job.
async fn maintain(store: &Store, executing: &Executing) -> Result<bool, Error> {
    let mut moved = false;
    let db = store.shared().await;
    for message in db.simple_query(include_str!("maintenance.sql")).await? {
        if let SimpleQueryMessage::Row(row) = message {
            let field = |name| row.get(name).unwrap_or_default();
            log_job(
                field("event"),
                field("id"),
                field("actor"),
                field("upstream"),
                json!({}),
            );
            store.progress(field("id")).notify_waiters();
            moved = true;
        }
    }
    drop(db);
    Ok(abandon(store, executing).await? || moved)
}

/// Ends jobs left running by a task that panicked or could not record an
/// outcome. They would hold a shared slot until a restart.
async fn abandon(store: &Store, executing: &Executing) -> Result<bool, Error> {
    let executing: Vec<&str> = executing.values().map(String::as_str).collect();
    let db = store.shared().await;
    let rows = db.query(include_str!("abandon.sql"), &[&executing]).await?;
    for row in &rows {
        let id = row.get("id");
        log_job(
            "job_uncertain",
            id,
            row.get("actor"),
            row.get("upstream"),
            json!({}),
        );
        store.progress(id).notify_waiters();
    }
    Ok(!rows.is_empty())
}

fn log_job(event: &str, id: &str, actor: &str, upstream: &str, details: Value) {
    let mut row = json!({"event":event,"request_id":id,"caller":actor,"upstream":upstream});
    if let (Some(row), Value::Object(details)) = (row.as_object_mut(), details) {
        row.extend(details);
    }
    crate::output::diagnostic(row);
}

// The run loop ends a job that could not record its outcome.
async fn execute(app: Arc<App>, row: Row) {
    let store = app.store.as_ref().unwrap();
    if let Err(e) = perform(&app, store, row).await {
        log_fault("result", &e);
    }
}

async fn claim(store: &Store) -> Result<Claim, Error> {
    let mut db = store.exclusive().await;
    let tx = db.transaction().await?;
    // Losing a claim in a database crash requeues an unsent job. The send
    // fence commits durably before any provider call and flushes this too.
    tx.batch_execute("SELECT pg_advisory_xact_lock(861017); SET LOCAL synchronous_commit=off")
        .await?;
    let row = tx.query_one(&store.sql.claim, &[]).await?;
    tx.commit().await?;
    Ok(match row.get::<_, Option<i64>>("pause_ms") {
        Some(ms) => Claim::Idle(Duration::from_millis(ms as u64).clamp(CLAIM_REST, CLAIM_PAUSE)),
        None => Claim::Job(row),
    })
}

fn rebuild(row: &Row, msg: &Message) -> Option<Request> {
    let data: Vec<u8> = row.get("payload");
    let length = data.len();
    let mut request = Request::post(&msg.uri).body(Body::from(data)).ok()?;
    *request.headers_mut() = restore(&msg.headers)?;
    if let Some(timeout) = request.headers_mut().get_mut("x-svincolo-timeout-ms") {
        let ms = timeout.to_str().ok()?.parse::<i64>().ok()?;
        *timeout = ms
            .saturating_sub(row.get::<_, i64>("elapsed_ms"))
            .max(1)
            .into();
    }
    request
        .headers_mut()
        .insert(header::CONTENT_LENGTH, length.into());
    Some(request)
}

async fn perform(app: &Arc<App>, store: &Store, row: Row) -> Result<(), Error> {
    let message = serde_json::from_str::<Message>(row.get("request")).ok();
    let job = Job {
        alternate: message.as_ref().and_then(|m| m.alternate.clone()),
        id: row.get("id"),
        attempt: row.get("attempts"),
        actor: row.get("actor"),
    };
    let id = &job.id;
    let upstream: String = row.get("upstream");
    let attempts = job.attempt;
    let cap: i32 = row.get("concurrency");
    let request = message.as_ref().and_then(|m| rebuild(&row, m));
    let no_retry = request.as_ref().is_some_and(|r| {
        r.headers()
            .get("x-svincolo-no-retry")
            .is_some_and(|v| v == "true")
    });
    let pending = message.filter(|m| m.fallback.is_some()).map(|m| (row, m));
    let response = match request {
        Some(request) => dispatch(app.clone(), request, None, Some(&job)).await,
        None => Metadata::new().error(INVALID),
    };
    let status = i32::from(response.status().as_u16());
    let (mut parts, body) = response.into_parts();
    if job.alternate.is_some() {
        parts
            .headers
            .insert("x-svincolo-fallback", HeaderValue::from_static("true"));
    }
    let provider = parts
        .headers
        .get("x-svincolo-origin")
        .is_some_and(|v| v == "upstream");
    let refused = parts
        .headers
        .get("x-svincolo-provider-reached")
        .is_some_and(|v| v == "false");
    let failure = parts
        .headers
        .get("x-svincolo-failure")
        .filter(|_| refused)
        .and_then(|v| v.to_str().ok());
    let unreachable = failure == Some("upstream_unreachable");
    let capped = failure == Some("provider_spend_cap_reached");
    let retry_after = parts
        .headers
        .get(header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok()?.parse::<i64>().ok());
    let retry = retry_after
        .unwrap_or(0)
        // Keep interval arithmetic within PostgreSQL timestamp range.
        .clamp(0, 9_000_000_000_000);
    let throttled = provider && status == 429;
    // An overloaded provider refused the work. That says nothing about how
    // many calls it accepts from us, so only the cooldown is shared.
    let overloaded = provider && (status == 529 || (status == 503 && retry_after.is_some()));
    if throttled || overloaded {
        // Calls sent before a cooldown report the same event. Halve once.
        let db = store.shared().await;
        db.execute(
            "INSERT INTO sv_limits VALUES($1,CASE WHEN $4 THEN greatest(1,$2::integer/2) ELSE $2 END,
             now()+$3::bigint*interval '1 second')
             ON CONFLICT(upstream) DO UPDATE SET
             capacity=CASE WHEN $4 AND sv_limits.resume_at<=now()
             THEN greatest(1,least(sv_limits.capacity,$2)/2) ELSE sv_limits.capacity END,
             resume_at=greatest(sv_limits.resume_at,excluded.resume_at)",
            &[&upstream,&cap,&retry.max(1),&throttled]).await?;
    }
    // A managed repair may follow a billable first response. Replaying
    // the whole job in that case would duplicate the first attempt.
    let repaired = parts
        .headers
        .get("x-svincolo-attempts")
        .and_then(|v| v.to_str().ok()?.parse::<u8>().ok())
        .is_some_and(|n| n > 1);
    let unavailable =
        (provider && matches!(status, 402 | 429 | 503 | 529)) || unreachable || capped;
    if !no_retry
        && !repaired
        && unavailable
        && attempts < 4
        && let Some((row, message)) = pending
        && switch_provider(app, store, &row, message, capped).await?
    {
        return Ok(());
    }
    // This gateway's own limits refused the job before sending, so it only
    // waits longer. A switched job carries no-retry for the provider's sake.
    let waiting = refused && matches!(status, 429 | 503) && (!no_retry || job.alternate.is_some());
    if waiting
        || (!no_retry && !repaired && attempts < 4 && (throttled || overloaded || unreachable))
    {
        let (delay, unused) = if waiting {
            (retry.max(1), 1i32)
        } else {
            (retry.max(1i64 << (attempts - 1)), 0)
        };
        let db = store.shared().await;
        // Spread waiting jobs so they do not compete for the same token.
        let changed = db
            .execute(
                "UPDATE sv_jobs SET state='queued',sent=false,attempts=attempts-$3,
             ready=now()+($2::bigint+$3::integer*random())*interval '1 second'
             WHERE id=$1 AND deadline>now()+$2::bigint*interval '1 second'",
                &[id, &delay, &unused],
            )
            .await?;
        if changed == 1 {
            // A local refusal is already logged as admission_refused.
            if !waiting {
                log_job(
                    "job_retry",
                    id,
                    &job.actor,
                    &upstream,
                    json!({"attempts":attempts,"status":status,"delay_s":delay}),
                );
            }
            return Ok(());
        }
    }
    let fields: Fields = parts
        .headers
        .iter()
        .filter(|(k, _)| {
            !matches!(
                k.as_str(),
                "transfer-encoding" | "connection" | "set-cookie"
            )
        })
        .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
        .collect();
    let serialized = serde_json::to_string(&fields).unwrap();
    let progress = store.progress(id);
    store
        .shared()
        .await
        .execute(&store.sql.head, &[id, &status, &serialized])
        .await?;
    progress.notify_waiters();
    let mut body = body.into_data_stream();
    let mut seq = 0i32;
    let mut bytes = 0usize;
    let mut state = if parts
        .headers
        .get("x-svincolo-provider-reached")
        .is_some_and(|v| v == "unknown")
    {
        "uncertain"
    } else if (200..300).contains(&status) {
        "completed"
    } else {
        "failed"
    };
    // Store a piece at once unless another was stored just before. Pieces of
    // a fast stream then share a row, and readers only join rows.
    let mut pending = Vec::new();
    let mut store_at = Instant::now();
    let mut open = true;
    while open {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(store_at.into()), if !pending.is_empty() => {},
            frame = body.next() => match frame {
                Some(Ok(data)) if bytes + data.len() <= MAX_RESULT_BYTES => {
                    bytes += data.len();
                    pending.extend_from_slice(&data);
                    if pending.len() < STORE_BYTES && Instant::now() < store_at {
                        continue;
                    }
                },
                Some(_) => {
                    state = "uncertain";
                    open = false;
                },
                None => open = false,
            },
        }
        if pending.is_empty() {
            continue;
        }
        store
            .shared()
            .await
            .execute(&store.sql.chunk, &[id, &seq, &pending])
            .await?;
        progress.notify_waiters();
        pending.clear();
        seq += 1;
        // Counted from here, so that a slow database gets fewer, larger rows.
        store_at = Instant::now() + STORE_INTERVAL;
    }
    let db = store.shared().await;
    db.execute(&store.sql.finish, &[id, &state]).await?;
    progress.notify_waiters();
    if state == "completed" {
        db.execute(&store.sql.recover, &[&upstream, &cap]).await?;
    }
    Ok(())
}

/// The shared gauges, or nothing when the database cannot tell.
pub(in crate::server) async fn metrics(store: &Store) -> Option<String> {
    let db = store.shared().await;
    let rows = db.query(include_str!("metrics.sql"), &[]).await.ok()?;
    let mut out = "svincolo_durable_up 1\n".to_owned();
    for row in rows {
        let name: &str = row.get(0);
        for (i, key) in [
            "queued",
            "running",
            "expired",
            "uncertain",
            "completed",
            "failed",
        ]
        .iter()
        .enumerate()
        {
            out.push_str(&format!(
                "svincolo_durable_{key}{{upstream=\"{name}\"}} {}\n",
                row.get::<_, i64>(i + 1)
            ));
        }
        for (i, key) in ["mean_wait", "oldest_queued", "cooldown"]
            .iter()
            .enumerate()
        {
            out.push_str(&format!(
                "svincolo_durable_{key}_seconds{{upstream=\"{name}\"}} {}\n",
                row.get::<_, f64>(i + 7)
            ));
        }
        // Absent until the provider first asks for a pause.
        if let Some(capacity) = row.get::<_, Option<i32>>(10) {
            out.push_str(&format!(
                "svincolo_durable_capacity{{upstream=\"{name}\"}} {capacity}\n"
            ));
        }
    }
    Some(out)
}

// Reuse the job, deadline and idempotency fingerprint. Claim and charge the
// alternate provider through the same admission path as a fresh submission.
async fn switch_provider(
    app: &Arc<App>,
    store: &Store,
    row: &Row,
    mut msg: Message,
    unsent: bool,
) -> Result<bool, Error> {
    let (name, revision) = msg.fallback.take().unwrap();
    let snapshot = Arc::clone(&app.current.borrow());
    let cfg = &snapshot.config;
    let actor: &str = row.get("actor");
    let primary: &str = row.get("model");
    let Some(caller) = cfg.callers.iter().find(|c| c.name == actor) else {
        return Ok(false);
    };
    let (Some(route), Some(original)) = (cfg.routes.get(&name), cfg.routes.get(primary)) else {
        return Ok(false);
    };
    if route.revision != revision
        || cfg.chat_fallbacks.get(primary) != Some(&name)
        || !msg.headers.iter().any(|(k, v)| {
            k == "x-svincolo-expect-route-revision" && v == original.revision.as_bytes()
        })
    {
        return Ok(false);
    }
    msg.alternate = Some(name);
    msg.headers.retain(|(k, _)| {
        k != "x-svincolo-expect-route-revision"
            && k != "anthropic-beta"
            && k != "anthropic-version"
            && k != "openai-beta"
            && k != "x-svincolo-no-retry"
    });
    msg.headers.push((
        "x-svincolo-expect-route-revision".into(),
        revision.into_bytes(),
    ));
    msg.headers
        .push(("x-svincolo-no-retry".into(), b"true".to_vec()));
    let request = msg.encode();
    let payload: &[u8] = row.get("payload");
    let u = &route.upstream;
    let tpm = u.tokens_per_minute.map(|v| i64::from(v.get()));
    let tokens = if tpm.is_some() { estimate(payload) } else { 0 };
    if tpm.is_some_and(|n| tokens > n) {
        return Ok(false);
    }
    let rpm = u.requests_per_minute.map(|v| i64::from(v.get()));
    let cap = u.max_concurrent.unwrap_or(cfg.max_in_flight) as i32;
    let limit = if u.queue_limit == 0 {
        100
    } else {
        u.queue_limit
    } as i64;
    let actor_limit = caller
        .durable_queue_limit
        .map_or(limit, |n| i64::from(n.get()));
    let id: &str = row.get("id");
    let mut db = store.exclusive().await;
    let tx = db.transaction().await?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(861017)")
        .await?;
    let n = tx
        .execute(
            include_str!("fallback.sql"),
            &[
                &id,
                &u.name,
                &request,
                &cap,
                &rpm,
                &tpm,
                &tokens,
                &limit,
                &actor,
                &actor_limit,
                &i32::from(unsent),
            ],
        )
        .await?;
    tx.commit().await?;
    if n == 1 {
        log_job(
            "job_fallback",
            id,
            actor,
            &original.upstream.name,
            json!({"provider":original.upstream.provider,"fallback_provider":u.provider}),
        );
    }
    Ok(n == 1)
}
