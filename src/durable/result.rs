use super::*;
use serde_json::json;
use tokio::sync::futures::Notified;

// The executing process announces every change. Another replica cannot, so ask
// again for its jobs, soon after the last news and then less often.
struct Pace(u64);
impl Pace {
    const NEW: Self = Self(30);

    async fn wait(&mut self, changed: Notified<'_>, state: &str, local: Option<bool>) {
        let pause = match (state, local) {
            ("queued", _) => self.0.min(500),
            (_, Some(true)) => 1000,
            _ => self.0.min(100),
        };
        self.0 = (self.0 * 2).min(500);
        let _ = tokio::time::timeout(Duration::from_millis(pause), changed).await;
    }
}

impl Store {
    pub(in crate::server) async fn get(
        self: &Arc<Self>,
        actor: &str,
        path: &str,
        sync: bool,
        drain: &watch::Receiver<bool>,
    ) -> Response {
        let (id, result) = path
            .strip_suffix("/result")
            .map_or((path, sync), |id| (id, true));
        let mut meta = Metadata::new();
        meta.caller = Some(actor);
        let mut response = match self.read(actor, id, result, sync, drain, &mut meta).await {
            Ok(response) => response,
            // Reading a recorded outcome refuses no request.
            Err(f) if !sync && meta.id == id => meta.describe(f, None),
            Err(f) => meta.error(f),
        };
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        if let Ok(uuid) = Uuid::parse_str(id) {
            response
                .headers_mut()
                .insert("x-svincolo-job-id", uuid.to_string().parse().unwrap());
        }
        response
    }
    async fn read(
        self: &Arc<Self>,
        actor: &str,
        id: &str,
        result: bool,
        sync: bool,
        drain: &watch::Receiver<bool>,
        meta: &mut Metadata<'_>,
    ) -> Result<Response, Fault> {
        let progress = self.progress(id);
        let mut drain = drain.clone();
        let mut pace = Pace::NEW;
        loop {
            let changed = progress.notified();
            let row = self
                .shared()
                .await
                .query_opt(&self.sql.status, &[&id, &actor])
                .await
                .map_err(db_fault("result"))?
                .ok_or(Fault::local(404, "unknown_job", "Job unavailable."))?;
            // The job's log lines carry its ID, so its errors do too.
            meta.id = id.to_owned();
            let state: &str = row.get(0);
            let pending = matches!(state, "queued" | "running");
            let status: Option<i32> = row.get(1);
            if !result || (pending && !sync) {
                let location = format!("/v1/jobs/{id}");
                let value = json!({"id":id,"state":state,"status":status,"attempts":row.get::<_,i32>(3),"result":format!("{location}/result")});
                let mut r = (
                    [(header::CONTENT_TYPE, "application/json")],
                    value.to_string(),
                )
                    .into_response();
                if pending {
                    // A queued job cannot start before its delay or the
                    // upstream's cooldown ends.
                    let ready = if state == "queued" { row.get(5) } else { 1i64 };
                    *r.status_mut() = StatusCode::ACCEPTED;
                    r.headers_mut()
                        .insert(header::RETRY_AFTER, ready.clamp(1, 30).into());
                }
                r.headers_mut()
                    .insert(header::LOCATION, location.parse().unwrap());
                return Ok(r);
            }
            // This process claims no more jobs and may be the only one. The job
            // stays queued, and the caller can resume with its ID.
            if state == "queued" && *drain.borrow() {
                return Err(DRAINING);
            }
            let fields: Option<Fields> = row
                .get::<_, Option<&str>>(2)
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| OFFLINE)?;
            // The gateway wrote this error itself, in one chunk. It stays
            // readable even though the provider's outcome is unknown.
            let own_error = status.is_some_and(|s| !(200..300).contains(&s))
                && fields
                    .iter()
                    .flatten()
                    .any(|(k, v)| k == "x-svincolo-origin" && v == b"router");
            match state {
                "expired" => return Err(EXPIRED),
                "uncertain" if !(own_error && row.get(6)) => {
                    return Err(Fault {
                        reached: "unknown",
                        ..Fault::local(
                            409,
                            "outcome_unknown",
                            "Execution interrupted. Check provider before resubmitting.",
                        )
                    });
                }
                _ => {}
            }
            if let (Some(status), Some(fields)) = (status, fields) {
                let mut r = Response::new(self.stream(id, own_error));
                *r.status_mut() = StatusCode::from_u16(status as u16).map_err(|_| OFFLINE)?;
                *r.headers_mut() = restore(&fields).ok_or(OFFLINE)?;
                return Ok(r);
            }
            tokio::select! {
                () = pace.wait(changed, state, row.get(4)) => {},
                _ = drain.wait_for(|draining| *draining), if state == "queued" => {},
            }
        }
    }

    // Read committed chunks in order, even when the worker is on another replica.
    fn stream(self: &Arc<Self>, id: &str, own_error: bool) -> Body {
        Body::from_stream(futures_util::stream::try_unfold(
            (self.clone(), self.progress(id), id.to_owned(), 0i32),
            move |(store, progress, id, mut seq)| async move {
                let mut pace = Pace::NEW;
                loop {
                    let changed = progress.notified();
                    let rows = store
                        .shared()
                        .await
                        .query(&store.sql.next, &[&id, &seq])
                        .await
                        .map_err(io::Error::other)?;
                    let chunks: Vec<&[u8]> = rows.iter().filter_map(|row| row.get(1)).collect();
                    if !chunks.is_empty() {
                        drop(changed);
                        seq += chunks.len() as i32;
                        return Ok(Some((
                            Bytes::from(chunks.concat()),
                            (store, progress, id, seq),
                        )));
                    }
                    let row = rows
                        .first()
                        .ok_or_else(|| io::Error::other("job removed"))?;
                    match row.get(0) {
                        "completed" | "failed" => return Ok(None),
                        "uncertain" if own_error && seq > 0 => return Ok(None),
                        "running" => pace.wait(changed, "running", row.get(2)).await,
                        _ => return Err(io::Error::other("job interrupted")),
                    }
                }
            },
        ))
    }
}
