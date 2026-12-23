use super::*;
use serde_json::json;

impl Store {
    pub(in crate::server) async fn get(
        self: &Arc<Self>,
        actor: &str,
        path: &str,
        sync: bool,
    ) -> Response {
        let (id, result) = path
            .strip_suffix("/result")
            .map_or((path, sync), |id| (id, true));
        let mut response = self
            .read(actor, id, result, sync)
            .await
            .unwrap_or_else(|f| Metadata::new().error(f));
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
    ) -> Result<Response, Fault> {
        loop {
            let row = self
                .db
                .lock()
                .await
                .query_opt(
                    "SELECT state,status,headers,attempts FROM sv_jobs WHERE id=$1 AND actor=$2",
                    &[&id, &actor],
                )
                .await
                .map_err(db_fault)?
                .ok_or(Fault::local(404, "unknown_job", "Job unavailable."))?;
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
                    *r.status_mut() = StatusCode::ACCEPTED;
                    r.headers_mut()
                        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
                }
                r.headers_mut()
                    .insert(header::LOCATION, location.parse().unwrap());
                return Ok(r);
            }
            match state {
                "expired" => {
                    return Err(Fault::local(
                        429,
                        "queue_timeout",
                        "Queue deadline expired.",
                    ));
                }
                "uncertain" => {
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
            if let Some(status) = status {
                let fields = serde_json::from_str(row.get(2)).map_err(|_| OFFLINE)?;
                let mut r = Response::new(self.stream(id));
                *r.status_mut() = StatusCode::from_u16(status as u16).map_err(|_| OFFLINE)?;
                *r.headers_mut() = restore(fields).ok_or(OFFLINE)?;
                return Ok(r);
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    // Read committed chunks in order, even when the worker is on another replica.
    fn stream(self: &Arc<Self>, id: &str) -> Body {
        Body::from_stream(futures_util::stream::try_unfold(
            (self.clone(), id.to_owned(), 0i32),
            |(store, id, seq)| async move {
                loop {
                    let row=store.db.lock().await.query_one("SELECT state,data FROM sv_jobs LEFT JOIN sv_chunks ON job=id AND seq=$2 WHERE id=$1",&[&id,&seq]).await.map_err(io::Error::other)?;
                    if let Some(data) = row.get::<_, Option<Vec<u8>>>(1) {
                        return Ok(Some((Bytes::from(data), (store, id, seq + 1))));
                    }
                    match row.get::<_, &str>(0) {
                        "completed" | "failed" => return Ok(None),
                        "running" => tokio::time::sleep(Duration::from_millis(30)).await,
                        _ => return Err(io::Error::other("job interrupted")),
                    }
                }
            },
        ))
    }
}
