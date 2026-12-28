use super::*;

pub(in crate::server) async fn run(app: Arc<App>) {
    let store = app.store.as_ref().unwrap();
    let mut tasks = JoinSet::new();
    let mut maintenance = tokio::time::interval(Duration::from_millis(500));
    let mut drain = app.draining.subscribe();
    while !*drain.borrow() {
        let max = app.current.borrow().config.max_in_flight;
        if tasks.len() < max && app.active.used() < max {
            match claim(store).await {
                Ok(Some(row)) => {
                    let worker = app.clone();
                    tasks.spawn(execute(worker, row));
                    continue;
                }
                Err(e) => {
                    db_fault(e);
                    if store.db.read().await.is_closed() {
                        break;
                    }
                }
                _ => {}
            }
        }
        tokio::select! {
            _ = drain.changed() => break,
            _ = maintenance.tick() => {
                let db=store.db.read().await;
                if let Err(e)=db.batch_execute(include_str!("maintenance.sql")).await {
                    db_fault(e);
                }
            },
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            _ = store.wake.notified() => {},
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
        }
    }
    while tasks.join_next().await.is_some() {}
}

async fn execute(app: Arc<App>, row: Row) {
    let store = app.store.as_ref().unwrap();
    let id: String = row.get("id");
    if let Err(e) = perform(&app, store, row).await {
        db_fault(e);
        let db = store.db.read().await;
        let _ = db
            .execute(
                "UPDATE sv_jobs SET state='uncertain',finished=now(),payload=NULL,request=NULL
          WHERE id=$1 AND state='running' AND worker=pg_backend_pid()",
                &[&id],
            )
            .await;
        store.progress(&id).notify_waiters();
    }
}

async fn claim(store: &Store) -> Result<Option<Row>, Error> {
    let mut db = store.db.write().await;
    let tx = db.transaction().await?;
    // Losing a claim in a database crash requeues an unsent job. The send
    // fence commits durably before any provider call and flushes this too.
    tx.batch_execute("SELECT pg_advisory_xact_lock(861017); SET LOCAL synchronous_commit=off")
        .await?;
    let row = tx.query_opt(&store.sql.claim, &[]).await?;
    tx.commit().await?;
    Ok(row)
}

fn rebuild(row: &Row) -> Option<Request> {
    let msg: Message = serde_json::from_str(row.get("request")).ok()?;
    let data: Vec<u8> = row.get("payload");
    let mut request = Request::post(msg.uri).body(Body::from(data)).ok()?;
    *request.headers_mut() = restore(msg.headers)?;
    if let Some(timeout) = request.headers_mut().get_mut("x-svincolo-timeout-ms") {
        let ms = timeout.to_str().ok()?.parse::<i64>().ok()?;
        *timeout = ms
            .saturating_sub(row.get::<_, i64>("elapsed_ms"))
            .max(1)
            .into();
    }
    request.headers_mut().insert(
        header::CONTENT_LENGTH,
        row.get::<_, &[u8]>("payload").len().into(),
    );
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
    let request = rebuild(&row);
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
    let retry = parts
        .headers
        .get(header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok()?.parse::<i64>().ok())
        .unwrap_or(0)
        // Keep interval arithmetic within PostgreSQL timestamp range.
        .clamp(0, 9_000_000_000_000);
    if status == 429 && provider {
        let db = store.db.read().await;
        db.execute(
            "INSERT INTO sv_limits VALUES($1,greatest(1,$2::integer/2),now()+$3::bigint*interval '1 second')
             ON CONFLICT(upstream) DO UPDATE SET capacity=greatest(1,least(sv_limits.capacity,$2)/2),
             resume_at=greatest(sv_limits.resume_at,excluded.resume_at)",
            &[&upstream,&cap,&retry.max(1)]).await?;
    }
    // A managed repair may follow a billable first response. Replaying
    // the whole job in that case would duplicate the first attempt.
    let repaired = parts
        .headers
        .get("x-svincolo-attempts")
        .and_then(|v| v.to_str().ok()?.parse::<u8>().ok())
        .is_some_and(|n| n > 1);
    let unavailable = (provider && matches!(status, 402 | 429 | 503 | 529))
        || (refused
            && parts
                .headers
                .get("x-svincolo-failure")
                .is_some_and(|v| v == "upstream_unreachable" || v == "provider_spend_cap_reached"));
    if !no_retry
        && !repaired
        && unavailable
        && attempts < 4
        && let Some((row, message)) = pending
        && switch_provider(app, store, &row, message).await?
    {
        return Ok(());
    }
    if job.alternate.is_none()
        && !no_retry
        && !repaired
        && attempts < 4
        && ((status == 429 && (provider || refused)) || (status == 503 && refused))
    {
        let delay = retry.max(1i64 << (attempts - 1));
        let db = store.db.read().await;
        let changed=db.execute(
            "UPDATE sv_jobs SET state='queued',sent=false,ready=now()+$2::bigint*interval '1 second'
             WHERE id=$1 AND deadline>now()+$2::bigint*interval '1 second'",
            &[id,&delay]).await?;
        if changed == 1 {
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
        .db
        .read()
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
    while let Some(frame) = body.next().await {
        let Ok(data) = frame else {
            state = "uncertain";
            break;
        };
        bytes += data.len();
        if bytes > 64 * 1024 * 1024 || seq >= 65536 {
            state = "uncertain";
            break;
        }
        store
            .db
            .read()
            .await
            .execute(&store.sql.chunk, &[id, &seq, &data.as_ref()])
            .await?;
        progress.notify_waiters();
        seq += 1;
    }
    let db = store.db.read().await;
    db.execute(&store.sql.finish, &[id, &state]).await?;
    progress.notify_waiters();
    if state == "completed" {
        db.execute(&store.sql.recover, &[&upstream, &cap]).await?;
    }
    Ok(())
}

pub(in crate::server) async fn metrics(app: &App) -> String {
    let Some(store) = &app.store else {
        return String::new();
    };
    let db = store.db.read().await;
    let Ok(rows) = db.query(include_str!("metrics.sql"), &[]).await else {
        return "svincolo_durable_up 0\n".into();
    };
    let mut out = "svincolo_durable_up 1\n".to_owned();
    for row in rows {
        let name: &str = row.get(0);
        for (i, key) in ["queued", "running", "expired", "uncertain"]
            .iter()
            .enumerate()
        {
            out.push_str(&format!(
                "svincolo_durable_{key}{{upstream=\"{name}\"}} {}\n",
                row.get::<_, i64>(i + 1)
            ));
        }
        out.push_str(&format!(
            "svincolo_durable_mean_wait_seconds{{upstream=\"{name}\"}} {}\n",
            row.get::<_, f64>(5)
        ));
    }
    out
}

// Reuse the job, deadline and idempotency fingerprint. Claim and charge the
// alternate provider through the same admission path as a fresh submission.
async fn switch_provider(
    app: &Arc<App>,
    store: &Store,
    row: &Row,
    mut msg: Message,
) -> Result<bool, Error> {
    let (name, revision) = msg.fallback.take().unwrap();
    let snapshot = Arc::clone(&app.current.borrow());
    let cfg = &snapshot.config;
    let actor: &str = row.get("actor");
    let primary: &str = row.get("model");
    let Some(caller) = cfg.callers.iter().find(|c| c.name == actor) else {
        return Ok(false);
    };
    let Some(route) = cfg.routes.get(&name) else {
        return Ok(false);
    };
    if route.revision != revision
        || cfg.chat_fallbacks.get(primary) != Some(&name)
        || !cfg.routes.get(primary).is_some_and(|r| {
            msg.headers
                .iter()
                .any(|(k, v)| k == "x-svincolo-expect-route-revision" && v == r.revision.as_bytes())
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
    let request = serde_json::to_string(&msg).unwrap();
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
    let mut db = store.db.write().await;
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
            ],
        )
        .await?;
    tx.commit().await?;
    Ok(n == 1)
}
