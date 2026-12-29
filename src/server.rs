use std::{
    convert::Infallible,
    future::Future,
    io,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, atomic::Ordering::Relaxed},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    body::{Body, BodyDataStream, Bytes},
    extract::Request,
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
#[path = "catalog.rs"]
mod catalog;
use catalog::catalog;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use uuid::Uuid;

use crate::{
    client_socket::{ClientSocket, ClientStream, WRITE_STALL},
    config::{Caller, Config, FileInputs, Locality, OverLimit, Priority, Route, Surface},
    managed,
    model::{Model, ModelError, read_model, read_model_prefix},
    multipart::Boundary,
    queue::{self, CallerLimit, Dispatch, Limit, Slots, Wait},
    rate::{AttemptBudget, Rate},
    state::{self, Admission, Capacity, ReloadSignal, Reservation, Snapshot},
    telemetry::{CONNECTIONS, CONNECTIONS_REFUSED, Throttle},
    upstream,
    usage_log::{ManagedUsageEvent, NativeUsageEvent, UsageIdentity},
};

#[path = "durable/mod.rs"]
pub(crate) mod durable;
struct App {
    store: Option<Arc<durable::Store>>,
    spend_dir: Option<PathBuf>,
    ledger: crate::spend::Ledger,
    current: watch::Sender<Arc<Snapshot>>,
    client: reqwest::Client,
    budget: Arc<Capacity>,
    active: Arc<Capacity>,
    submissions: Arc<Capacity>,
    queue_bytes: Arc<Capacity>,
    observation_budget: Arc<Capacity>,
    draining: watch::Sender<bool>,
    /// Ends every connection and job that is still running.
    cut: CancellationToken,
}

impl App {
    fn queued(&self) -> usize {
        self.current
            .borrow()
            .upstreams
            .values()
            .map(|u| u.queue.depth())
            .sum()
    }
    fn shutdown(&self, trigger: &str, start: Instant) {
        let summary = serde_json::json!({"event":"shutdown","trigger":trigger,"active":self.active.used(),"queued":self.queued(),"elapsed_ms":start.elapsed().as_millis()});
        eprintln!("{summary}");
    }
    /// Ends what is still running and keeps its usage records, which are
    /// written when the requests are dropped.
    async fn cut(&self, serving: Pin<&mut impl Future<Output = ()>>) {
        const BOUND: Duration = Duration::from_millis(500);
        self.cut.cancel();
        let _ = tokio::time::timeout(BOUND, serving).await;
        crate::output::flush(BOUND).await;
    }
}
pub async fn serve(config: Config, path: PathBuf, inputs: FileInputs) -> Result<(), String> {
    crate::output::start()?;
    let ca = std::env::var_os("SVINCOLO_EXTRA_CA");
    let client = upstream::client(ca.as_deref().map(std::path::Path::new))?;
    let mut signals =
        ShutdownSignals::new().map_err(|error| format!("signal setup failed: {error}"))?;
    let reload_signal =
        ReloadSignal::new().map_err(|error| format!("reload signal setup failed: {error}"))?;
    // A database that is never reached must not keep the process from ending.
    let store = tokio::select! {
        opened = tokio::time::timeout(DATABASE_TIMEOUT, durable::Store::open(&config)) => {
            opened.map_err(|_| "durable database did not answer within 10 seconds")??
        },
        () = signals.recv() => {
            eprintln!("svincolo: stopped before the durable database was open");
            return Ok(());
        },
    };
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|error| format!("bind failed: {error}"))?;
    eprintln!(
        "svincolo: listening on {}",
        listener.local_addr().map_err(|error| error.to_string())?
    );
    config.print_warnings();
    let mut admission = Admission::default();
    let cloud = CancellationToken::new();
    if config.local_only {
        cloud.cancel();
    }
    let app = Arc::new(App {
        store,
        ledger: Default::default(),
        spend_dir: std::env::var_os("SVINCOLO_SPEND_DIR").map(PathBuf::from),
        client,
        budget: Arc::new(Capacity::default()),
        active: Arc::new(Capacity::default()),
        submissions: Arc::new(Capacity::default()),
        queue_bytes: Arc::new(Capacity::default()),
        observation_budget: Arc::new(Capacity::default()),
        current: watch::Sender::new(admission.snapshot(config, cloud)),
        draining: watch::Sender::new(false),
        cut: CancellationToken::new(),
    });
    let workers = app
        .store
        .as_ref()
        .map(|_| tokio::spawn(durable::run(app.clone())));
    if let Some(path) = std::env::var_os("SVINCOLO_METRICS_FILE") {
        let handle = Arc::downgrade(&app);
        tokio::spawn(async move {
            let path = PathBuf::from(path);
            let mut durable = String::new();
            let mut refresh_at = Instant::now();
            while let Some(app) = handle.upgrade() {
                // The query reads every retained job, so its result is kept.
                if let Some(store) = &app.store
                    && Instant::now() >= refresh_at
                {
                    durable = match durable::metrics(store).await {
                        Some(gauges) => {
                            refresh_at = Instant::now() + DURABLE_GAUGES;
                            gauges
                        }
                        None => "svincolo_durable_up 0\n".into(),
                    };
                }
                crate::telemetry::metrics(
                    &path,
                    &[
                        ("active", app.active.used()),
                        ("submissions", app.submissions.used()),
                        ("queued", app.queued()),
                        ("queued_bytes", app.queue_bytes.used()),
                        ("buffered_bytes", app.budget.used()),
                        ("observation_bytes", app.observation_budget.used()),
                    ],
                    &durable,
                )
                .await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let (stop_accepting, stop) = oneshot::channel();
    let connections = serve_connections(listener, Arc::clone(&app), stop);
    let mut server = std::pin::pin!(async {
        connections.await;
        if let Some(workers) = workers {
            let _ = workers.await;
        }
    });

    tokio::select! {
        () = async {
            if let Some(store)=&app.store {store.disconnected().await}
            else {std::future::pending::<()>().await}
        } => {
            app.cut(server).await;
            return Err("durable database session lost; restart required".into());
        },
        () = &mut server => return Ok(()),
        () = signals.recv() => {},
        () = state::reload(path, Arc::new(inputs), admission, &app.current, app.store.is_some(), reload_signal) => unreachable!(),
    }
    let drain_started = Instant::now();
    app.draining.send_replace(true);
    let (drain_delay, grace) = {
        let snapshot = app.current.borrow();
        (snapshot.config.drain_delay_s, snapshot.config.grace_s)
    };
    tokio::select! {
        () = &mut server => return Ok(()),
        () = signals.recv() => {
            app.shutdown("second_signal", drain_started);
            app.cut(server).await;
            return Ok(());
        },
        () = tokio::time::sleep(Duration::from_secs(drain_delay)) => {},
    }
    let _ = stop_accepting.send(());

    let result = tokio::select! {
        () = signals.recv() => {
            app.shutdown("second_signal", drain_started);
            app.cut(server).await;
            return Ok(());
        },
        result = tokio::time::timeout(Duration::from_secs(grace), &mut server) => result,
    };
    match result {
        Ok(()) => {
            crate::output::flush(
                Duration::from_secs(grace).saturating_sub(
                    drain_started
                        .elapsed()
                        .saturating_sub(Duration::from_secs(drain_delay)),
                ),
            )
            .await;
            app.shutdown("drained", drain_started);
            Ok(())
        }
        Err(_) => {
            app.shutdown("grace_expired", drain_started);
            eprintln!("svincolo: shutdown grace period expired");
            app.cut(server).await;
            Ok(())
        }
    }
}

const DATABASE_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const DURABLE_GAUGES: Duration = Duration::from_secs(15);

async fn accept(listener: &TcpListener, last_error: &mut Option<io::ErrorKind>) -> TcpStream {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                *last_error = None;
                return stream;
            }
            // The client was gone before its connection was accepted.
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                ) => {}
            Err(error) => {
                if last_error.replace(error.kind()) != Some(error.kind()) {
                    eprintln!("svincolo: cannot accept connections: {error}");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn serve_connections(listener: TcpListener, app: Arc<App>, mut stop: oneshot::Receiver<()>) {
    let shutdown = CancellationToken::new();
    let mut connections = JoinSet::new();
    let mut last_error = None;
    loop {
        CONNECTIONS.store(connections.len() as u64, Relaxed);
        tokio::select! {
            biased;
            () = app.cut.cancelled() => break,
            _ = &mut stop => break,
            _ = connections.join_next(), if !connections.is_empty() => {},
            stream = accept(&listener, &mut last_error) => {
                let limit = app.current.borrow().config.max_connections;
                if connections.len() < limit {
                    connections.spawn(serve_connection(stream, Arc::clone(&app), shutdown.clone()));
                } else {
                    static LINES: Throttle = Throttle::new();
                    CONNECTIONS_REFUSED.fetch_add(1, Relaxed);
                    if LINES.pass(Instant::now()).is_some() {
                        eprintln!("svincolo: refusing connections above server.max_connections = {limit}");
                    }
                }
            }
        }
    }
    drop(listener);
    shutdown.cancel();
    loop {
        CONNECTIONS.store(connections.len() as u64, Relaxed);
        tokio::select! {
            ended = connections.join_next() => if ended.is_none() {break},
            () = app.cut.cancelled() => return connections.shutdown().await,
        }
    }
}

async fn serve_connection(stream: TcpStream, app: Arc<App>, shutdown: CancellationToken) {
    let peer = ClientSocket::new(stream);
    let stream = ClientStream::new(peer.clone(), WRITE_STALL);
    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
        let app = Arc::clone(&app);
        let peer = peer.clone();
        async move {
            Ok::<_, Infallible>(dispatch(app, request.map(Body::new), Some(&peer), None).await)
        }
    });
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT);
    let mut connection = std::pin::pin!(http.serve_connection(TokioIo::new(stream), service));
    tokio::select! {
        _ = &mut connection => {},
        () = shutdown.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl ShutdownSignals {
    fn new() -> io::Result<Self> {
        #[cfg(unix)]
        use tokio::signal::unix::{SignalKind, signal};

        Ok(Self {
            #[cfg(unix)]
            interrupt: signal(SignalKind::interrupt())?,
            #[cfg(unix)]
            terminate: signal(SignalKind::terminate())?,
        })
    }

    #[cfg(unix)]
    async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {},
            _ = self.terminate.recv() => {},
        }
    }

    #[cfg(not(unix))]
    async fn recv(&mut self) {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn dispatch(
    app: Arc<App>,
    request: Request,
    peer: Option<&ClientSocket>,
    job: Option<&durable::Job>,
) -> Response {
    let mut drain = app.draining.subscribe();
    let draining = *drain.borrow_and_update();
    let path = request.uri().path();
    if request.method() == Method::GET && path == "/healthz" {
        return StatusCode::OK.into_response();
    }
    if request.method() == Method::GET && path == "/readyz" && !draining {
        if app.store.as_ref().is_some_and(|store| store.unresponsive()) {
            // Probes repeat, so this counts as refused without a log line.
            crate::telemetry::rejected(durable::OFFLINE.code);
            return Metadata::new().describe(durable::OFFLINE, None);
        }
        return StatusCode::OK.into_response();
    }
    let started = Instant::now();
    let mut meta = Metadata::new();
    if let Some(job) = job {
        meta.id = job.id.clone();
    }
    if request.method() == Method::GET
        && path.starts_with("/v1/jobs/")
        && let Some(store) = &app.store
    {
        let snapshot = app.current.borrow().clone();
        let Some(caller) =
            caller_token(request.headers()).and_then(|t| snapshot.config.authenticate(t))
        else {
            return meta.error(durable::AUTH);
        };
        return store.get(&caller.name, &path[9..], false, &drain).await;
    }
    let (surface, discover) = match (request.method(), path) {
        (&Method::POST, "/v1/chat/completions") => (Surface::Chat, false),
        (&Method::POST, "/v1/responses") => (Surface::Responses, false),
        (&Method::POST, "/v1/embeddings") => (Surface::Embeddings, false),
        (&Method::POST, "/v1/audio/transcriptions") => (Surface::Transcriptions, false),
        (&Method::POST, "/v1/images/generations") => (Surface::Images, false),
        (&Method::POST, "/v1/messages" | "/anthropic/v1/messages") => (Surface::Messages, false),
        (&Method::GET, p) if p == "/v1/models" || p.starts_with("/v1/models/") => {
            (Surface::Chat, true)
        }
        (&Method::GET, p)
            if p == "/anthropic/v1/models" || p.starts_with("/anthropic/v1/models/") =>
        {
            (Surface::Messages, true)
        }
        (&Method::GET, "/readyz") => return meta.error(DRAINING),
        _ => {
            let method = match path {
                "/v1/chat/completions"
                | "/v1/responses"
                | "/v1/embeddings"
                | "/v1/audio/transcriptions"
                | "/v1/images/generations"
                | "/v1/messages"
                | "/anthropic/v1/messages" => "POST",
                "/healthz" | "/readyz" | "/v1/models" | "/anthropic/v1/models" => "GET",
                p if p.starts_with("/v1/models/") || p.starts_with("/anthropic/v1/models/") => {
                    "GET"
                }
                _ => return meta.error(Fault::local(404, "unknown_path", "Endpoint unavailable.")),
            };
            let mut response = meta.error(Fault::local(
                405,
                "method_not_allowed",
                "Use the method in the Allow header.",
            ));
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static(method));
            return response;
        }
    };

    let (parts, body) = request.into_parts();
    let headers = &parts.headers;
    let snapshot = Arc::clone(&app.current.borrow());
    let config = &snapshot.config;
    let caller = if let Some(job) = job {
        let Some(c) = config.callers.iter().find(|c| c.name == job.actor) else {
            return meta.error(durable::AUTH);
        };
        Some(c)
    } else if config.callers.is_empty() && app.store.is_some() {
        return meta.error(durable::AUTH);
    } else if config.callers.is_empty() {
        None
    } else {
        let Some(caller) = caller_token(headers).and_then(|token| config.authenticate(token))
        else {
            return meta.error(Fault::local(
                401,
                "caller_key_unknown",
                "Supply a valid router token.",
            ));
        };
        Some(caller)
    };
    meta.caller = Some(caller.map_or("anonymous", |caller| caller.name.as_str()));
    if draining {
        return meta.error(DRAINING);
    }
    if headers.contains_key("x-svincolo-upstream-key") {
        return meta.error(Fault::local(
            403,
            "caller_upstream_key_forbidden",
            "Caller-supplied upstream keys are forbidden.",
        ));
    }
    let require_local = match single_header(headers, "x-svincolo-require-locality") {
        Ok(None) => false,
        Ok(Some(b"local")) => true,
        _ => {
            return meta.error(Fault::local(
                415,
                "unsupported_content",
                "Invalid locality requirement.",
            ));
        }
    };
    if discover {
        return catalog(&snapshot, caller, surface, require_local, &meta, &parts.uri);
    }
    let client_timeout = match single_header(headers, "x-svincolo-timeout-ms") {
        Ok(None) => None,
        Ok(Some(v)) if v.iter().all(u8::is_ascii_digit) => std::str::from_utf8(v)
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|ms| (1..=3_600_000).contains(ms)),
        _ => None,
    };
    if client_timeout.is_none() && headers.contains_key("x-svincolo-timeout-ms") {
        return meta.error(Fault::local(
            400,
            "invalid_timeout",
            "Use one integer timeout in milliseconds from 1 through 3600000.",
        ));
    }
    let request_start = tokio::time::Instant::from_std(started);
    let deadline_for = |route: &Route| {
        request_start
            + Duration::from_millis(
                route
                    .upstream
                    .request_timeout_ms
                    .min(client_timeout.unwrap_or(u64::MAX)),
            )
    };
    let content_type = single_header(headers, "content-type")
        .ok()
        .flatten()
        .and_then(|value| std::str::from_utf8(value).ok())
        .unwrap_or_default();
    let boundary = if surface == Surface::Transcriptions {
        let Some(boundary) = Boundary::from_content_type(content_type) else {
            return meta.error(BAD_MULTIPART);
        };
        Some(boundary)
    } else {
        if !content_type
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .eq_ignore_ascii_case("application/json")
        {
            return meta.error(Fault::local(
                415,
                "unsupported_content",
                "Expected an application/json body.",
            ));
        }
        None
    };
    let bad_body = if boundary.is_some() {
        BAD_MULTIPART
    } else {
        BAD_BODY
    };
    let identity_encoding = match single_header(headers, "content-encoding") {
        Ok(None) => true,
        Ok(Some(value)) => value.eq_ignore_ascii_case(b"identity"),
        Err(()) => false,
    };
    if !identity_encoding {
        return meta.error(Fault::local(
            415,
            "unsupported_content",
            "Expected an uncompressed request body.",
        ));
    }
    let submitting = app.store.is_some() && job.is_none();
    if app.store.is_none() && durable::wants_async(headers) {
        return meta.error(durable::OFFLINE);
    }
    let caller_slot = match caller.filter(|_| !submitting) {
        Some(caller) => {
            let max = caller.max_concurrent.unwrap_or(usize::MAX);
            let slot = snapshot.callers[&caller.name].reserve(1, max);
            if slot.is_none() && caller.over_limit == OverLimit::Refuse {
                return meta.error(queue::CALLER_BUSY.into());
            }
            slot
        }
        None => None,
    };
    // Keep ingress available when every execution slot is occupied. Both
    // stages still draw from the same byte budget.
    let capacity = if submitting {
        &app.submissions
    } else {
        &app.active
    };
    let Some(active) = capacity.reserve(1, config.max_in_flight) else {
        return meta.error(Fault::local(
            429,
            "server_busy",
            "The server is at capacity.",
        ));
    };
    let length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let mut upload = match Upload::new(config, &app.budget, body, length, bad_body) {
        Ok(upload) => upload,
        Err(fault) => return meta.error(fault),
    };
    if let Some(ms) = client_timeout {
        upload.deadline = upload
            .deadline
            .min(request_start + Duration::from_millis(ms));
    }
    let admission_drain = drain.clone();
    let admission_for = |route: &Route, slots, priority, wait_ms| {
        let upstream = &snapshot.upstreams[&route.upstream.name];
        let rate = |per_minute, burst| Rate {
            burst,
            per_minute,
            generation: snapshot.generation,
            effective_at: snapshot.published_at,
        };
        Dispatch {
            active: Limit {
                capacity: &app.active,
                max: config.max_in_flight,
            },
            caller: caller.map(|caller| CallerLimit {
                name: &caller.name,
                limit: Limit {
                    capacity: &snapshot.callers[&caller.name],
                    max: caller.max_concurrent.unwrap_or(usize::MAX),
                },
                over_limit: caller.over_limit,
            }),
            upstream: Limit {
                capacity: upstream,
                max: route.upstream.max_concurrent.unwrap_or(usize::MAX),
            },
            wait: Wait {
                limit: if app.store.is_some() {
                    0
                } else {
                    route.upstream.queue_limit
                },
                aging: route
                    .upstream
                    .background_aging_ms
                    .map(Duration::from_millis),
                duration: Duration::from_millis(wait_ms),
                priority,
                budget: &app.queue_bytes,
                bytes: 0,
                max_bytes: (config.max_buffered_bytes / 2)
                    .min(config.max_buffered_bytes - config.max_body_bytes),
                resumed: None,
                spent: Duration::ZERO,
            },
            slots,
            rate: AttemptBudget::new(
                // A durable retry already paid the caller's token.
                caller
                    .filter(|_| job.is_none_or(|j| j.attempt == 1))
                    .map(|caller| {
                        (
                            &snapshot.callers[&caller.name].rate,
                            rate(caller.requests_per_minute, caller.burst),
                        )
                    }),
                (
                    &upstream.rate,
                    rate(route.upstream.requests_per_minute, route.upstream.burst),
                ),
            ),
            drain: admission_drain.clone(),
            peer,
        }
    };
    let mut slots = Slots::upload(active, caller_slot);
    let mut provisional = None;
    let mut upload_cloud = None;
    // Both prefix admission and full parsing apply identical routing rules.
    // Keep an authorized route for error metadata even on policy rejection.
    let may_switch = submitting
        && surface == Surface::Chat
        && !headers.contains_key("x-svincolo-expect-route-revision")
        && matches!(
            single_header(headers, "x-svincolo-no-retry"),
            Ok(None | Some(b"false"))
        );
    let standby = |name: &str| {
        config
            .chat_fallbacks
            .get(name)
            .filter(|_| may_switch && !config.routes.contains_key(name))
    };
    let resolve = |name: &str| {
        // The caller always authorizes the public model in the original body.
        // The alternate is internal queue metadata, never a caller header.
        let destination = if let Some(target) = job
            .and_then(|j| j.alternate.as_ref())
            .or_else(|| standby(name))
        {
            if surface != Surface::Chat || config.chat_fallbacks.get(name) != Some(target) {
                return Err(NO_ROUTE);
            }
            target.as_str()
        } else {
            name
        };
        let route = config.routes.get(destination).ok_or(NO_ROUTE)?;
        if caller.is_some_and(|caller| !caller.permits_surface(name, surface)) {
            return Err(Fault::local(
                403,
                "route_not_permitted",
                "This caller cannot use the route.",
            ));
        }
        Ok((
            route,
            route_policy(
                route,
                surface,
                headers,
                snapshot.cloud.is_cancelled(),
                require_local,
            ),
        ))
    };
    if snapshot.upload_queue && app.store.is_none() {
        let prefix = tokio::select! {
            biased;
            _ = drain.wait_for(|draining| *draining) => return meta.error(DRAINING),
            result = upload.prefix(boundary.as_ref()) => result,
        };
        let name = match prefix {
            Ok(name) => name,
            Err(fault) => return meta.error(fault),
        };
        if let Some(name) = name
            && let Ok((route, Ok(()))) = resolve(&name)
            && route.upstream.queue_limit > 0
            && let Ok((priority, wait_ms)) =
                queue_preferences(headers, caller, route.upstream.max_wait_ms)
            && wait_ms > 0
        {
            let mut admission = admission_for(route, std::mem::take(&mut slots), priority, wait_ms);
            admission.wait.bytes = upload.retained();
            upload_cloud = (route.locality == Locality::Cloud).then_some(&snapshot.cloud);
            let wait_started = tokio::time::Instant::now();
            let admitted = tokio::select! {
                biased;
                () = cloud_cancelled(upload_cloud) => Err(LOCAL_ONLY),
                () = tokio::time::sleep_until(deadline_for(route)) => Err(UPLOAD_TIMED_OUT),
                result = admission.resume_upload(|| upload.release_unused()) => result.map_err(Into::into),
            };
            if let Err(fault) = admitted {
                meta.route = Some((&name, route));
                return meta.error(fault);
            }
            upload.deadline = (upload.deadline + wait_started.elapsed()).min(deadline_for(route));
            provisional = Some((name, admission));
        }
    }
    let body = tokio::select! {
        biased;
        _ = drain.wait_for(|draining| *draining) => return meta.error(DRAINING),
        () = cloud_cancelled(upload_cloud) => return meta.error(LOCAL_ONLY),
        result = upload.finish() => result,
    };
    let (body, retained_bytes) = match body {
        Ok(body) => body,
        Err(fault) => return meta.error(fault),
    };
    let parsed = match &boundary {
        Some(boundary) => boundary.read_upload(&body),
        None => read_model(&body).map(|model| (model, None)),
    };
    let (model, audio) = match parsed {
        Ok(model) => model,
        Err(ModelError::Invalid) => return meta.error(bad_body),
        Err(ModelError::Missing) => return meta.error(NO_ROUTE),
        Err(ModelError::Duplicate) => {
            return meta.error(Fault::local(
                415,
                "ambiguous_model",
                "More than one model was supplied.",
            ));
        }
    };
    let (route, decision) = match resolve(&model.name) {
        Ok(selected) => selected,
        Err(fault) => {
            // Only a configured name gets as far as a permission check.
            meta.denied = (fault.status == 403).then_some(model.name.as_str());
            return meta.error(fault);
        }
    };
    meta.route = Some((&model.name, route));
    if let Err(fault) = decision {
        return meta.error(fault);
    }
    if surface == Surface::Responses
        && let Err(message) = route.validate_responses(&body)
    {
        return meta.error(Fault::local(400, "unsupported_response_field", message));
    }
    if let (Some(bytes), Some(limit)) = (audio, route.max_audio_bytes)
        && bytes.len() > limit
    {
        return meta.error(Fault::local(
            413,
            "audio_too_large",
            "The file exceeds this route's audio byte limit.",
        ));
    }
    if surface == Surface::Images
        && let Err(fault) = validate_image(&body, route)
    {
        return meta.error(fault);
    }
    let cloud = (route.locality == Locality::Cloud).then_some(&snapshot.cloud);
    if *drain.borrow() {
        return meta.error(DRAINING);
    }
    let settings = route.managed.as_ref().filter(|_| surface == Surface::Chat);
    if submitting {
        let wait_limit = route
            .upstream
            .durable_wait_ms
            .min(client_timeout.unwrap_or(u64::MAX));
        let (priority, wait) = match queue_preferences(headers, caller, wait_limit) {
            Ok(p) => p,
            Err(f) => return meta.error(f),
        };
        // Refuse what no worker could send before it takes a queue place. The
        // worker prepares the request again, so a full budget only skips this.
        if let Some(settings) = settings {
            if let Err(fault) = retry_preference(headers) {
                return meta.error(fault);
            }
            let working = app.budget.reserve(
                managed::WORK_RESERVATION as usize,
                config.max_buffered_bytes,
            );
            if working.is_some()
                && let Err(error) = managed::prepare(&body, &route.upstream_model, settings)
            {
                let details = managed::error_details(&error);
                return meta.error_with_details(error.into(), details);
            }
        }
        let submission = durable::Submission {
            parts: &parts,
            body: &body,
            caller: caller.unwrap(),
            route,
            alternate: standby(&model.name).map(String::as_str),
            fallback: if may_switch && standby(&model.name).is_none() {
                config.chat_fallbacks.get(&model.name).and_then(|name| {
                    config
                        .routes
                        .get(name)
                        .map(|r| (name.as_str(), r.revision.as_str()))
                })
            } else {
                None
            },
            model: &model.name,
            priority,
            wait,
            max: config.max_in_flight,
        };
        let store = app.store.as_ref().unwrap();
        let receipt = store.submit(submission).await;
        drop(body);
        drop(slots);
        return match receipt {
            Ok((id, actor, asynchronous)) => store.get(&actor, &id, !asynchronous, &drain).await,
            Err(f) => meta.error(f),
        };
    }
    let mut admission = if let Some((name, admission)) = provisional {
        if name != model.name {
            return meta.error(bad_body);
        }
        admission
    } else {
        let (priority, wait_ms) =
            match queue_preferences(headers, caller, route.upstream.max_wait_ms) {
                Ok(preferences) => preferences,
                Err(fault) => return meta.error(fault),
            };
        admission_for(route, slots, priority, wait_ms)
    };
    admission.wait.bytes =
        retained_bytes + settings.map_or(0, |_| managed::WORK_RESERVATION as usize);
    let mut working = None;
    // Retried jobs retain their public ID and send fence. Each dispatch
    // needs its own usage record and outstanding spend reservation.
    let request_id = match job {
        Some(j) if j.attempt > 1 => format!("{}-{}", j.id, j.attempt),
        _ => meta.id.clone(),
    };
    let target = upstream::Target {
        durable: app.store.as_deref().zip(job.map(|j| j.id.as_str())),
        spend_dir: app.spend_dir.as_deref(),
        ledger: &app.ledger,
        request_id: &request_id,
        deadline: deadline_for(route),
        stream_deadline: client_timeout.map(|_| deadline_for(route)),
        caller: caller.map_or("anonymous", |c| c.name.as_str()),
        client: &app.client,
        upstream: &route.upstream,
        headers,
        query: parts.uri.query(),
    };
    let Ok(mut ticket) = crate::output::reserve() else {
        return meta.error(Fault::local(
            503,
            "accounting_backpressure",
            "The accounting output is unavailable.",
        ));
    };
    let mut native = settings.is_none().then(|| {
        NativeUsageEvent::new(
            UsageIdentity::new(&request_id, caller, route, &model.name, ticket.take()),
            surface,
            audio.and_then(crate::audio_duration::milliseconds),
        )
        .with_request(&body)
    });
    let dispatch = async {
        if let Some(settings) = settings {
            let no_retry = match retry_preference(headers) {
                Ok(no_retry) => no_retry,
                Err(fault) => return meta.error(fault),
            };
            let Some(permit) = app.budget.reserve(
                managed::WORK_RESERVATION as usize,
                config.max_buffered_bytes,
            ) else {
                return meta.error(Fault {
                    message: "Managed work exceeds the buffer budget.",
                    ..BODY_BUDGET
                });
            };
            working = Some(permit);
            let prepared = match managed::prepare(&body, &route.upstream_model, settings) {
                Ok(prepared) => prepared,
                Err(error) => {
                    let details = managed::error_details(&error);
                    return meta.error_with_details(error.into(), details);
                }
            };
            drop(body);
            meta.dropped_params = prepared.dropped_params.join(",");
            let mut usage = ManagedUsageEvent {
                identity: UsageIdentity::new(
                    &request_id,
                    caller,
                    route,
                    &model.name,
                    ticket.take(),
                ),
                report: managed::Report::default(),
            };
            let result = prepared
                .run(&target, &mut admission, no_retry, &mut usage.report)
                .await;
            meta.attempts = usage.report.attempts;
            meta.structured_mode = usage.report.mode.map(|mode| mode.as_str());
            drop(usage);
            match result {
                Ok(mut response) => {
                    meta.write_headers(response.headers_mut(), "upstream", "true");
                    response
                }
                Err(error) => meta.error_with_details(error.failure.into(), error.details),
            }
        } else {
            let body = match outbound_body(
                body,
                &model,
                &route.upstream_model,
                config.max_body_bytes,
                boundary.as_ref(),
            ) {
                Ok(outbound) => outbound,
                Err(fault) => return meta.error(fault),
            };
            let event = native.as_mut().expect("raw requests record native usage");
            let result =
                upstream::forward(&target, surface, body, &mut admission, &mut event.attempts)
                    .await;
            meta.attempts = event.attempts;
            if let Ok(response) = &result {
                event.observe(response, &app.observation_budget, config.max_buffered_bytes);
            }
            match result {
                Ok(mut response) => {
                    meta.write_headers(response.headers_mut(), "upstream", "true");
                    response
                }
                Err(error) => meta.error(error.into()),
            }
        }
    };
    let response = if let Some(cloud) = cloud {
        let response = tokio::select! {
            biased;
            () = cloud.cancelled() => None,
            response = dispatch => Some(response),
        };
        let Some(response) = response else {
            let reached = if admission.slots.dispatched() {
                log_locality_cut(&meta.id);
                "unknown"
            } else {
                "false"
            };
            return meta.error(Fault {
                reached,
                ..LOCAL_ONLY
            });
        };
        response
    } else {
        dispatch.await
    };
    if meta.attempts > 0 {
        let headers = response.headers();
        let event = serde_json::json!({
            "event": "destination",
            "stage": "response_head",
            "request_id": meta.id,
            "dispatch_id": request_id,
            "caller": caller.map_or("anonymous", |caller| caller.name.as_str()),
            "route": model.name,
            "route_revision": route.revision,
            "provider": route.upstream.provider,
            "upstream_model": route.upstream_model,
            "locality": route.locality.as_str(),
            "surface": surface.as_str(),
            "structured_mode": meta.structured_mode,
            "attempts": meta.attempts,
            "status": response.status().as_u16(),
            "error_code": response.extensions().get::<ErrorCode>().map(|code| code.0),
            "origin": headers["x-svincolo-origin"].to_str().expect("origin metadata"),
            "provider_reached": headers["x-svincolo-provider-reached"].to_str().expect("reach metadata"),
            "queue_ms": admission.wait.spent.as_millis(),
            "duration_ms": started.elapsed().as_millis(),
        });
        crate::output::diagnostic(event);
    }
    let (parts, body) = response.into_parts();
    let expected = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|h| h.to_str().ok()?.parse().ok())
        .or_else(|| http_body::Body::size_hint(&body).exact());
    Response::from_parts(
        parts,
        Body::new(ActiveResponse {
            body,
            _slots: admission.slots,
            _working: working,
            native,
            cloud_cancel: cloud.map(|token| Box::pin(token.clone().cancelled_owned())),
            completion: crate::telemetry::Completion::new(
                meta.id,
                request_id,
                expected,
                started,
                meta.attempts > 0,
            ),
        }),
    )
}

fn outbound_body(
    body: Bytes,
    model: &Model,
    target: &str,
    limit: usize,
    boundary: Option<&Boundary>,
) -> Result<upstream::OutboundBody, Fault> {
    if target == model.name {
        return Ok(upstream::OutboundBody {
            len: body.len(),
            body: body.into(),
            rewritten: false,
        });
    }

    let replacement = match boundary {
        Some(boundary) if boundary.allows_value(target) => target.to_owned(),
        Some(_) => return Err(BAD_MULTIPART),
        None => serde_json::to_string(target).expect("serializing a model string"),
    };
    // A multipart name can have its length in the headers just before it.
    let (start, replacement) = match &model.length {
        Some(digits) => {
            let headers = std::str::from_utf8(&body[digits.end..model.span.start])
                .expect("validated part headers");
            let length = replacement.len();
            (digits.start, format!("{length}{headers}{replacement}"))
        }
        None => (model.span.start, replacement),
    };
    let len = body.len() - (model.span.end - start) + replacement.len();
    if len > limit {
        return Err(TOO_LARGE);
    }
    // Both slices retain the original buffer and its ingress budget reservation.
    let chunks = [
        body.slice(..start),
        Bytes::from(replacement),
        body.slice(model.span.end..),
    ];
    Ok(upstream::OutboundBody {
        body: reqwest::Body::wrap_stream(futures_util::stream::iter(
            chunks.into_iter().map(Ok::<_, Infallible>),
        )),
        len,
        rewritten: true,
    })
}

/// Streamed image answers carry usage in events the router does not read, so
/// they would escape cost records and spending caps.
fn validate_image(body: &[u8], route: &Route) -> Result<(), Fault> {
    #[derive(serde::Deserialize)]
    struct Options {
        stream: Option<serde_json::Value>,
        partial_images: Option<serde_json::Value>,
        n: Option<serde_json::Value>,
        size: Option<serde_json::Value>,
    }
    // A repeated field fails here, so the provider cannot read a different value.
    let options: Options = serde_json::from_slice(body).map_err(|_| BAD_BODY)?;
    if let Some(limit) = route.max_images
        && let Some(n) = &options.n
        && !n
            .as_u64()
            .is_some_and(|v| (1..=u64::from(limit)).contains(&v))
    {
        return Err(Fault::local(
            400,
            "image_count_limit",
            "The image count is outside this route's allowed range.",
        ));
    }
    if !route.image_sizes.is_empty()
        && !options
            .size
            .as_ref()
            .and_then(|v| v.as_str())
            .is_some_and(|size| route.image_sizes.iter().any(|allowed| allowed == size))
    {
        return Err(Fault::local(
            400,
            "image_size_unavailable",
            "Choose an explicit image size allowed on this route.",
        ));
    }
    let streamed = options.stream == Some(serde_json::Value::Bool(true));
    let partial = options
        .partial_images
        .is_some_and(|value| !value.is_null() && value != 0);
    if streamed || partial {
        return Err(Fault::local(
            400,
            "streaming_unsupported",
            "Image generation is forwarded only without streaming or partial images.",
        ));
    }
    Ok(())
}

async fn cloud_cancelled(cloud: Option<&CancellationToken>) {
    if let Some(cloud) = cloud {
        cloud.cancelled().await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn route_policy(
    route: &Route,
    surface: Surface,
    headers: &HeaderMap,
    local_only: bool,
    require_local: bool,
) -> Result<(), Fault> {
    if !route.surfaces.contains(&surface) {
        return Err(Fault::local(
            404,
            "capability_unavailable",
            "This API surface is unavailable on the requested route.",
        ));
    }
    if let Some(fault) = locality_fault(route, local_only, require_local) {
        return Err(fault);
    }
    match single_header(headers, "x-svincolo-expect-route-revision") {
        Ok(None) => {}
        Ok(Some(expected)) if expected == route.revision.as_bytes() => {}
        Ok(Some(expected))
            if expected.len() == route.revision.len()
                && expected
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)) =>
        {
            return Err(Fault::local(
                409,
                "route_revision_mismatch",
                "The route has changed. Refresh discovery before resubmitting.",
            ));
        }
        _ => {
            return Err(Fault::local(
                400,
                "invalid_route_revision",
                "Supply one lowercase hexadecimal route revision.",
            ));
        }
    }
    Ok(())
}

fn locality_fault(route: &Route, local_only: bool, require_local: bool) -> Option<Fault> {
    match (route.locality, local_only, require_local) {
        (Locality::Cloud, true, _) => Some(LOCAL_ONLY),
        (Locality::Cloud, false, true) => Some(Fault::local(
            403,
            "locality_refused",
            "This request requires a local route.",
        )),
        _ => None,
    }
}

fn log_locality_cut(request_id: &str) {
    let event = serde_json::json!({
        "event": "request_cut",
        "request_id": request_id,
        "outcome": "cut_by_local_only",
    });
    crate::output::diagnostic(event);
}

struct ActiveResponse {
    body: Body,
    _slots: Slots,
    _working: Option<Reservation>,
    native: Option<NativeUsageEvent>,
    cloud_cancel: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    completion: crate::telemetry::Completion,
}

impl http_body::Body for ActiveResponse {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, axum::Error>>> {
        if self
            .cloud_cancel
            .as_mut()
            .is_some_and(|cancel| cancel.as_mut().poll(cx).is_ready())
        {
            self.cloud_cancel = None;
            self.body = Body::empty();
            self.completion.outcome = "locality_cut";
            log_locality_cut(&self.completion.id);
            return Poll::Ready(Some(Err(axum::Error::new(io::Error::other(
                "stream cut by local-only policy",
            )))));
        }
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Ok(f))) => {
                if let Some(b) = f.data_ref() {
                    self.completion.frame(b.len());
                }
            }
            Poll::Ready(Some(Err(error))) => {
                self.completion.outcome = upstream::interruption(error);
            }
            Poll::Ready(None) => self.completion.outcome = "complete",
            Poll::Pending => {}
        }
        if let Some(event) = &mut self.native {
            match &frame {
                Poll::Ready(Some(Ok(frame))) => {
                    if let Some(data) = frame.data_ref() {
                        event.feed(data);
                    }
                }
                Poll::Ready(None) => event.finish(),
                _ => {}
            }
        }
        if self
            .native
            .as_ref()
            .is_some_and(NativeUsageEvent::stream_failed)
        {
            self.completion.outcome = "protocol_error";
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a [u8]>, ()> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let first = values.next().map(HeaderValue::as_bytes);
    if values.next().is_some() {
        Err(())
    } else {
        Ok(first)
    }
}

fn retry_preference(headers: &HeaderMap) -> Result<bool, Fault> {
    match single_header(headers, "x-svincolo-no-retry") {
        Ok(None | Some(b"false")) => Ok(false),
        Ok(Some(b"true")) => Ok(true),
        _ => Err(Fault::local(
            415,
            "unsupported_content",
            "Invalid retry preference.",
        )),
    }
}

fn queue_preferences(
    headers: &HeaderMap,
    caller: Option<&Caller>,
    upstream_wait: u64,
) -> Result<(Priority, u64), Fault> {
    let priority = match single_header(headers, "x-svincolo-priority") {
        Ok(None | Some(b"interactive")) => {
            caller.map_or(Priority::Interactive, |caller| caller.priority)
        }
        Ok(Some(b"background")) => Priority::Background,
        _ => return Err(INVALID_QUEUE_PREFERENCE),
    };
    let wait = match single_header(headers, "x-svincolo-max-wait-ms") {
        Ok(None) => upstream_wait,
        Ok(Some(bytes)) if bytes.iter().all(u8::is_ascii_digit) => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .ok_or(INVALID_QUEUE_PREFERENCE)?
            .min(upstream_wait),
        _ => return Err(INVALID_QUEUE_PREFERENCE),
    };
    Ok((priority, wait))
}

fn caller_token(headers: &HeaderMap) -> Option<&[u8]> {
    let bearer = match single_header(headers, "authorization").ok()? {
        None => None,
        Some(value) => {
            let separator = value.iter().position(|byte| *byte == b' ')?;
            let (scheme, token) = value.split_at(separator);
            if !scheme.eq_ignore_ascii_case(b"bearer") {
                return None;
            }
            Some(token.trim_ascii_start())
        }
    };
    let api_key = single_header(headers, "x-api-key").ok()?;
    match (bearer, api_key) {
        (Some(left), Some(right)) if left != right => None,
        _ => bearer.or(api_key),
    }
}

struct BufferedRequest {
    bytes: Vec<u8>,
    _permit: Reservation,
}

impl AsRef<[u8]> for BufferedRequest {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

const PREFIX_LIMIT: usize = 8192;
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(30);

struct Upload {
    stream: BodyDataStream,
    bytes: Vec<u8>,
    permit: Reservation,
    capacity: usize,
    buffer_limit: usize,
    declared: bool,
    incremental: bool,
    eof: bool,
    bad_body: Fault,
    deadline: tokio::time::Instant,
}

impl Upload {
    fn new(
        config: &Config,
        budget: &Arc<Capacity>,
        body: Body,
        declared: Option<u64>,
        bad_body: Fault,
    ) -> Result<Self, Fault> {
        let max = config.max_body_bytes;
        if declared.is_some_and(|length| length > max as u64) {
            return Err(TOO_LARGE);
        }
        let capacity = declared.map_or(max, |length| length as usize);
        let incremental = declared.is_none() && config.incremental_uploads;
        let permit = budget
            .reserve(
                if incremental { 1 } else { capacity.max(1) },
                config.max_buffered_bytes,
            )
            .ok_or(BODY_BUDGET)?;
        Ok(Self {
            stream: body.into_data_stream(),
            bytes: Vec::new(),
            permit,
            capacity,
            buffer_limit: config.max_buffered_bytes,
            incremental,
            declared: declared.is_some(),
            eof: false,
            bad_body,
            deadline: tokio::time::Instant::now() + UPLOAD_TIMEOUT,
        })
    }

    async fn next(&mut self) -> Result<Option<Bytes>, Fault> {
        if self.eof {
            return Ok(None);
        }
        let frame = self.stream.next().await;
        match frame {
            Some(Ok(chunk)) if chunk.len() <= self.capacity - self.bytes.len() => Ok(Some(chunk)),
            Some(Ok(_)) => Err(TOO_LARGE),
            Some(Err(_)) => Err(self.bad_body),
            None => {
                self.eof = true;
                Ok(None)
            }
        }
    }

    async fn prefix(&mut self, boundary: Option<&Boundary>) -> Result<Option<String>, Fault> {
        tokio::time::timeout_at(self.deadline, self.read_prefix(boundary))
            .await
            .map_err(|_| UPLOAD_TIMED_OUT)?
    }

    async fn read_prefix(&mut self, boundary: Option<&Boundary>) -> Result<Option<String>, Fault> {
        // Limit both the retained prefix and the cost of rescanning tiny frames.
        // A frame crossing the limit goes straight to full-body validation.
        let limit = PREFIX_LIMIT.min(self.capacity / 2);
        let mut scan_at = 1;
        while self.bytes.len() < limit {
            let Some(chunk) = self.next().await? else {
                return Ok(None);
            };
            let len = self.bytes.len() + chunk.len();
            let reserve = if len <= limit {
                len.next_power_of_two().min(limit)
            } else {
                self.capacity
            };
            if self.incremental {
                self.grow(len)?;
            } else {
                self.bytes.reserve_exact(reserve - self.bytes.len());
            }
            self.bytes.extend_from_slice(&chunk);
            if len > limit {
                break;
            }
            if len >= scan_at {
                let found = match boundary {
                    Some(boundary) => boundary.read_model_prefix(&self.bytes),
                    None => read_model_prefix(&self.bytes),
                };
                if found.is_some() {
                    return Ok(found);
                }
                scan_at = len.saturating_mul(2).min(limit);
            }
        }
        Ok(None)
    }

    fn retained(&self) -> usize {
        self.bytes.capacity().min(self.capacity).max(1)
    }

    fn release_unused(&mut self) {
        self.permit.shrink_to(self.retained());
    }

    async fn finish(mut self) -> Result<(Bytes, usize), Fault> {
        if !self.incremental && !self.permit.grow_to(self.capacity.max(1), self.buffer_limit) {
            return Err(BODY_BUDGET);
        }
        if !self.incremental && !self.eof {
            self.bytes.reserve_exact(self.capacity - self.bytes.len());
        }
        tokio::time::timeout_at(self.deadline, self.read_remaining())
            .await
            .map_err(|_| UPLOAD_TIMED_OUT)??;
        if self.declared && self.bytes.len() != self.capacity {
            return Err(self.bad_body);
        }
        // Compact short, unknown-length bodies while both initialized copies
        // still fit inside the original full-body reservation.
        if !self.incremental && !self.declared && self.bytes.len() <= self.capacity / 2 {
            self.bytes.shrink_to_fit();
        }
        let retained = self.retained();
        self.release_unused();
        Ok((
            Bytes::from_owner(BufferedRequest {
                bytes: self.bytes,
                _permit: self.permit,
            }),
            retained,
        ))
    }

    fn grow(&mut self, len: usize) -> Result<(), Fault> {
        if len <= self.bytes.capacity() {
            return Ok(());
        }
        let target = len
            .checked_next_power_of_two()
            .unwrap_or(self.capacity)
            .min(self.capacity);
        if !self.permit.grow_to(target, self.buffer_limit) {
            return Err(BODY_BUDGET);
        }
        self.bytes.reserve_exact(target - self.bytes.len());
        Ok(())
    }

    async fn read_remaining(&mut self) -> Result<(), Fault> {
        while let Some(chunk) = self.next().await? {
            if self.incremental {
                self.grow(self.bytes.len() + chunk.len())?;
            }
            self.bytes.extend_from_slice(&chunk);
        }
        Ok(())
    }
}

#[cfg(test)]
async fn read_body(
    config: &Config,
    budget: &Arc<Capacity>,
    body: Body,
    declared: Option<u64>,
    bad_body: Fault,
) -> Result<(Bytes, usize), Fault> {
    Upload::new(config, budget, body, declared, bad_body)?
        .finish()
        .await
}

#[derive(Clone, Copy)]
struct Fault {
    status: u16,
    code: &'static str,
    message: &'static str,
    reached: &'static str,
    retry_after: Option<u64>,
    param: Option<&'static str>,
}

impl Fault {
    const fn local(status: u16, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            reached: "false",
            retry_after: None,
            param: None,
        }
    }
}

impl From<upstream::Failure> for Fault {
    fn from(error: upstream::Failure) -> Self {
        Self {
            status: error.status.as_u16(),
            code: error.code,
            message: error.message,
            reached: error.reached,
            retry_after: error.retry_after,
            param: None,
        }
    }
}

const NO_ROUTE: Fault = Fault::local(
    404,
    "route_not_found",
    "No route matches the requested model.",
);
const BAD_BODY: Fault = Fault::local(
    415,
    "body_not_json",
    "Expected a valid JSON object with a string model.",
);
const BAD_MULTIPART: Fault = Fault::local(
    415,
    "body_not_multipart",
    "Expected a multipart/form-data audio upload with a file and a model.",
);
const TOO_LARGE: Fault = Fault::local(413, "body_too_large", "The request exceeds the body limit.");
const UPLOAD_TIMED_OUT: Fault = Fault::local(
    408,
    "request_body_timeout",
    "The request body took too long to arrive.",
);
const BODY_BUDGET: Fault = Fault::local(
    429,
    "body_budget_exhausted",
    "The request buffer is at capacity.",
);
const DRAINING: Fault = Fault::local(503, "draining", "The router is shutting down.");
const INVALID_QUEUE_PREFERENCE: Fault = Fault::local(
    400,
    "invalid_queue_preference",
    "Invalid priority or queue wait preference.",
);
const LOCAL_ONLY: Fault = Fault::local(
    403,
    "local_only",
    "The router is restricted to local routes.",
);

/// The code of an error that the router wrote itself.
#[derive(Clone, Copy)]
struct ErrorCode(&'static str);

struct Metadata<'a> {
    id: String,
    caller: Option<&'a str>,
    route: Option<(&'a str, &'a Route)>,
    /// A route this caller may not use. The response must not describe it.
    denied: Option<&'a str>,
    attempts: u8,
    structured_mode: Option<&'static str>,
    dropped_params: String,
}

impl Metadata<'_> {
    fn new() -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            caller: None,
            route: None,
            denied: None,
            attempts: 0,
            structured_mode: None,
            dropped_params: String::new(),
        }
    }

    fn write_headers(&self, headers: &mut HeaderMap, origin: &'static str, reached: &'static str) {
        if let Ok(revision) = HeaderValue::from_str(crate::BUILD_REVISION) {
            headers.insert("x-svincolo-build", revision);
        }
        headers.insert("x-svincolo-origin", HeaderValue::from_static(origin));
        headers.insert(
            "x-svincolo-provider-reached",
            HeaderValue::from_static(reached),
        );
        headers.insert(
            "x-svincolo-version",
            HeaderValue::from_static(env!("CARGO_PKG_VERSION")),
        );
        headers.insert(
            "x-svincolo-request-id",
            HeaderValue::from_str(&self.id).expect("UUID header"),
        );
        if let Some((name, route)) = self.route {
            let name = HeaderValue::from_str(name).expect("validated route name");
            headers.insert("x-svincolo-route", name.clone());
            headers.insert("x-svincolo-requested-route", name);
            headers.insert(
                "x-svincolo-upstream-model",
                HeaderValue::from_str(&route.upstream_model).expect("validated model ID"),
            );
            headers.insert(
                "x-svincolo-route-revision",
                HeaderValue::from_str(&route.revision).expect("hex digest header"),
            );
            headers.insert(
                "x-svincolo-provider",
                HeaderValue::from_str(&route.upstream.provider).expect("validated provider label"),
            );
            headers.insert(
                "x-svincolo-locality",
                HeaderValue::from_static(route.locality.as_str()),
            );
            headers.insert("x-svincolo-attempts", u16::from(self.attempts).into());
        }
        if let Some(mode) = self.structured_mode {
            headers.insert("x-svincolo-structured-mode", HeaderValue::from_static(mode));
        }
        if !self.dropped_params.is_empty() {
            headers.insert(
                "x-svincolo-dropped-params",
                HeaderValue::from_str(&self.dropped_params).expect("known parameter names"),
            );
        }
    }

    fn error(&self, fault: Fault) -> Response {
        self.error_with_details(fault, None)
    }

    fn error_with_details(&self, fault: Fault, details: Option<serde_json::Value>) -> Response {
        crate::telemetry::rejected(fault.code);
        if fault.status == 429 {
            let constraint = match (fault.code, fault.message) {
                ("body_budget_exhausted", "Managed work exceeds the buffer budget.") => {
                    "managed_work_bytes"
                }
                ("body_budget_exhausted", _) => "request_bytes",
                ("queue_full", "The queued byte budget is exhausted.") => "queued_bytes",
                ("queue_full", message) if message == durable::CALLER_FULL.message => {
                    "caller_queue_slots"
                }
                ("queue_full", _) => "queue_slots",
                ("server_busy", _) => "active_slots",
                (other, _) => other,
            };
            let event = serde_json::json!({
                "event": "admission_refused",
                "request_id": self.id,
                "caller": self.caller,
                "route": self.route.map(|(name, _)| name),
                "provider": self.route.map(|(_, route)| &route.upstream.provider),
                "reason": fault.code,
                "constraint": constraint,
                "attempts": self.attempts,
            });
            crate::output::diagnostic(event);
        } else if self.attempts == 0 && fault.reached == "false" {
            self.log_refusal(fault);
        }
        self.describe(fault, details)
    }

    /// Later failures have a destination event. These would leave no trace.
    fn log_refusal(&self, fault: Fault) {
        static UNKNOWN_KEYS: Throttle = Throttle::new();
        if !matches!(fault.status, 401 | 402 | 403 | 503) || fault.code == DRAINING.code {
            return;
        }
        // Anyone can send a wrong key as often as they like.
        let suppressed = if fault.status == 401 {
            match UNKNOWN_KEYS.pass(Instant::now()) {
                Some(suppressed) => suppressed,
                None => return,
            }
        } else {
            0
        };
        let mut event = serde_json::json!({
            "event": "request_refused",
            "request_id": self.id,
            "status": fault.status,
            "code": fault.code,
            "caller": self.caller,
            "route": self.route.map(|(name, _)| name).or(self.denied),
        });
        if fault.status == 401 {
            event["suppressed"] = suppressed.into();
        }
        crate::output::diagnostic(event);
    }

    /// Writes the error without counting a refused request.
    fn describe(&self, fault: Fault, details: Option<serde_json::Value>) -> Response {
        let kind = match fault.status {
            401 => "authentication_error",
            402 => "billing_error",
            403 => "permission_error",
            404 => "not_found_error",
            408 | 504 => "timeout_error",
            413 => "request_too_large",
            400 | 405 | 409 | 415 => "invalid_request_error",
            429 => "rate_limit_error",
            503 => "overloaded_error",
            _ => "api_error",
        };
        let code = if fault.code == "provider_spend_cap_reached" {
            "spend_cap_reached"
        } else {
            fault.code
        };
        let mut body = serde_json::json!({
            "type": "error",
            "error": { "type": kind, "code": code, "message": fault.message, "param": fault.param },
            "request_id": self.id,
        });
        if let Some(serde_json::Value::Object(details)) = details {
            body["error"]
                .as_object_mut()
                .expect("error object")
                .extend(details);
        }
        let mut response = Response::new(Body::from(body.to_string()));
        *response.status_mut() = StatusCode::from_u16(fault.status).expect("valid fault status");
        response.extensions_mut().insert(ErrorCode(fault.code));
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert("x-should-retry", HeaderValue::from_static("false"));
        if matches!(fault.status, 402 | 429 | 503) {
            headers.insert(header::RETRY_AFTER, fault.retry_after.unwrap_or(1).into());
        }
        self.write_headers(headers, "router", fault.reached);
        if matches!(
            fault.code,
            "upstream_unreachable" | "provider_spend_cap_reached"
        ) {
            headers.insert("x-svincolo-failure", HeaderValue::from_static(fault.code));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn catalog_hides_cancelled_cloud_routes_before_snapshot_publication() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("svincolo.toml");
        std::fs::write(
            &path,
            r#"version = 1
[server]
discover_by_default = false
[[upstream]]
name = "mock"
kind = "openai_compatible"
base_url = "https://mock.invalid/v1"
[[route]]
name = "high"
upstream = "mock"
upstream_model = "model-snapshot"
locality = "cloud"
surfaces = { chat = "raw" }
discover = true
"#,
        )
        .unwrap();
        let cloud = CancellationToken::new();
        let snapshot = Admission::default().snapshot(Config::load(&path).unwrap(), cloud.clone());
        assert!(!snapshot.config.local_only);
        let meta = Metadata::new();
        for local_only in [false, true] {
            if local_only {
                cloud.cancel();
            }
            let response = catalog(
                &snapshot,
                None,
                Surface::Chat,
                false,
                &meta,
                &"/v1/models".parse().unwrap(),
            );
            let body = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let data: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(data["svincolo"]["local_only"], local_only);
            let routes = data["data"].as_array().unwrap();
            assert_eq!(routes.len(), usize::from(!local_only));
        }
    }

    #[tokio::test]
    async fn body_budget_stays_reserved_until_the_last_reference_drops() {
        let config = Config {
            chat_fallbacks: Default::default(),
            listen: "127.0.0.1:0".parse().unwrap(),
            max_in_flight: 1,
            max_connections: 2,
            drain_delay_s: 0,
            grace_s: 1,
            local_only: true,
            max_body_bytes: 4,
            incremental_uploads: false,
            max_buffered_bytes: 4,
            routes: Default::default(),
            callers: Vec::new(),
            warnings: Vec::new(),
            disabled_routes: Vec::new(),
        };
        let budget = Arc::new(Capacity::default());
        let Ok((body, retained)) =
            read_body(&config, &budget, Body::from("xy"), None, BAD_BODY).await
        else {
            panic!("the first body should fit");
        };
        assert_eq!(retained, 2);
        assert!(
            read_body(&config, &budget, Body::from("ab"), Some(2), BAD_BODY)
                .await
                .is_ok()
        );
        let outbound = body.clone();
        drop(body);
        let Err(fault) = read_body(&config, &budget, Body::from("abc"), Some(3), BAD_BODY).await
        else {
            panic!("the outbound buffer still holds the reservation");
        };
        assert_eq!(fault.code, "body_budget_exhausted");
        drop(outbound);
        assert!(
            read_body(&config, &budget, Body::from("abc"), Some(3), BAD_BODY)
                .await
                .is_ok()
        );
        let mut config = config;
        config.incremental_uploads = true;
        config.max_body_bytes = 16 << 20;
        config.max_buffered_bytes = 16 << 20;
        let mut bodies = vec![];
        for _ in 0..16 {
            bodies.push(
                read_body(&config, &budget, Body::from(vec![0; 4096]), None, BAD_BODY)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        assert_eq!(budget.used(), 16 * 4096);
        let other = budget
            .reserve(
                config.max_buffered_bytes - budget.used() - 3,
                config.max_buffered_bytes,
            )
            .unwrap();
        assert_eq!(
            read_body(&config, &budget, Body::from("abcd"), None, BAD_BODY)
                .await
                .err()
                .unwrap()
                .code,
            "body_budget_exhausted"
        );
        drop(other);
        drop(bodies);
        assert_eq!(budget.used(), 0);
    }
}
