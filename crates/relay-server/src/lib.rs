//! Local authenticated HTTP and WebSocket server for RelayDB.
#![forbid(unsafe_code)]

mod agent;
mod browser;
#[cfg(test)]
mod permit_trace_tests;
mod persistent_expiry;
#[cfg(feature = "prepared-relayql")]
mod prepared_relayql;
mod reactive_socket;
pub use persistent_expiry::{PersistentExpiryMetrics, PersistentExpiryScope};
#[cfg(feature = "workflow-event-triggers")]
pub use persistent_expiry::{VoiceExpiryMetrics, VoiceExpiryScope};
#[cfg(feature = "webrtc")]
mod rtc;
#[cfg(feature = "studio")]
mod studio;
#[cfg(feature = "studio")]
pub use studio::operator::{StudioOperatorOptions, serve_with_studio_operator};
mod tokens;
#[cfg(feature = "workflow-runtime")]
mod workflow_runtime;
#[cfg(feature = "webrtc")]
pub use rtc::{IceServer, RtcOptions};
#[cfg(feature = "workflow-runtime")]
pub use workflow_runtime::WorkflowRuntimeScope;

use std::{
    collections::HashMap,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::{Bytes, to_bytes},
    extract::{
        Request as HttpRequest, State, WebSocketUpgrade,
        ws::{Message as Frame, WebSocket},
    },
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{AUTHORIZATION, HOST, ORIGIN},
        uri::Authority,
    },
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use relay_core::{
    Database, EphemeralSubscription, Error, EventFilter, LatencyHistogram, PartitionEvents,
    PartitionOffset, PermitTiming, SessionFence, StreamCursor, Tenant, VoiceCancellation,
    VoiceFrameReceiver, with_request_deadline,
};
use relay_protocol::{Command, MAX_MESSAGE_BYTES, Message, Request, VERSION, WireError};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{MissedTickBehavior, timeout},
};

const REQUEST_DEADLINE: Duration = Duration::from_secs(3);
const WRITE_DEADLINE: Duration = Duration::from_secs(3);
const HEARTBEAT: Duration = Duration::from_secs(15);
const IDLE: Duration = Duration::from_secs(45);
const RATE_WINDOW: Duration = Duration::from_secs(1);
const MAX_INFLIGHT_PER_SOCKET: usize = 8;
const MAX_TRACKED_TENANTS: usize = 4096;
const PERMIT_TRACE_HEADER: &str = "x-relaydb-permit-trace";
const MAX_PERMIT_TRACE_BYTES: usize = 8 * 1024;

#[cfg(feature = "benchmark-native-trace")]
#[doc(hidden)]
pub fn benchmark_timing_origin() -> Instant {
    static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *ORIGIN.get_or_init(Instant::now)
}

#[derive(Clone)]
struct App {
    db: Arc<Database>,
    shutdown: watch::Sender<bool>,
    rate: Option<Arc<TenantRateLimit>>,
    signer: tokens::Signer,
    agent_models: Option<Arc<agent::Models>>,
    metrics: ServerMetrics,
    browser: browser::Browser,
    permit_trace_enabled: bool,
    #[cfg(feature = "prepared-relayql")]
    prepared_relayql: Arc<prepared_relayql::Registry>,
    #[cfg(feature = "reactive-shared-evaluation")]
    reactive_sharing: Arc<reactive_socket::shared::Evaluation>,
    #[cfg(feature = "webrtc")]
    rtc: Option<Arc<rtc::Rtc>>,
}

struct TenantRateLimit {
    windows: Mutex<HashMap<String, (Instant, u32)>>,
    requests_per_window: NonZeroU32,
}

impl App {
    fn admit(&self, tenant: &str) -> bool {
        self.admit_with_retry(tenant).is_ok()
    }

    // Only the trusted pre-execution rate limiter may issue this retry hint.
    fn admit_with_retry(&self, tenant: &str) -> Result<(), u64> {
        let Some(rate) = &self.rate else {
            return Ok(());
        };
        let mut entries = rate.windows.lock().expect("rate limiter mutex poisoned");
        let now = Instant::now();
        if entries.len() >= MAX_TRACKED_TENANTS && !entries.contains_key(tenant) {
            entries.retain(|_, (start, _)| now.duration_since(*start) < RATE_WINDOW);
            if entries.len() >= MAX_TRACKED_TENANTS {
                return Err(RATE_WINDOW.as_millis() as u64);
            }
        }
        let (start, used) = entries.entry(tenant.into()).or_insert((now, 0));
        if now.duration_since(*start) >= RATE_WINDOW {
            (*start, *used) = (now, 0);
        }
        if *used >= rate.requests_per_window.get() {
            let remaining = RATE_WINDOW.saturating_sub(now.duration_since(*start));
            return Err((remaining.as_micros().div_ceil(1_000) as u64).max(1));
        }
        *used += 1;
        Ok(())
    }
}

/// Observed age of event metadata when each WebSocket frame is sent.
#[derive(Clone, Default)]
pub struct ServerMetrics {
    delivery: Arc<Mutex<LatencyHistogram>>,
    persistent_expiry: Arc<Mutex<PersistentExpiryMetrics>>,
    #[cfg(feature = "reactive-shared-evaluation")]
    reactive_sharing: Arc<reactive_socket::shared::Counters>,
}

#[cfg(feature = "reactive-shared-evaluation")]
pub use reactive_socket::shared::ReactiveSharingMetrics;

impl ServerMetrics {
    #[cfg(feature = "reactive-shared-evaluation")]
    pub fn reactive_sharing(&self) -> ReactiveSharingMetrics {
        self.reactive_sharing.snapshot()
    }

    pub fn delivery_age(&self) -> LatencyHistogram {
        self.delivery
            .lock()
            .expect("delivery metrics mutex poisoned")
            .clone()
    }

    pub fn persistent_expiry(&self) -> PersistentExpiryMetrics {
        self.persistent_expiry
            .lock()
            .expect("persistent expiry metrics mutex poisoned")
            .clone()
    }

    fn update_persistent_expiry(&self, update: impl FnOnce(&mut PersistentExpiryMetrics)) {
        update(
            &mut self
                .persistent_expiry
                .lock()
                .expect("persistent expiry metrics mutex poisoned"),
        );
    }

    fn sent(&self, message: &Message) {
        let pages: Vec<&relay_core::EventPage> = match message {
            Message::Events { page, .. } | Message::ReactiveChanges { page, .. } => vec![page],
            Message::TenantEvents { partitions, .. } => {
                partitions.iter().map(|entry| &entry.page).collect()
            }
            _ => return,
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let mut delivery = self
            .delivery
            .lock()
            .expect("delivery metrics mutex poisoned");
        for event in pages.into_iter().flat_map(|page| &page.events) {
            delivery.record(Duration::from_millis(
                now.saturating_sub(event.occurred_at_ms).max(0) as u64,
            ));
        }
    }
}

/// Run a loopback server. The connection cap covers sockets, including active upgrades.
pub async fn serve(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    serve_with_metrics(
        listener,
        db,
        max_connections,
        ServerMetrics::default(),
        shutdown,
    )
    .await
}

#[derive(Default)]
pub struct ServerOptions {
    pub browser_origin: Option<String>,
    pub persistent_memory_expiry: Vec<PersistentExpiryScope>,
    #[cfg(feature = "workflow-event-triggers")]
    pub voice_session_expiry: Vec<VoiceExpiryScope>,
    #[cfg(feature = "workflow-runtime")]
    pub workflow_runtime: Vec<WorkflowRuntimeScope>,
    #[cfg(feature = "webrtc")]
    pub rtc: Option<RtcOptions>,
}

#[derive(Clone)]
struct Identity {
    id: String,
    expires_at: Option<u64>,
}

impl Identity {
    fn from_tenant(tenant: &Tenant<'_>) -> Self {
        Self {
            id: tenant.credential_id().to_owned(),
            expires_at: tenant.credential_expires_at(),
        }
    }

    async fn resolve<'a>(&self, db: &'a Database) -> relay_core::Result<Tenant<'a>> {
        db.authenticate_transport_identity(self.id.clone(), self.expires_at)
            .await
    }
}

pub async fn serve_with_metrics(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    metrics: ServerMetrics,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    serve_with_options(
        listener,
        db,
        max_connections,
        metrics,
        ServerOptions::default(),
        shutdown,
    )
    .await
}

pub async fn serve_with_options(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    metrics: ServerMetrics,
    options: ServerOptions,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    serve_with_rate_policy(
        listener,
        db,
        max_connections,
        metrics,
        options,
        None,
        shutdown,
    )
    .await
}

/// Loopback-only capacity fixture. Zero runs without a tenant quota. Positive
/// policies from 100 through 2,000 reproduce the historical capacity screens.
#[cfg(feature = "benchmark-rate-policy")]
#[doc(hidden)]
pub async fn serve_capacity_fixture(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    requests_per_tenant: u32,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    if requests_per_tenant != 0 && !(100..=2_000).contains(&requests_per_tenant) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid benchmark rate policy",
        ));
    }
    serve_with_rate_policy(
        listener,
        db,
        max_connections,
        ServerMetrics::default(),
        ServerOptions::default(),
        NonZeroU32::new(requests_per_tenant),
        shutdown,
    )
    .await
}

async fn serve_with_rate_policy(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    metrics: ServerMetrics,
    options: ServerOptions,
    tenant_request_limit: Option<NonZeroU32>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() || !(1..=4096).contains(&max_connections) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "RelayDB expects a loopback listener and a connection limit in 1..=4096",
        ));
    }
    let (stop, _) = watch::channel(false);
    persistent_expiry::validate(&options.persistent_memory_expiry)?;
    #[cfg(feature = "workflow-event-triggers")]
    persistent_expiry::validate_voice(
        &options.voice_session_expiry,
        options.persistent_memory_expiry.len(),
    )?;
    #[cfg(feature = "workflow-runtime")]
    workflow_runtime::validate(&options.workflow_runtime)?;
    let signer = tokens::Signer::new(db.token_signing_key().await.map_err(io::Error::other)?);
    let permit_trace_enabled = options.browser_origin.is_none()
        && std::env::var_os("RELAYDB_PERMIT_TRACE").is_some_and(|value| value == "1");
    let browser = browser::Browser::new(options.browser_origin)?;
    #[cfg(feature = "webrtc")]
    let rtc = options.rtc.map(rtc::Rtc::new).transpose()?.map(Arc::new);
    let idle_database = db.clone();
    let mut idle_stop = stop.subscribe();
    let memory_retention = agent::reap_memory(db.clone(), stop.subscribe());
    let persistent_expiry = persistent_expiry::run(
        db.clone(),
        options.persistent_memory_expiry,
        #[cfg(feature = "workflow-event-triggers")]
        options.voice_session_expiry,
        metrics.clone(),
        stop.subscribe(),
    );
    #[cfg(feature = "workflow-runtime")]
    let workflow_runtime =
        workflow_runtime::run(db.clone(), options.workflow_runtime, stop.subscribe());
    #[cfg(not(feature = "workflow-runtime"))]
    let workflow_runtime = std::future::pending::<()>();
    let app = App {
        db,
        shutdown: stop.clone(),
        rate: tenant_request_limit.map(|requests_per_window| {
            Arc::new(TenantRateLimit {
                windows: Mutex::default(),
                requests_per_window,
            })
        }),
        signer,
        agent_models: agent::Models::from_env()?.map(Arc::new),
        metrics,
        browser: browser.clone(),
        permit_trace_enabled,
        #[cfg(feature = "prepared-relayql")]
        prepared_relayql: Arc::default(),
        #[cfg(feature = "reactive-shared-evaluation")]
        reactive_sharing: Arc::default(),
        #[cfg(feature = "webrtc")]
        rtc: rtc.clone(),
    };
    let router = Router::new()
        .merge(agent::routes())
        .route("/v1/command", post(http_command))
        .route("/v1/access", post(issue_access))
        .route("/v1/ws", get(websocket))
        .route("/v1/ws-ticket", post(browser::issue_ticket));
    #[cfg(feature = "studio")]
    let router = router.merge(studio::routes());
    #[cfg(feature = "webrtc")]
    let router = if rtc.is_some() {
        router.route("/v1/rtc/offer", post(rtc::offer))
    } else {
        router
    };
    let router = router
        .layer(axum::middleware::from_fn_with_state(browser, browser::cors))
        .with_state(app);
    let permits = Arc::new(Semaphore::new(max_connections));
    let serve = axum::serve(
        LimitedListener {
            listener,
            permits: permits.clone(),
        },
        router,
    )
    .with_graceful_shutdown(async move {
        shutdown.await;
        stop.send_replace(true);
    });
    let reaper = async {
        let Some(idle) = idle_database.idle_unload() else {
            let _ = idle_stop.changed().await;
            return;
        };
        let mut interval = tokio::time::interval(idle.min(Duration::from_secs(15)));
        loop {
            tokio::select! {
                _ = idle_stop.changed() => break,
                _ = interval.tick() => {
                    let _ = idle_database.reap_idle_shards(idle).await;
                }
            }
        }
    };
    let mut serve = std::pin::pin!(std::future::IntoFuture::into_future(serve));
    tokio::select! {
        result = &mut serve => result?,
        () = reaper => serve.await?,
        () = memory_retention => serve.await?,
        () = persistent_expiry => serve.await?,
        () = workflow_runtime => serve.await?,
    }
    let _closed = timeout(
        Duration::from_secs(8),
        permits.acquire_many(max_connections as u32),
    )
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "connections did not finish shutting down",
        )
    })?
    .map_err(io::Error::other)?;
    #[cfg(feature = "webrtc")]
    if let Some(rtc) = rtc {
        rtc.wait_closed().await?;
    }
    Ok(())
}

#[derive(Default)]
struct HttpStages {
    authorization: Duration,
    decode: Duration,
    dispatch: Duration,
}

#[derive(Default)]
struct HttpPermitTrace {
    timing: Option<PermitTiming>,
}

impl HttpPermitTrace {
    fn attach(self, mut reply: Response) -> Response {
        if let Some(timing) = self.timing
            && !matches!(
                reply.status(),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
            )
            && let Some(header) = permit_trace_header(&timing)
        {
            reply.headers_mut().insert(PERMIT_TRACE_HEADER, header);
        }
        reply
    }
}

fn permit_trace_header(timing: &PermitTiming) -> Option<HeaderValue> {
    let mut snapshot = timing.snapshot();
    let mut value = serde_json::to_string(&snapshot).ok()?;
    if value.len() > MAX_PERMIT_TRACE_BYTES {
        snapshot.lost = true;
        snapshot.events.clear();
        snapshot.stages.clear();
        value = serde_json::to_string(&snapshot).ok()?;
    }
    HeaderValue::from_str(&value).ok()
}

fn direct_diagnostic_request(headers: &HeaderMap) -> bool {
    let mut hosts = headers.get_all(HOST).iter();
    let host = hosts
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok());
    hosts.next().is_none()
        && host.is_some_and(|authority| {
            let host = authority.host();
            host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        })
        && !headers.contains_key(ORIGIN)
        && [
            "forwarded",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-proto",
            "x-real-ip",
        ]
        .iter()
        .all(|name| !headers.contains_key(*name))
}

async fn http_command(State(app): State<App>, request: HttpRequest) -> Response {
    let mut permit_trace = HttpPermitTrace::default();
    let trace = (app.permit_trace_enabled
        && request
            .headers()
            .get(PERMIT_TRACE_HEADER)
            .is_some_and(|value| value == "1")
        && direct_diagnostic_request(request.headers()))
    .then_some(&mut permit_trace);
    if request
        .headers()
        .get("x-relaydb-timing")
        .is_none_or(|value| value != "1")
    {
        let reply = receive_http_command(&app, request, None, trace).await;
        return permit_trace.attach(reply.into_response());
    }
    #[cfg(feature = "benchmark-native-trace")]
    let (timing_origin, arrival) = (benchmark_timing_origin(), Instant::now());
    let received = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut stages = HttpStages::default();
    let reader = relay_core::RequestReadTiming::default();
    let result = reader
        .measure(Box::pin(receive_http_command(
            &app,
            request,
            Some(&mut stages),
            trace,
        )))
        .await;
    let serialize_start = Instant::now();
    let mut reply = result.into_response();
    let serialization = serialize_start.elapsed();
    let millis = |time: Duration| time.as_secs_f64() * 1000.0;
    let timing = format!(
        "auth;dur={:.3}, decode;dur={:.3}, dispatch;dur={:.3}, serialize;dur={:.3}, reader_queue;dur={:.3}, reader_service;dur={:.3}, reader_calls;desc=\"{}\", reader_refused;desc=\"{}\", writer_queue;dur={:.3}, writer_service;dur={:.3}, writer_calls;desc=\"{}\", catalog_queue;dur={:.3}, catalog_service;dur={:.3}, catalog_calls;desc=\"{}\", catalog_refused;desc=\"{}\", arrival_unix_ns;desc=\"{received}\"",
        millis(stages.authorization),
        millis(stages.decode),
        millis(stages.dispatch),
        millis(serialization),
        millis(reader.queue_time()),
        millis(reader.service_time()),
        reader.reads(),
        reader.refusals(),
        millis(reader.write_queue_time()),
        millis(reader.write_service_time()),
        reader.writes(),
        millis(reader.catalog_queue_time()),
        millis(reader.catalog_service_time()),
        reader.catalog_calls(),
        reader.catalog_refusals(),
    );
    #[cfg(feature = "benchmark-fingerprint")]
    let timing = format!(
        "{timing}, fingerprint;dur={:.3}",
        millis(reader.fingerprint_time())
    );
    #[cfg(feature = "benchmark-native-trace")]
    let timing = {
        let elapsed = |instant: Instant| instant.duration_since(timing_origin).as_nanos();
        let mut timing = format!("{timing}, arrival_elapsed_ns;desc=\"{}\"", elapsed(arrival));
        if let Some((enqueued, started)) = reader.single_write_span() {
            use std::fmt::Write;
            let _ = write!(
                timing,
                ", writer_enqueued_elapsed_ns;desc=\"{}\", writer_started_elapsed_ns;desc=\"{}\"",
                elapsed(enqueued),
                elapsed(started),
            );
        }
        timing
    };
    if let Ok(header) = HeaderValue::from_str(&timing) {
        reply.headers_mut().insert("server-timing", header);
    }
    permit_trace.attach(reply)
}

async fn receive_http_command(
    app: &App,
    request: HttpRequest,
    mut stages: Option<&mut HttpStages>,
    trace: Option<&mut HttpPermitTrace>,
) -> (StatusCode, Json<Message>) {
    let entered = stages.is_some().then(Instant::now);
    let authentication = authenticate(app, request.headers()).await;
    if let (Some(stages), Some(entered)) = (stages.as_mut(), entered) {
        stages.authorization = entered.elapsed();
    }
    let tenant = match authentication {
        Ok(tenant) => tenant,
        Err((status, code)) => return (status, Json(Message::error(None, code))),
    };
    let entered = stages.is_some().then(Instant::now);
    let body = match timeout(
        REQUEST_DEADLINE,
        to_bytes(request.into_body(), MAX_MESSAGE_BYTES),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(Message::error(None, "INVALID_BODY")),
            );
        }
        Err(_) => {
            return (
                StatusCode::GATEWAY_TIMEOUT,
                Json(Message::error(None, "DEADLINE_EXCEEDED")),
            );
        }
    };
    let request = match decode(&body) {
        Ok(request) => request,
        Err((request_id, code)) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(Message::error(request_id, code)),
            );
        }
    };
    if let (Some(stages), Some(entered)) = (stages.as_mut(), entered) {
        stages.decode = entered.elapsed();
    }
    let entered = stages.is_some().then(Instant::now);
    let (status, message) = if let Some(trace) = trace {
        let timing = PermitTiming::now();
        // Keep the full dispatch future out of the additional traced branch's
        // state. The normal path needs no extra allocation.
        let result = timing
            .measure(Box::pin(execute(app, &tenant, request)))
            .await;
        trace.timing = Some(timing);
        result
    } else {
        execute(app, &tenant, request).await
    };
    if let (Some(stages), Some(entered)) = (stages, entered) {
        stages.dispatch = entered.elapsed();
    }
    (status, Json(message))
}

async fn issue_access(State(app): State<App>, headers: HeaderMap) -> (StatusCode, Json<Value>) {
    let result = async {
        let token = bearer(&headers).ok_or(Error::Unauthorized)?;
        let tenant = app.db.authenticate(token).await?;
        if !app.admit(tenant.id()) {
            return Err(Error::Overloaded);
        }
        app.signer.access(&tenant)
    };
    match timeout(REQUEST_DEADLINE, result).await {
        Ok(Ok((access_token, expires_at))) => (
            StatusCode::OK,
            Json(json!({ "access_token": access_token, "expires_at": expires_at })),
        ),
        Ok(Err(error)) => {
            let (status, code) = status(&error);
            (status, Json(json!({ "error": { "code": code } })))
        }
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({ "error": { "code": "DEADLINE_EXCEEDED" } })),
        ),
    }
}

async fn authenticate_token<'a>(app: &'a App, token: &str) -> relay_core::Result<Tenant<'a>> {
    if token.contains('.') {
        let (id, expiry) = app.signer.verify_access(token)?;
        app.db.authenticate_credential(id, expiry).await
    } else {
        app.db.authenticate(token).await
    }
}

async fn websocket(
    State(app): State<App>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let identity = if headers.contains_key(AUTHORIZATION) {
        authenticate(&app, &headers)
            .await
            .map(|tenant| Identity::from_tenant(&tenant))
    } else {
        app.browser
            .take(&headers)
            .ok_or((StatusCode::UNAUTHORIZED, "UNAUTHORIZED"))
    };
    let identity = match identity {
        Ok(identity) => identity,
        Err((status, code)) => return (status, Json(Message::error(None, code))).into_response(),
    };
    // Also reject expired or revoked ticket identities before sending an upgrade response.
    if !matches!(
        timeout(REQUEST_DEADLINE, identity.resolve(&app.db)).await,
        Ok(Ok(_))
    ) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(Message::error(None, "UNAUTHORIZED")),
        )
            .into_response();
    }
    upgrade
        .protocols(["relaydb.v1"])
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .max_write_buffer_size(512 * 1024)
        .on_upgrade(move |socket| async move {
            if let Ok(Ok(tenant)) = timeout(REQUEST_DEADLINE, identity.resolve(&app.db)).await {
                run_socket(&app, &tenant, WireSocket::WebSocket(Box::new(socket))).await;
            }
        })
}

async fn authenticate<'a>(
    app: &'a App,
    headers: &HeaderMap,
) -> Result<Tenant<'a>, (StatusCode, &'static str)> {
    let token = bearer(headers).ok_or((StatusCode::UNAUTHORIZED, "UNAUTHORIZED"))?;
    timeout(REQUEST_DEADLINE, authenticate_token(app, token))
        .await
        .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED"))?
        .map_err(|error| status(&error))
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let (scheme, token) = headers.get(AUTHORIZATION)?.to_str().ok()?.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then_some(token)
}

fn decode(body: &[u8]) -> Result<Request, (Option<String>, &'static str)> {
    let request: Request = serde_json::from_slice(body).map_err(|_| (None, "INVALID_REQUEST"))?;
    if request.request_id.is_empty() || request.request_id.len() > 128 {
        return Err((None, "INVALID_REQUEST_ID"));
    }
    if request.version != VERSION {
        return Err((Some(request.request_id), "UNSUPPORTED_VERSION"));
    }
    Ok(request)
}

fn command_deadline(command: &Command) -> Duration {
    use relay_core::persistent_memory::{EMBEDDING_REINDEX_TIMEOUT, PersistentMemoryRequest};
    match command {
        Command::RelayQl {
            timeout_ms: Some(ms),
            ..
        }
        | Command::RelayQlExecute {
            timeout_ms: Some(ms),
            ..
        } if *ms > 0 => Duration::from_millis((*ms).into()).min(REQUEST_DEADLINE),
        Command::PersistentMemory { request, .. }
            if matches!(
                request.as_ref(),
                PersistentMemoryRequest::ReindexEmbedding { .. }
            ) =>
        {
            EMBEDDING_REINDEX_TIMEOUT
        }
        #[cfg(feature = "graph")]
        Command::Search { request, .. }
            if matches!(
                request.as_ref(),
                relay_core::retrieval::SearchRequest::Rebuild { .. }
                    | relay_core::retrieval::SearchRequest::Verify
            ) =>
        {
            Duration::from_millis(request.timeout().unwrap_or(0)).max(REQUEST_DEADLINE)
        }
        _ => REQUEST_DEADLINE,
    }
}

#[cfg(test)]
#[test]
fn relayql_can_shorten_but_cannot_extend_the_command_deadline() {
    for (timeout_ms, deadline) in [
        (None, REQUEST_DEADLINE),
        (Some(1), Duration::from_millis(1)),
        (Some(3001), REQUEST_DEADLINE),
    ] {
        let command = Command::RelayQl {
            statement: "SELECT * FROM notes".into(),
            parameters: Default::default(),
            scan_limit: 8,
            timeout_ms,
        };
        assert_eq!(command_deadline(&command), deadline);
    }
}

#[cfg(test)]
#[test]
fn memory_embedding_reindex_uses_only_its_maintenance_deadline() {
    use serde_json::json;
    let command = |request| {
        serde_json::from_value::<Command>(json!({
            "op": "persistent_memory",
            "collection": "memory",
            "request": request,
        }))
        .unwrap()
    };
    assert_eq!(
        command_deadline(&command(json!({
            "op": "reindex_embedding",
            "embedding": {"model": "test", "version": "1", "dimensions": 384}
        }))),
        relay_core::persistent_memory::EMBEDDING_REINDEX_TIMEOUT
    );
    for request in [
        json!({"op": "recall", "query": {}}),
        json!({"op": "reindex"}),
    ] {
        assert_eq!(command_deadline(&command(request)), REQUEST_DEADLINE);
    }
}

#[cfg(all(test, not(feature = "graph"), feature = "sqlite-backend"))]
#[tokio::test]
async fn graph_memory_command_has_explicit_feature_gate() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(relay_core::Options::new(temp.path()))
        .await
        .unwrap();
    let (_, key) = db.provision_tenant("context".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    for command in ["graph_memory_context", "intelligent_context"] {
        let op = serde_json::from_value(json!({"op": command, "query": {}})).unwrap();
        assert!(matches!(
            dispatch(&tenant, op).await,
            Err(Error::Invalid("graph feature is disabled"))
        ));
    }
    db.close().await.unwrap();
}

async fn execute(app: &App, tenant: &Tenant<'_>, request: Request) -> (StatusCode, Message) {
    if reactive_socket::is_control(&request.command) {
        let (status, code) = if cfg!(feature = "reactive-subscriptions") {
            (StatusCode::BAD_REQUEST, "WEBSOCKET_REQUIRED")
        } else {
            (StatusCode::NOT_IMPLEMENTED, "UNSUPPORTED_CAPABILITY")
        };
        return (status, Message::error(Some(request.request_id), code));
    }
    if let Err(delay_ms) = app.admit_with_retry(tenant.id()) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Message::rate_limited(request.request_id, delay_ms),
        );
    }
    if !cfg!(feature = "workflow-event-triggers")
        && matches!(&request.command, Command::WorkflowTrigger { .. })
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    if !cfg!(all(
        feature = "agent-task-checkpoints",
        feature = "remote-durable-workflows"
    )) && matches!(&request.command, Command::DurableWorkflow { request, .. }
            if request.get("op").and_then(Value::as_str) == Some("task_checkpoint"))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    if !cfg!(all(
        feature = "agent-inbox",
        feature = "remote-durable-workflows"
    )) && matches!(&request.command, Command::DurableWorkflow { request, .. }
            if request.get("op").and_then(Value::as_str) == Some("agent_inbox"))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    if !cfg!(feature = "agent-tool-execution")
        && matches!(&request.command, Command::DurableWorkflow { request, .. }
            if request.get("op").and_then(Value::as_str) == Some("tool_execution"))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    if !cfg!(feature = "agent-declarative-execution")
        && matches!(&request.command, Command::DurableWorkflow { request, .. }
            if (request["op"] == "task_checkpoint"
                && (request["request"]["op"] == "start_declared"
                    || request["request"]["action"]["action"] == "advance_declared"))
                || (request["op"] == "tool_execution" && request["request"]["op"] == "retire_page"))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    if (!cfg!(feature = "relayql") && matches!(&request.command, Command::RelayQl { .. }))
        || (!cfg!(feature = "prepared-relayql") && is_prepared_relayql(&request.command))
        || (!cfg!(feature = "unified-agent-context")
            && matches!(&request.command, Command::UnifiedAgentContext { .. }))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY"),
        );
    }
    let request_id = Some(request.request_id);
    let deadline = command_deadline(&request.command);
    let run = async {
        #[cfg(feature = "prepared-relayql")]
        if is_prepared_relayql(&request.command) {
            return app.prepared_relayql.dispatch(tenant, request.command).await;
        }
        dispatch(tenant, request.command).await
    };
    match with_request_deadline(deadline, run).await {
        Ok(result) => (
            StatusCode::OK,
            Message::Response {
                version: VERSION,
                request_id,
                result,
            },
        ),
        Err(error) => (status(&error).0, operation_error(request_id, &error)),
    }
}

fn is_prepared_relayql(command: &Command) -> bool {
    matches!(
        command,
        Command::RelayQlPrepare { .. }
            | Command::RelayQlExecute { .. }
            | Command::RelayQlInvalidate { .. }
    )
}

async fn dispatch(tenant: &Tenant<'_>, command: Command) -> relay_core::Result<Value> {
    Ok(match command {
        Command::Get { collection, id } => {
            serde_json::to_value(tenant.get_versioned(collection, id).await?)?
        }
        Command::List {
            collection,
            after_id,
            limit,
        } => {
            if limit > 8 {
                return Err(Error::Invalid("wire list limit is eight documents"));
            }
            serde_json::to_value(tenant.list_versioned(collection, after_id, limit).await?)?
        }
        Command::QueryDocuments { collection, query } => {
            serde_json::to_value(tenant.query_documents(collection, *query).await?)?
        }
        #[cfg(feature = "relayql")]
        Command::RelayQl {
            statement,
            parameters,
            scan_limit,
            timeout_ms,
        } => {
            if timeout_ms
                .is_some_and(|ms| ms == 0 || Duration::from_millis(ms.into()) > REQUEST_DEADLINE)
            {
                return Err(Error::Invalid("RelayQL timeout exceeds command bounds"));
            }
            serde_json::to_value(
                tenant
                    .relayql_with_parameters(&statement, scan_limit, &parameters)
                    .await?,
            )?
        }
        #[cfg(not(feature = "relayql"))]
        Command::RelayQl { .. } => return Err(Error::Invalid("RelayQL is disabled")),
        Command::RelayQlPrepare { .. }
        | Command::RelayQlExecute { .. }
        | Command::RelayQlInvalidate { .. } => {
            return Err(Error::Invalid(
                "prepared RelayQL requires the command service",
            ));
        }
        Command::Transact {
            mutations,
            idempotency_key,
            priority,
        } => serde_json::to_value(
            tenant
                .transact_with_priority(mutations, idempotency_key, priority)
                .await?,
        )?,
        #[cfg(feature = "graph")]
        Command::Search {
            collection,
            request,
        } => serde_json::to_value(tenant.search(collection, *request).await?)?,
        #[cfg(feature = "graph")]
        Command::GraphRag {
            collection,
            request,
        } => serde_json::to_value(tenant.graphrag(collection, *request).await?)?,
        #[cfg(feature = "graph")]
        Command::GraphQuery { collection, query } => {
            if query.limits.max_result_bytes > MAX_MESSAGE_BYTES / 2 {
                return Err(Error::Invalid("graph result budget exceeds wire limit"));
            }
            serde_json::to_value(tenant.graph_query_detailed(collection, *query).await?)?
        }
        #[cfg(feature = "graph")]
        Command::GraphMemoryContext { query } => {
            serde_json::to_value(tenant.graph_memory_context(*query).await?)?
        }
        #[cfg(feature = "graph")]
        Command::IntelligentContext { query } => {
            serde_json::to_value(tenant.intelligent_context(*query).await?)?
        }
        #[cfg(feature = "unified-agent-context")]
        Command::UnifiedAgentContext { query } => {
            // Keep checkpoint assembly and write state out of the shared
            // dispatcher frame used by ordinary reads and agent tools.
            serde_json::to_value(Box::pin(tenant.unified_agent_context(*query)).await?)?
        }
        #[cfg(not(feature = "unified-agent-context"))]
        Command::UnifiedAgentContext { .. } => {
            return Err(Error::Invalid(
                "unified agent context is disabled in this build",
            ));
        }
        #[cfg(feature = "graph")]
        Command::GraphTransact {
            collection,
            mutations,
            idempotency_key,
            priority,
        } => serde_json::to_value(
            tenant
                .model_transact_with_priority(collection, mutations, idempotency_key, priority)
                .await?,
        )?,
        #[cfg(feature = "graph")]
        Command::GraphVoiceEvidence {
            collection,
            fence,
            reference,
        } => serde_json::to_value(
            tenant
                .graph_voice_evidence(collection, fence, reference)
                .await?,
        )?,
        #[cfg(feature = "graph")]
        Command::GraphIngestTurn {
            collection,
            fence,
            facts,
            idempotency_key,
        } => serde_json::to_value(
            tenant
                .ingest_voice_facts(collection, fence, facts, idempotency_key)
                .await?,
        )?,
        #[cfg(feature = "graph")]
        Command::GraphReferences {
            collection,
            references,
            valid_at,
            recorded_at,
        } => serde_json::to_value(
            tenant
                .graph_references_detailed(collection, references, valid_at, recorded_at)
                .await?,
        )?,
        #[cfg(not(feature = "graph"))]
        Command::Search { .. }
        | Command::GraphRag { .. }
        | Command::GraphQuery { .. }
        | Command::GraphMemoryContext { .. }
        | Command::IntelligentContext { .. }
        | Command::GraphTransact { .. }
        | Command::GraphVoiceEvidence { .. }
        | Command::GraphIngestTurn { .. }
        | Command::GraphReferences { .. } => {
            return Err(Error::Invalid("graph feature is disabled"));
        }
        Command::TenantPartitions { after } => {
            let partitions = tenant
                .tenant_partitions(after)
                .await?
                .into_iter()
                .map(|(id, shard)| json!({"partition_id": id, "shard_id": shard}))
                .collect::<Vec<_>>();
            json!(partitions)
        }
        Command::TenantReplay { partitions, filter } => {
            serde_json::to_value(tenant.tenant_events(partitions, filter, false).await?)?
        }
        Command::TenantDocuments {
            partitions,
            collection,
            id,
        } => serde_json::to_value(tenant.tenant_documents(partitions, collection, id).await?)?,
        Command::Memory { request } => serde_json::to_value(tenant.memory(request).await?)?,
        Command::PersistentMemory {
            collection,
            scope,
            request,
        } => serde_json::to_value(
            tenant
                .persistent_memory(collection, scope, *request)
                .await?,
        )?,
        Command::VoiceManage { request } => {
            serde_json::to_value(tenant.voice_action(request).await?)?
        }
        Command::VoiceFinalize {
            fence,
            turn,
            lease,
            alignment,
        } => {
            tenant
                .finalize_voice_turn(fence, turn, lease, alignment)
                .await?;
            json!({"committed": true})
        }
        Command::VoiceOwnedAdvance {
            fence,
            request_id,
            lease,
        } => serde_json::to_value(
            tenant
                .advance_owned_voice_turn(fence, request_id, lease)
                .await?,
        )?,
        Command::VoiceFramePublish { lease, frame } => {
            tenant.publish_voice_frame(lease, frame).await?;
            json!({"accepted": true})
        }
        #[cfg(feature = "remote-durable-workflows")]
        Command::DurableWorkflow {
            collection,
            request,
        } => {
            use relay_core::durable_jobs::JobRequest;
            let request: JobRequest = serde_json::from_value(request)?;
            match request {
                #[cfg(feature = "agent-task-checkpoints")]
                JobRequest::TaskCheckpoint { .. } => {
                    serde_json::to_value(tenant.durable_job(collection, request).await?)?
                }
                #[cfg(feature = "agent-inbox")]
                JobRequest::AgentInbox { .. } => {
                    serde_json::to_value(tenant.durable_job(collection, request).await?)?
                }
                #[cfg(feature = "agent-tool-execution")]
                JobRequest::ToolExecution { .. } => {
                    serde_json::to_value(tenant.durable_job(collection, request).await?)?
                }
                #[cfg(feature = "workflow-runtime")]
                JobRequest::WorkflowEnqueueObserved { .. } => {
                    serde_json::to_value(tenant.durable_job(collection, request).await?)?
                }
                JobRequest::WorkflowEnqueue { .. }
                | JobRequest::WorkflowInspect { .. }
                | JobRequest::WorkflowAdvance { .. }
                | JobRequest::Claim { .. }
                | JobRequest::List { .. }
                | JobRequest::Renew { .. }
                | JobRequest::Complete { .. }
                | JobRequest::Fail { .. } => {
                    serde_json::to_value(tenant.durable_job(collection, request).await?)?
                }
                _ => return Err(Error::Invalid("unsupported remote workflow operation")),
            }
        }
        #[cfg(not(feature = "remote-durable-workflows"))]
        Command::DurableWorkflow { .. } => {
            return Err(Error::Invalid("remote workflows are disabled"));
        }
        #[cfg(feature = "workflow-event-triggers")]
        Command::WorkflowTrigger {
            collection,
            request,
        } => serde_json::to_value(
            tenant
                .workflow_trigger(&collection, serde_json::from_value(request)?)
                .await?,
        )?,
        #[cfg(not(feature = "workflow-event-triggers"))]
        Command::WorkflowTrigger { .. } => {
            return Err(Error::Invalid("workflow event triggers are disabled"));
        }
        Command::VoiceOpen {
            session_id,
            conversation_id,
            ttl_seconds,
        } => serde_json::to_value(
            tenant
                .open_voice_session(session_id, conversation_id, ttl_seconds)
                .await?,
        )?,
        Command::VoiceSession { session_id } => {
            serde_json::to_value(tenant.voice_session(session_id).await?)?
        }
        Command::VoiceAdvance { fence, request_id } => {
            serde_json::to_value(tenant.advance_voice_turn(fence, request_id).await?)?
        }
        Command::VoiceInterrupt { fence, request_id } => {
            serde_json::to_value(tenant.interrupt_voice_turn(fence, request_id).await?)?
        }
        Command::VoiceInterruptPlayback {
            fence,
            request_id,
            played_ms,
        } => serde_json::to_value(
            tenant
                .interrupt_voice_playback(fence, request_id, played_ms)
                .await?,
        )?,
        Command::VoiceCommit { fence, turn } => {
            tenant.commit_voice_turn(fence, turn).await?;
            json!({"committed": true})
        }
        Command::VoiceTurn { fence } => serde_json::to_value(tenant.voice_turn(fence).await?)?,
        Command::EventHead {} => serde_json::to_value(tenant.event_head().await?)?,
        Command::Replay {
            after,
            filter,
            limit,
        } => serde_json::to_value(tenant.read_events(after, filter, limit).await?)?,
        Command::EphemeralGet { key } => serde_json::to_value(tenant.ephemeral_get(&key)?)?,
        Command::EphemeralSet {
            key,
            value,
            ttl_ms,
            expected_version,
        } => serde_json::to_value(tenant.ephemeral_set(
            key,
            value,
            ttl_ms,
            expected_version.as_deref(),
        )?)?,
        Command::EphemeralIncrement { key, by, ttl_ms } => {
            serde_json::to_value(tenant.ephemeral_increment(key, by, ttl_ms)?)?
        }
        Command::EphemeralAppend {
            key,
            suffix,
            ttl_ms,
            expected_version,
            offset,
        } => serde_json::to_value(tenant.ephemeral_append(
            key,
            &suffix,
            ttl_ms,
            &expected_version,
            offset,
        )?)?,
        Command::Subscribe { .. }
        | Command::TenantSubscribe { .. }
        | Command::TenantUnsubscribe {}
        | Command::ReactiveSubscribe { .. }
        | Command::ReactiveAcknowledge { .. }
        | Command::ReactiveUnsubscribe {}
        | Command::VoiceFrames { .. }
        | Command::VoiceFramesClose {}
        | Command::VoiceWatch { .. }
        | Command::VoiceUnwatch {}
        | Command::Follow { .. }
        | Command::Acknowledge { .. }
        | Command::Unsubscribe {}
        | Command::EphemeralSubscribe {}
        | Command::EphemeralUnsubscribe {} => {
            return Err(Error::Invalid("subscription controls require WebSocket"));
        }
    })
}

fn operation_error(request_id: Option<String>, error: &Error) -> Message {
    Message::Error {
        version: VERSION,
        request_id,
        error: WireError {
            code: status(error).1.into(),
            reason: match error {
                Error::GraphOverload(reason) => Some(*reason),
                _ => None,
            },
            retry_after_ms: None,
        },
    }
}

fn status(error: &Error) -> (StatusCode, &'static str) {
    match error {
        Error::Invalid(_) => (StatusCode::BAD_REQUEST, "INVALID_INPUT"),
        Error::Unauthorized => (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"),
        Error::Forbidden => (StatusCode::FORBIDDEN, "FORBIDDEN"),
        Error::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND"),
        Error::Conflict => (StatusCode::CONFLICT, "CONFLICT"),
        Error::VoiceLease => (StatusCode::CONFLICT, "VOICE_LEASE"),
        Error::VoiceFrameOrder => (StatusCode::CONFLICT, "VOICE_FRAME_ORDER"),
        Error::VoiceFrameGap => (StatusCode::GONE, "VOICE_FRAME_GAP"),
        Error::StaleFence => (StatusCode::CONFLICT, "STALE_FENCE"),
        Error::VersionConflict => (StatusCode::CONFLICT, "VERSION_CONFLICT"),
        Error::IdempotencyConflict => (StatusCode::CONFLICT, "IDEMPOTENCY_CONFLICT"),
        Error::EphemeralGap => (StatusCode::GONE, "EPHEMERAL_GAP"),
        Error::ResyncRequired => (StatusCode::GONE, "RESYNC_REQUIRED"),
        Error::PreparedQueryStale => (StatusCode::GONE, "PREPARED_QUERY_STALE"),
        Error::StorageFull => (StatusCode::INSUFFICIENT_STORAGE, "STORAGE_FULL"),
        Error::DeadlineExceeded => (StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED"),
        Error::WriteOutcomeUnknown => (StatusCode::GATEWAY_TIMEOUT, "WRITE_OUTCOME_UNKNOWN"),
        Error::Overloaded | Error::GraphOverload(_) => {
            (StatusCode::SERVICE_UNAVAILABLE, "OVERLOADED")
        }
        Error::ShardUnavailable | Error::DrainTimeout => {
            (StatusCode::SERVICE_UNAVAILABLE, "MAINTENANCE")
        }
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
    }
}

struct Subscription {
    id: String,
    cursor: StreamCursor,
    filter: EventFilter,
    durable: Option<(String, String)>,
}

struct TenantSubscription {
    id: String,
    offsets: Vec<PartitionOffset>,
    filter: EventFilter,
}

impl TenantSubscription {
    fn update(&mut self, partitions: &[PartitionEvents]) -> bool {
        let mut updated = false;
        for (offset, entry) in self.offsets.iter_mut().zip(partitions) {
            if offset.after.as_ref() != Some(&entry.page.cursor) {
                offset.after = Some(entry.page.cursor.clone());
                updated = true;
            }
        }
        updated
    }
}

struct VoiceWatch {
    id: String,
    fence: SessionFence,
    cancellation: VoiceCancellation,
}

#[derive(Default)]
struct VoiceSubscriptions {
    watch: Option<VoiceWatch>,
    frames: Option<(String, VoiceFrameReceiver)>,
}

enum WireSocket {
    WebSocket(Box<WebSocket>),
    #[cfg(feature = "webrtc")]
    Rtc(rtc::RtcSocket),
}

impl WireSocket {
    async fn recv(&mut self) -> Option<Result<Frame, ()>> {
        match self {
            Self::WebSocket(socket) => socket.recv().await.map(|frame| frame.map_err(|_| ())),
            #[cfg(feature = "webrtc")]
            Self::Rtc(socket) => socket.recv().await,
        }
    }

    async fn send(&mut self, frame: Frame) -> Result<(), ()> {
        match self {
            Self::WebSocket(socket) => socket.send(frame).await.map_err(|_| ()),
            #[cfg(feature = "webrtc")]
            Self::Rtc(socket) => socket.send(frame).await,
        }
    }

    fn limit(&self) -> usize {
        match self {
            Self::WebSocket(_) => MAX_MESSAGE_BYTES,
            #[cfg(feature = "webrtc")]
            Self::Rtc(_) => rtc::MAX_FRAME,
        }
    }

    fn ephemeral_only(&self) -> bool {
        match self {
            Self::WebSocket(_) => false,
            #[cfg(feature = "webrtc")]
            Self::Rtc(socket) => socket.ephemeral,
        }
    }
}

fn allowed_on_ephemeral_lane(command: &Command) -> bool {
    matches!(
        command,
        Command::EphemeralGet { .. }
            | Command::EphemeralSet { .. }
            | Command::EphemeralSubscribe {}
            | Command::EphemeralUnsubscribe {}
    )
}

async fn run_socket(app: &App, tenant: &Tenant<'_>, mut socket: WireSocket) {
    let frame_limit = socket.limit();
    let read_page_size = if frame_limit < MAX_MESSAGE_BYTES {
        2
    } else {
        64
    };
    let ephemeral_only = socket.ephemeral_only();
    let mut requests = FuturesUnordered::new();
    let mut voice = VoiceSubscriptions::default();
    let mut subscription: Option<Subscription> = None;
    let mut reactive = reactive_socket::Slot::default();
    let mut tenant_subscription: Option<TenantSubscription> = None;
    let mut fanout = tokio::time::interval(Duration::from_millis(250));
    fanout.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut ephemeral: Option<(String, EphemeralSubscription)> = None;
    let mut stop = app.shutdown.subscribe();
    let mut revoked = app.db.revocations();
    let expiry = async {
        match tenant.credential_expires_at() {
            Some(expiry) => {
                tokio::time::sleep(Duration::from_secs(expiry.saturating_sub(tokens::now()))).await
            }
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(expiry);
    let mut heartbeat =
        tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last_seen = Instant::now();
    while !*stop.borrow() && tenant.check_live().is_ok() {
        let message = tokio::select! {
            _ = stop.changed() => break,
            _ = &mut expiry => break,
            _ = revoked.changed() => continue,
            _ = heartbeat.tick() => {
                if last_seen.elapsed() >= IDLE || !send(&mut socket, Frame::Ping(Bytes::new())).await {
                    break;
                }
                continue;
            }
            response = requests.next(), if !requests.is_empty() => {
                let response: (StatusCode, Message) = response.expect("at least one request is active");
                response.1
            }
            frame = socket.recv() => {
                let Some(Ok(frame)) = frame else { break; };
                last_seen = Instant::now();
                match frame {
                    Frame::Text(body) => match decode(body.as_bytes()) {
                        Ok(request) if ephemeral_only && !allowed_on_ephemeral_lane(&request.command) =>
                            Message::error(Some(request.request_id), "RELIABLE_CHANNEL_REQUIRED"),
                        Ok(request) if frame_limit < MAX_MESSAGE_BYTES && matches!(request.command,
                            Command::TenantSubscribe { .. } | Command::VoiceFrames { .. }
                            | Command::ReactiveSubscribe { .. } | Command::ReactiveAcknowledge { .. }
                            | Command::ReactiveUnsubscribe {}) =>
                            Message::error(Some(request.request_id), "WEBSOCKET_REQUIRED"),
                        Ok(request) if reactive_socket::is_control(&request.command) =>
                            reactive.control(app, tenant, request).await,
                        Ok(request) if is_subscription_control(&request.command) =>
                            socket_command(app, tenant, request, &mut subscription, &mut ephemeral, &mut tenant_subscription, &mut voice).await,
                        Ok(request) if is_ephemeral_command(&request.command) =>
                            execute(app, tenant, request).await.1,
                        Ok(request) if requests.len() < MAX_INFLIGHT_PER_SOCKET => {
                            requests.push(execute(app, tenant, request));
                            continue;
                        }
                        Ok(request) => Message::error(Some(request.request_id), "OVERLOADED"),
                        Err((request_id, code)) => Message::error(request_id, code),
                    },
                    Frame::Close(_) => break,
                    Frame::Binary(_) => Message::error(None, "INVALID_REQUEST"),
                    Frame::Ping(_) | Frame::Pong(_) => continue,
                }
            }
            _ = async {
                voice.watch.as_mut().expect("active voice watch").cancellation.cancelled().await
            }, if voice.watch.is_some() => {
                let watch = voice.watch.take().expect("active voice watch");
                Message::VoiceCancelled { version: VERSION, subscription_id: watch.id, fence: watch.fence }
            }
            next = async {
                voice.frames.as_mut().expect("active media subscription").1.recv().await
            }, if voice.frames.is_some() => {
                let id = voice.frames.as_ref().expect("active media subscription").0.clone();
                match next {
                    Ok(frame) => Message::VoiceFrame { version: VERSION, subscription_id: id, frame: (*frame).clone() },
                    Err(error) => {
                        voice.frames = None;
                        Message::SubscriptionError { version: VERSION, subscription_id: id,
                            error: WireError { code: status(&error).1.into(), reason: None, retry_after_ms: None } }
                    }
                }
            }
            update = async {
                ephemeral.as_mut().expect("active ephemeral subscription").1.recv().await
            }, if ephemeral.is_some() => {
                let subscription_id = ephemeral.as_ref().expect("active ephemeral subscription").0.clone();
                match update {
                    Ok((key, value)) => Message::EphemeralUpdate { version: VERSION, subscription_id, key, value },
                    Err(error) => {
                        if !matches!(error, Error::EphemeralGap) {
                            ephemeral = None;
                        }
                        Message::SubscriptionError {
                            version: VERSION, subscription_id, error: WireError { code: status(&error).1.into(), reason: None, retry_after_ms: None }
                        }
                    }
                }
            }
            _ = fanout.tick(), if tenant_subscription.is_some() => {
                let sub = tenant_subscription.as_mut().expect("active tenant subscription");
                let result = timeout(REQUEST_DEADLINE, tenant.tenant_events(
                    sub.offsets.clone(), sub.filter.clone(), false,
                )).await;
                match result {
                    Ok(Ok(partitions)) if sub.update(&partitions) => Message::TenantEvents {
                        version: VERSION, subscription_id: sub.id.clone(), partitions,
                    },
                    Ok(Ok(_)) => continue,
                    failure => {
                        let subscription_id = sub.id.clone();
                        tenant_subscription = None;
                        let code = match failure {
                            Ok(Err(error)) => status(&error).1,
                            _ => "DEADLINE_EXCEEDED",
                        };
                        Message::SubscriptionError { version: VERSION, subscription_id, error: WireError { code: code.into(), reason: None, retry_after_ms: None } }
                    }
                }
            }
            page = async {
                let sub = subscription.as_ref().expect("active subscription");
                wait_subscription_page(app, tenant, sub, read_page_size).await
            }, if subscription.is_some() => {
                let sub = subscription.as_mut().expect("active subscription");
                match page {
                    Ok(page) if page.cursor != sub.cursor => {
                        sub.cursor = page.cursor.clone();
                        Message::Events { version: VERSION, subscription_id: sub.id.clone(), page }
                    }
                    Ok(_) => continue,
                    Err(error) => {
                        let subscription_id = sub.id.clone();
                        subscription = None;
                        Message::SubscriptionError {
                            version: VERSION, subscription_id,
                            error: WireError { code: status(&error).1.into(), reason: None, retry_after_ms: None },
                        }
                    }
                }
            }
            message = reactive.next(app, tenant), if reactive.active() => {
                match message {
                    Some(message) => message,
                    None => continue,
                }
            }
        };
        if tenant.check_live().is_err() {
            break;
        }
        let Ok(mut payload) = serde_json::to_string(&message) else {
            break;
        };
        if frame_limit < MAX_MESSAGE_BYTES && payload.len() > frame_limit {
            let Message::Response { request_id, .. } = &message else {
                break;
            };
            let Ok(error) =
                serde_json::to_string(&Message::error(request_id.clone(), "RTC_FRAME_TOO_LARGE"))
            else {
                break;
            };
            payload = error;
        }
        if !send(&mut socket, Frame::Text(payload.into())).await {
            break;
        }
        app.metrics.sent(&message);
    }
    let _ = timeout(WRITE_DEADLINE, socket.send(Frame::Close(None))).await;
}

async fn wait_subscription_page(
    _app: &App,
    tenant: &Tenant<'_>,
    sub: &Subscription,
    page_size: u32,
) -> relay_core::Result<relay_core::EventPage> {
    #[cfg(feature = "reactive-shared-evaluation")]
    if sub.filter.collection.is_some()
        && (sub.filter.record_id.is_some()
            || sub.filter.conversation_id.is_some()
            || sub.filter.topic.is_some())
    {
        return _app
            .reactive_sharing
            .wait_filtered_page(
                &_app.metrics.reactive_sharing,
                tenant,
                sub.filter.clone(),
                sub.cursor.clone(),
                page_size,
            )
            .await;
    }
    tenant
        .wait_events(sub.cursor.clone(), sub.filter.clone(), page_size)
        .await
}

fn is_ephemeral_command(command: &Command) -> bool {
    matches!(
        command,
        Command::EphemeralGet { .. }
            | Command::EphemeralSet { .. }
            | Command::EphemeralIncrement { .. }
            | Command::EphemeralAppend { .. }
    )
}

fn is_subscription_control(command: &Command) -> bool {
    matches!(
        command,
        Command::Subscribe { .. }
            | Command::TenantSubscribe { .. }
            | Command::TenantUnsubscribe {}
            | Command::VoiceFrames { .. }
            | Command::VoiceFramesClose {}
            | Command::VoiceWatch { .. }
            | Command::VoiceUnwatch {}
            | Command::Follow { .. }
            | Command::Acknowledge { .. }
            | Command::Unsubscribe {}
            | Command::EphemeralSubscribe {}
            | Command::EphemeralUnsubscribe {}
    )
}

async fn socket_command(
    app: &App,
    tenant: &Tenant<'_>,
    request: Request,
    subscription: &mut Option<Subscription>,
    ephemeral: &mut Option<(String, EphemeralSubscription)>,
    tenant_subscription: &mut Option<TenantSubscription>,
    voice: &mut VoiceSubscriptions,
) -> Message {
    let id = request.request_id;
    if let Err(delay_ms) = app.admit_with_retry(tenant.id()) {
        return Message::rate_limited(id, delay_ms);
    }
    let result = with_request_deadline(REQUEST_DEADLINE, async {
        match request.command {
            Command::Subscribe { after, filter } => {
                let cursor = match after {
                    Some(cursor) => cursor,
                    None => tenant.event_head().await?,
                };
                tenant
                    .read_events(Some(cursor.clone()), filter.clone(), 1)
                    .await?;
                *subscription = Some(Subscription {
                    id: id.clone(),
                    cursor: cursor.clone(),
                    filter,
                    durable: None,
                });
                Ok(json!({"subscription_id": id, "cursor": cursor}))
            }
            Command::VoiceFrames { fence } => {
                let frames = tenant.subscribe_voice_frames(fence).await?;
                voice.frames = Some((id.clone(), frames));
                Ok(json!({"subscription_id": id}))
            }
            Command::VoiceFramesClose {} => Ok(json!({"removed": voice.frames.take().is_some()})),
            Command::VoiceWatch { fence } => {
                let cancellation = tenant.voice_cancellation(fence.clone()).await?;
                voice.watch = Some(VoiceWatch { id: id.clone(), fence, cancellation });
                Ok(json!({"subscription_id": id}))
            }
            Command::VoiceUnwatch {} => Ok(json!({"removed": voice.watch.take().is_some()})),
            Command::TenantSubscribe { partitions, filter } => {
                let pages = tenant.tenant_events(partitions.clone(), filter.clone(), true).await?;
                let offsets = partitions.into_iter().zip(pages).map(|(offset, entry)|
                    PartitionOffset {
                        partition_id: offset.partition_id,
                        after: offset.after.or(Some(entry.page.cursor)),
                    }
                ).collect::<Vec<_>>();
                *tenant_subscription = Some(TenantSubscription {
                    id: id.clone(), offsets: offsets.clone(), filter,
                });
                Ok(json!({"subscription_id": id, "offsets": offsets}))
            }
            Command::TenantUnsubscribe {} => Ok(json!({"removed": tenant_subscription.take().is_some()})),
            Command::Follow { consumer, after, resume_token, filter } => {
                let hash = filter.fingerprint()?;
                let saved = tenant.subscription_checkpoint(consumer.clone(), hash.clone()).await?;
                let mut nonce = None;
                let cursor = match (after, resume_token) {
                    (Some(_), Some(_)) => return Err(Error::Invalid("use a cursor or a resume token")),
                    (None, Some(token)) => {
                        let resume = app.signer.verify_resume(&token, tenant, &consumer, &hash)?;
                        nonce = Some(resume.nonce);
                        resume.cursor
                    }
                    (Some(cursor), None) => cursor,
                    (None, None) => match saved {
                        Some(cursor) => cursor,
                        None => tenant.event_head().await?,
                    },
                };
                tenant.read_events(Some(cursor.clone()), filter.clone(), 1).await?;
                if let Some(nonce) = nonce {
                    tenant.consume_resume(consumer.clone(), hash.clone(), nonce).await?;
                }
                *subscription = Some(Subscription {
                    id: id.clone(), cursor: cursor.clone(), filter, durable: Some((consumer, hash)),
                });
                Ok(json!({"subscription_id": id, "cursor": cursor}))
            }
            Command::Acknowledge { subscription_id, cursor } => {
                let sub = subscription.as_ref().filter(|sub| sub.id == subscription_id)
                    .ok_or(Error::NotFound)?;
                let (consumer, hash) = sub.durable.as_ref().ok_or(Error::Invalid("subscription has no consumer"))?;
                if cursor.shard_id != sub.cursor.shard_id || cursor.generation != sub.cursor.generation
                    || cursor.stream_id != sub.cursor.stream_id || cursor.sequence > sub.cursor.sequence
                {
                    return Err(Error::Invalid("acknowledgement is past the delivered cursor"));
                }
                let (cursor, nonce) = tenant.acknowledge(
                    consumer.clone(), hash.clone(), cursor, sub.filter.clone(),
                ).await?;
                let (resume_token, expires_at) = app.signer.resume(tenant, tokens::Resume {
                    consumer: consumer.clone(), filter: hash.clone(), cursor: cursor.clone(), nonce,
                })?;
                Ok(json!({"cursor": cursor, "resume_token": resume_token, "expires_at": expires_at}))
            }
            Command::Unsubscribe {} => {
                let removed = subscription.take().is_some();
                Ok(json!({"removed": removed}))
            }
            Command::EphemeralSubscribe {} => {
                *ephemeral = Some((id.clone(), tenant.subscribe_ephemeral()?));
                Ok(json!({"subscription_id": id}))
            }
            Command::EphemeralUnsubscribe {} => {
                let removed = ephemeral.take().is_some();
                Ok(json!({"removed": removed}))
            }
            _ => unreachable!("checked socket command"),
        }
    })
    .await;
    match result {
        Ok(result) => Message::Response {
            version: VERSION,
            request_id: Some(id),
            result,
        },
        Err(error) => operation_error(Some(id), &error),
    }
}

async fn send(socket: &mut WireSocket, frame: Frame) -> bool {
    matches!(
        timeout(WRITE_DEADLINE, socket.send(frame)).await,
        Ok(Ok(()))
    )
}

struct LimitedListener {
    listener: TcpListener,
    permits: Arc<Semaphore>,
}

impl axum::serve::Listener for LimitedListener {
    type Io = AdmittedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("connection limit is open");
        let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
        (
            AdmittedStream {
                stream,
                _permit: permit,
            },
            addr,
        )
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

struct AdmittedStream {
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
}

impl AsyncRead for AdmittedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for AdmittedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
