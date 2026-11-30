//! Local authenticated HTTP and WebSocket server for RelayDB.
#![forbid(unsafe_code)]

mod browser;
#[cfg(feature = "webrtc")]
mod rtc;
mod tokens;
#[cfg(feature = "webrtc")]
pub use rtc::{IceServer, RtcOptions};

use std::{
    collections::HashMap,
    future::Future,
    io,
    net::SocketAddr,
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
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use relay_core::{
    Database, EphemeralSubscription, Error, EventFilter, LatencyHistogram, PartitionEvents,
    PartitionOffset, SessionFence, StreamCursor, Tenant, VoiceCancellation, VoiceFrameReceiver,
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
const TENANT_REQUESTS_PER_WINDOW: u32 = 100;
const MAX_INFLIGHT_PER_SOCKET: usize = 8;
const MAX_TRACKED_TENANTS: usize = 4096;

#[derive(Clone)]
struct App {
    db: Arc<Database>,
    shutdown: watch::Sender<bool>,
    rate: Arc<Mutex<HashMap<String, (Instant, u32)>>>,
    signer: tokens::Signer,
    metrics: ServerMetrics,
    browser: browser::Browser,
    #[cfg(feature = "webrtc")]
    rtc: Option<Arc<rtc::Rtc>>,
}

impl App {
    fn admit(&self, tenant: &str) -> bool {
        let mut entries = self.rate.lock().expect("rate limiter mutex poisoned");
        let now = Instant::now();
        if entries.len() >= MAX_TRACKED_TENANTS && !entries.contains_key(tenant) {
            entries.retain(|_, (start, _)| now.duration_since(*start) < RATE_WINDOW);
            if entries.len() >= MAX_TRACKED_TENANTS {
                return false;
            }
        }
        let (start, used) = entries.entry(tenant.into()).or_insert((now, 0));
        if now.duration_since(*start) >= RATE_WINDOW {
            (*start, *used) = (now, 0);
        }
        if *used >= TENANT_REQUESTS_PER_WINDOW {
            return false;
        }
        *used += 1;
        true
    }
}

/// Observed age of event metadata when each WebSocket frame is sent.
#[derive(Clone, Default)]
pub struct ServerMetrics(Arc<Mutex<LatencyHistogram>>);

impl ServerMetrics {
    pub fn delivery_age(&self) -> LatencyHistogram {
        self.0
            .lock()
            .expect("delivery metrics mutex poisoned")
            .clone()
    }

    fn sent(&self, message: &Message) {
        let pages: Vec<&relay_core::EventPage> = match message {
            Message::Events { page, .. } => vec![page],
            Message::TenantEvents { partitions, .. } => {
                partitions.iter().map(|entry| &entry.page).collect()
            }
            _ => return,
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let mut delivery = self.0.lock().expect("delivery metrics mutex poisoned");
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
    if !listener.local_addr()?.ip().is_loopback() || !(1..=4096).contains(&max_connections) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "RelayDB expects a loopback listener and a connection limit in 1..=4096",
        ));
    }
    let (stop, _) = watch::channel(false);
    let signer = tokens::Signer::new(db.token_signing_key().await.map_err(io::Error::other)?);
    let browser = browser::Browser::new(options.browser_origin)?;
    #[cfg(feature = "webrtc")]
    let rtc = options.rtc.map(rtc::Rtc::new).transpose()?.map(Arc::new);
    let idle_database = db.clone();
    let mut idle_stop = stop.subscribe();
    let app = App {
        db,
        shutdown: stop.clone(),
        rate: Arc::default(),
        signer,
        metrics,
        browser: browser.clone(),
        #[cfg(feature = "webrtc")]
        rtc: rtc.clone(),
    };
    let router = Router::new()
        .route("/v1/command", post(http_command))
        .route("/v1/access", post(issue_access))
        .route("/v1/ws", get(websocket))
        .route("/v1/ws-ticket", post(browser::issue_ticket));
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

async fn http_command(State(app): State<App>, request: HttpRequest) -> (StatusCode, Json<Message>) {
    let tenant = match authenticate(&app, request.headers()).await {
        Ok(tenant) => tenant,
        Err((status, code)) => return (status, Json(Message::error(None, code))),
    };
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
    let (status, message) = execute(&app, &tenant, request).await;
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

async fn execute(app: &App, tenant: &Tenant<'_>, request: Request) -> (StatusCode, Message) {
    if !app.admit(tenant.id()) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Message::error(Some(request.request_id), "RATE_LIMITED"),
        );
    }
    let request_id = Some(request.request_id);
    match timeout(REQUEST_DEADLINE, dispatch(tenant, request.command)).await {
        Ok(Ok(result)) => (
            StatusCode::OK,
            Message::Response {
                version: VERSION,
                request_id,
                result,
            },
        ),
        Ok(Err(error)) => {
            let (status, code) = status(&error);
            (status, Message::error(request_id, code))
        }
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            Message::error(request_id, "DEADLINE_EXCEEDED"),
        ),
    }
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
        Command::Transact {
            mutations,
            idempotency_key,
            priority,
        } => serde_json::to_value(
            tenant
                .transact_with_priority(mutations, idempotency_key, priority)
                .await?,
        )?,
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
        Error::StorageFull => (StatusCode::INSUFFICIENT_STORAGE, "STORAGE_FULL"),
        Error::Overloaded => (StatusCode::SERVICE_UNAVAILABLE, "OVERLOADED"),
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
                            Command::TenantSubscribe { .. } | Command::VoiceFrames { .. }) =>
                            Message::error(Some(request.request_id), "WEBSOCKET_REQUIRED"),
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
                            error: WireError { code: status(&error).1.into() } }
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
                            version: VERSION, subscription_id, error: WireError { code: status(&error).1.into() }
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
                        Message::SubscriptionError { version: VERSION, subscription_id, error: WireError { code: code.into() } }
                    }
                }
            }
            page = async {
                let sub = subscription.as_ref().expect("active subscription");
                tenant.wait_events(sub.cursor.clone(), sub.filter.clone(), read_page_size).await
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
                            error: WireError { code: status(&error).1.into() },
                        }
                    }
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
    if !app.admit(tenant.id()) {
        return Message::error(Some(id), "RATE_LIMITED");
    }
    let result = timeout(REQUEST_DEADLINE, async {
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
        Ok(Ok(result)) => Message::Response {
            version: VERSION,
            request_id: Some(id),
            result,
        },
        Ok(Err(error)) => Message::error(Some(id), status(&error).1),
        Err(_) => Message::error(Some(id), "DEADLINE_EXCEEDED"),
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
