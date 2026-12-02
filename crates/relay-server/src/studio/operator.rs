//! Optional SQLite operator service on a separate loopback listener.
use std::{
    fs,
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use relay_core::{Database, Role};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{LimitedListener, ServerMetrics, ServerOptions, serve_with_options, status};

const MAX_CONNECTIONS: usize = 8;
const MAX_REQUEST_BODY: usize = 8192;
const MAX_DIRECTORY_SCAN: usize = 1024;
const MAX_LISTED_ARCHIVES: usize = 100;
const BACKUP_PREFIX: &str = "studio-";
const KEY_PREFIX: &str = "relaydb-operator-";
const DEADLINE: Failure = (StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED");
type Failure = (StatusCode, &'static str);
type ApiResult<T> = Result<T, Failure>;

/// Operator access is configured by the local database owner and isolated from
/// the tenant listener. Its credential is never accepted by the agent APIs.
pub struct StudioOperatorOptions {
    listener: TcpListener,
    key: [u8; 32],
    backups: Option<BackupRoot>,
}

impl StudioOperatorOptions {
    pub fn new(listener: TcpListener, key: &str, backups: Option<PathBuf>) -> io::Result<Self> {
        if !listener.local_addr()?.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Studio operator requires a loopback listener",
            ));
        }
        if !key.strip_prefix(KEY_PREFIX).is_some_and(|raw| {
            raw.len() == 64
                && raw
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Studio operator key must begin with relaydb-operator- followed by 64 lower-case hex digits",
            ));
        }
        Ok(Self {
            listener,
            key: Sha256::digest(key.as_bytes()).into(),
            backups: backups.map(BackupRoot::new).transpose()?,
        })
    }
}

struct BackupRoot {
    path: PathBuf,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl BackupRoot {
    fn new(path: PathBuf) -> io::Result<Self> {
        if !fs::symlink_metadata(&path)?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Studio backup root must be an existing directory",
            ));
        }
        let path = path.canonicalize()?;
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            let metadata = path.metadata()?;
            if metadata.mode() & 0o077 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Studio backup root must be private to its owner",
                ));
            }
            (metadata.dev(), metadata.ino())
        };
        Ok(Self {
            path,
            #[cfg(unix)]
            identity,
        })
    }

    fn checked_path(&self) -> io::Result<&Path> {
        let metadata = fs::symlink_metadata(&self.path)?;
        if !metadata.is_dir() || self.path.canonicalize()? != self.path {
            return Err(io::Error::other("Studio backup directory changed"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if self.identity != (metadata.dev(), metadata.ino()) || metadata.mode() & 0o077 != 0 {
                return Err(io::Error::other("Studio backup directory changed"));
            }
        }
        Ok(&self.path)
    }
}

#[derive(Clone, Serialize)]
struct BackupRun {
    id: String,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'static str>,
}

#[derive(Default)]
struct BackupInventory {
    archives: Vec<BackupRun>,
    truncated: bool,
    scan_truncated: bool,
}

#[derive(Default)]
struct BackupActivity {
    latest: Option<BackupRun>,
    task: Option<JoinHandle<()>>,
}

struct Operator {
    db: Arc<Database>,
    metrics: ServerMetrics,
    key: [u8; 32],
    authority: String,
    origin: String,
    started: std::time::Instant,
    backups: Option<BackupRoot>,
    activity: Mutex<BackupActivity>,
}

/// Run both services on distinct loopback listeners with shared owner-authorized
/// access to the same database. Drain an accepted backup before stopping.
pub async fn serve_with_studio_operator(
    listener: TcpListener,
    db: Arc<Database>,
    max_connections: usize,
    metrics: ServerMetrics,
    options: ServerOptions,
    studio: Option<StudioOperatorOptions>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let Some(studio) = studio else {
        return serve_with_options(listener, db, max_connections, metrics, options, shutdown).await;
    };
    let (stop, mut stop_agent) = watch::channel(false);
    let mut stop_operator = stop.subscribe();
    let main = serve_with_options(
        listener,
        db.clone(),
        max_connections,
        metrics.clone(),
        options,
        async move {
            let _ = stop_agent.wait_for(|stopping| *stopping).await;
        },
    );
    let operator = serve(studio, db, metrics, async move {
        let _ = stop_operator.wait_for(|stopping| *stopping).await;
    });
    tokio::pin!(main, operator);
    tokio::select! {
        () = shutdown => {
            stop.send_replace(true);
            let (main, operator) = tokio::join!(main, operator);
            main.and(operator)
        }
        result = &mut main => {
            stop.send_replace(true);
            result.and(operator.await)
        }
        result = &mut operator => {
            stop.send_replace(true);
            result.and(main.await)
        }
    }
}

async fn serve(
    options: StudioOperatorOptions,
    db: Arc<Database>,
    metrics: ServerMetrics,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let authority = options.listener.local_addr()?.to_string();
    let operator = Arc::new(Operator {
        db,
        metrics,
        key: options.key,
        origin: format!("http://{authority}"),
        authority,
        started: std::time::Instant::now(),
        backups: options.backups,
        activity: Mutex::default(),
    });
    let api = Router::new()
        .route("/v1/operator/metrics", get(read_metrics))
        .route("/v1/operator/credentials/list", post(credentials))
        .route("/v1/operator/credentials/issue", post(issue))
        .route("/v1/operator/credentials/revoke", post(revoke))
        .route("/v1/operator/backups", get(list_backups).post(start_backup))
        .route_layer(middleware::from_fn_with_state(operator.clone(), authorize));
    let router = Router::new()
        .route(
            "/",
            get(|| async { axum::response::Redirect::temporary("/studio/operator/") }),
        )
        .route(
            "/studio/operator",
            get(|| async { axum::response::Redirect::temporary("/studio/operator/") }),
        )
        .route(
            "/studio/operator/",
            get(|| async {
                super::asset(
                    "text/html; charset=utf-8",
                    include_str!("../../studio/operator.html"),
                )
            }),
        )
        .route(
            "/studio/operator/operator.js",
            get(|| async {
                super::asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../studio/operator.js"),
                )
            }),
        )
        .route(
            "/studio/operator/studio.css",
            get(|| async {
                super::asset(
                    "text/css; charset=utf-8",
                    include_str!("../../studio/studio.css"),
                )
            }),
        )
        .merge(api)
        .layer(middleware::from_fn_with_state(
            operator.clone(),
            validate_origin,
        ))
        .with_state(operator.clone());
    let result = axum::serve(
        LimitedListener {
            listener: options.listener,
            permits: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        },
        router,
    )
    .with_graceful_shutdown(shutdown)
    .await;
    let task = operator
        .activity
        .lock()
        .expect("backup activity mutex")
        .task
        .take();
    if let Some(task) = task {
        let _ = task.await;
    }
    result
}

async fn validate_origin(
    State(operator): State<Arc<Operator>>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    let mut hosts = headers.get_all(header::HOST).iter();
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let host = hosts.next();
    let origin = origins.next();
    if host.is_none_or(|host| host != operator.authority.as_str())
        || hosts.next().is_some()
        || origin.is_some_and(|origin| origin != operator.origin.as_str())
        || origins.next().is_some()
        || [
            "forwarded",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-proto",
        ]
        .iter()
        .any(|name| headers.contains_key(*name))
    {
        return failure((StatusCode::FORBIDDEN, "ORIGIN_NOT_ALLOWED"));
    }
    next.run(request).await
}

fn authorized(headers: &HeaderMap, expected: &[u8; 32]) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer")
        || token.len() != KEY_PREFIX.len() + 64
        || values.next().is_some()
    {
        return false;
    }
    let digest = Sha256::digest(token.as_bytes());
    bool::from(digest.as_slice().ct_eq(expected))
}

async fn authorize(
    State(operator): State<Arc<Operator>>,
    request: Request,
    next: Next,
) -> Response {
    if !authorized(request.headers(), &operator.key) {
        return failure((StatusCode::UNAUTHORIZED, "UNAUTHORIZED"));
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn response(code: StatusCode, value: Value) -> Response {
    (code, [(header::CACHE_CONTROL, "no-store")], Json(value)).into_response()
}

fn failure((code, error): Failure) -> Response {
    response(code, json!({"error": {"code": error}}))
}

async fn read_body<T: serde::de::DeserializeOwned>(request: Request) -> ApiResult<T> {
    if request
        .headers()
        .get(header::CONTENT_TYPE)
        .is_none_or(|v| v != "application/json")
    {
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "EXPECTED_JSON"));
    }
    let bytes = timeout(
        crate::REQUEST_DEADLINE,
        to_bytes(request.into_body(), MAX_REQUEST_BODY),
    )
    .await
    .map_err(|_| DEADLINE)?
    .map_err(|_| (StatusCode::PAYLOAD_TOO_LARGE, "INVALID_BODY"))?;
    serde_json::from_slice(&bytes).map_err(|_| (StatusCode::BAD_REQUEST, "INVALID_INPUT"))
}

async fn operation<T>(future: impl Future<Output = relay_core::Result<T>>) -> ApiResult<T> {
    timeout(crate::REQUEST_DEADLINE, future)
        .await
        .map_err(|_| DEADLINE)?
        .map_err(|error| status(&error))
}

async fn read_metrics(State(operator): State<Arc<Operator>>) -> Response {
    let event = operator.metrics.delivery_age();
    #[cfg(feature = "reactive-shared-evaluation")]
    let reactive_sharing = json!(operator.metrics.reactive_sharing());
    #[cfg(not(feature = "reactive-shared-evaluation"))]
    let reactive_sharing = Value::Null;
    #[cfg(not(feature = "native-shared-wal"))]
    let (native_durability, native_reservations) = (Value::Null, Value::Null);
    #[cfg(feature = "native-shared-wal")]
    let (native_durability, native_reservations) = (
        json!(operator.db.native_durability_stats().into_iter().map(|group| {
            let s = group.stats;
            json!({"group": group.group, "shards": group.shards, "stats": {
                "barriers": s.barriers, "logical_transactions": s.logical_transactions,
                "coordinator_busy_ns": s.coordinator_busy_ns, "sync_ns": s.sync_ns,
                "appended_bytes": s.appended_bytes, "logical_payload_bytes": s.logical_payload_bytes,
                "retained_bytes": s.retained_bytes, "peak_retained_bytes": s.peak_retained_bytes,
                "data_file_syncs": s.data_file_syncs, "checkpoint_notices": s.checkpoint_notices,
                "rejected_groups": s.rejected_groups, "failed_groups": s.failed_groups,
            }})
        }).collect::<Vec<_>>()),
        json!(operator.db.native_memory_usage()),
    );
    match operation(operator.db.shard_placement()).await {
        Ok(placement) => response(
            StatusCode::OK,
            json!({
                "uptime_seconds": operator.started.elapsed().as_secs(),
                "shards": operator.db.shard_status(),
                "placement": placement,
                "write_queues": operator.db.write_queue_metrics(),
                "write_budget": operator.db.write_budget_metrics(),
                "sqlite_durability": operator.db.sqlite_durability(),
                "search_admission": operator.db.search_admission_metrics(),
                "reactive_sharing": reactive_sharing,
                "persistent_memory_expiry": operator.metrics.persistent_expiry(),
                "native_durability": native_durability,
                "native_reservations": native_reservations,
                "event_delivery": {
                    "samples": event.samples(),
                    "p50_us": event.percentile_upper_us(50),
                    "p95_us": event.percentile_upper_us(95),
                    "p99_us": event.percentile_upper_us(99),
                },
                "backup_enabled": operator.backups.is_some(),
            }),
        ),
        Err(error) => failure(error),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFilter {
    tenant: String,
    partition: String,
    after: Option<String>,
    limit: u32,
}

async fn credentials(State(operator): State<Arc<Operator>>, request: Request) -> Response {
    let filter: CredentialFilter = match read_body(request).await {
        Ok(filter) => filter,
        Err(error) => return failure(error),
    };
    match operation(operator.db.credential_page(
        filter.tenant,
        filter.partition,
        filter.after,
        filter.limit,
    ))
    .await
    {
        Ok(page) => response(StatusCode::OK, json!(page)),
        Err(error) => failure(error),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Issue {
    tenant: String,
    partition: String,
    role: Role,
    collection: Option<String>,
    ttl_seconds: u64,
    confirm: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revoke {
    id: String,
    confirm: String,
}

const CONFIRMATION: Failure = (StatusCode::BAD_REQUEST, "CONFIRMATION_REQUIRED");

async fn issue(State(operator): State<Arc<Operator>>, request: Request) -> Response {
    let input: Issue = match read_body(request).await {
        Ok(input) => input,
        Err(error) => return failure(error),
    };
    if !input.confirm {
        return failure(CONFIRMATION);
    }
    match operation(operator.db.issue_credential(
        input.tenant,
        input.partition,
        input.role,
        input.collection,
        input.ttl_seconds,
    ))
    .await
    {
        Ok(issued) => response(
            StatusCode::CREATED,
            json!({
                "id": issued.id,
                "api_key": issued.api_key,
                "expires_at": issued.expires_at,
            }),
        ),
        Err(error) => failure(error),
    }
}

async fn revoke(State(operator): State<Arc<Operator>>, request: Request) -> Response {
    let input: Revoke = match read_body(request).await {
        Ok(input) => input,
        Err(error) => return failure(error),
    };
    if input.confirm != input.id {
        return failure(CONFIRMATION);
    }
    match operation(operator.db.revoke_credential(input.id)).await {
        Ok(()) => response(StatusCode::OK, json!({"revoked": true})),
        Err(error) => failure(error),
    }
}

fn archive_name(name: &str) -> bool {
    name.strip_prefix(BACKUP_PREFIX).is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    })
}

fn list(root: &BackupRoot, latest_ready: Option<&str>) -> io::Result<BackupInventory> {
    let directory = root.checked_path()?;
    let mut names = Vec::new();
    let mut scan_truncated = false;
    for (index, entry) in fs::read_dir(directory)?.enumerate() {
        if index >= MAX_DIRECTORY_SCAN {
            scan_truncated = true;
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str().filter(|name| archive_name(name)) else {
            continue;
        };
        if !entry.file_type()?.is_dir() {
            continue;
        }
        names.push(id.to_owned());
    }
    // Consider the latest published backup even if the directory entry
    // order put it beyond a partial scan.
    if scan_truncated
        && let Some(id) = latest_ready
        && !names.iter().any(|name| name == id)
        && fs::symlink_metadata(directory.join(id)).is_ok_and(|entry| entry.is_dir())
    {
        names.push(id.to_owned());
    }
    let truncated = scan_truncated || names.len() > MAX_LISTED_ARCHIVES;
    names.sort_unstable_by(|left, right| right.cmp(left));
    let archives = names
        .into_iter()
        .take(MAX_LISTED_ARCHIVES)
        .map(|id| {
            let state = match relay_core::backup_is_published(&directory.join(&id)) {
                Ok(true) => "ready",
                Ok(false) => "incomplete",
                Err(_) => "unreadable",
            };
            BackupRun {
                id,
                state,
                error: None,
            }
        })
        .collect();
    Ok(BackupInventory {
        archives,
        truncated,
        scan_truncated,
    })
}

async fn list_backups(State(operator): State<Arc<Operator>>) -> Response {
    let latest = operator
        .activity
        .lock()
        .expect("backup activity mutex")
        .latest
        .clone();
    let enabled = operator.backups.is_some();
    let latest_ready = latest
        .as_ref()
        .filter(|run| run.state == "ready")
        .map(|run| run.id.clone());
    let scan = operator.clone();
    let inventory = tokio::task::spawn_blocking(move || {
        scan.backups
            .as_ref()
            .map(|root| list(root, latest_ready.as_deref()))
            .transpose()
    });
    let inventory = match timeout(crate::REQUEST_DEADLINE, inventory).await {
        Ok(Ok(Ok(inventory))) => inventory.unwrap_or_default(),
        Ok(Ok(Err(_))) => {
            return failure((StatusCode::SERVICE_UNAVAILABLE, "BACKUP_ROOT_UNAVAILABLE"));
        }
        Ok(Err(_)) => return failure((StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR")),
        Err(_) => return failure(DEADLINE),
    };
    response(
        StatusCode::OK,
        json!({
            "enabled": enabled,
            "archives": inventory.archives,
            "truncated": inventory.truncated,
            "scan_truncated": inventory.scan_truncated,
            "latest": latest,
        }),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirm {
    confirm: bool,
}

async fn start_backup(State(operator): State<Arc<Operator>>, request: Request) -> Response {
    let input: Confirm = match read_body(request).await {
        Ok(input) => input,
        Err(error) => return failure(error),
    };
    if !input.confirm {
        return failure(CONFIRMATION);
    }
    if operator.backups.is_none() {
        return failure((StatusCode::FORBIDDEN, "BACKUP_DISABLED"));
    }
    let mut activity = operator.activity.lock().expect("backup activity mutex");
    if activity
        .task
        .as_ref()
        .is_some_and(|task| !task.is_finished())
    {
        return failure((StatusCode::CONFLICT, "BACKUP_RUNNING"));
    }
    let mut random = [0_u8; 8];
    let Ok(elapsed) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return failure((StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"));
    };
    if getrandom::fill(&mut random).is_err() {
        return failure((StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"));
    }
    let id = format!("studio-{:016x}{}", elapsed.as_secs(), hex::encode(random));
    let running = BackupRun {
        id: id.clone(),
        state: "creating",
        error: None,
    };
    activity.latest = Some(running.clone());
    let worker = operator.clone();
    activity.task = Some(tokio::spawn(async move {
        let result = run_backup(&worker, &id).await;
        let (state, error) = match result {
            Ok(()) => ("ready", None),
            Err(code) => ("failed", Some(code)),
        };
        worker
            .activity
            .lock()
            .expect("backup activity mutex")
            .latest = Some(BackupRun { id, state, error });
    }));
    response(StatusCode::ACCEPTED, json!(running))
}

async fn run_backup(operator: &Arc<Operator>, id: &str) -> Result<(), &'static str> {
    let target = operator.clone();
    let parent = tokio::task::spawn_blocking(move || {
        target
            .backups
            .as_ref()
            .expect("configured backup root")
            .checked_path()
            .map(Path::to_path_buf)
    })
    .await
    .map_err(|_| "INTERNAL_ERROR")?
    .map_err(|_| "BACKUP_ROOT_UNAVAILABLE")?;
    operator
        .db
        .backup_coordinated(parent.join(id))
        .await
        .map_err(|error| status(&error).1)
}
