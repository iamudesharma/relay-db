#![forbid(unsafe_code)]

mod agent_cli;
mod identity_cli;
mod job_cli;

use std::{
    env,
    io::{self, Read},
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use clap::{Parser, Subcommand, ValueEnum};
use relay_core::{
    CheckpointMode, Database, MemoryRequest, Mutation, OnlineMigration, Options, Role, ShardId,
    SqlValue,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Parser)]
#[command(
    name = "relaydb",
    version,
    about = "Operate RelayDB and connect agents to a scoped database API"
)]
struct Cli {
    /// Agent API origin. Defaults to RELAYDB_URL or http://127.0.0.1:7400.
    #[arg(long, global = true)]
    url: Option<String>,
    /// Agent request deadline, including response download.
    #[arg(long, global = true, default_value_t = 10000, value_parser = clap::value_parser!(u64).range(1..=60000))]
    timeout_ms: u64,
    /// Emit a JSON value or one compact JSON envelope per operation.
    #[arg(long, global = true, value_enum, default_value = "json")]
    output: agent_cli::Output,
    /// Run without interaction. Commands taking stdin require a supplied payload.
    #[arg(long, global = true)]
    non_interactive: bool,
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    readers_per_shard: Option<usize>,
    #[arg(long, global = true)]
    queue_capacity: Option<usize>,
    /// Experimentally bound non-voice starvation in each shard writer.
    #[arg(long, global = true)]
    bounded_background_progress: bool,
    /// Keep this many bytes free on the data filesystem. Zero disables the policy.
    #[arg(long, global = true)]
    disk_headroom_bytes: Option<u64>,
    #[arg(long, global = true)]
    idle_unload_seconds: Option<u64>,
    /// SQLite shard synchronization. Balanced can lose recent acknowledgements on system failure.
    #[arg(long, global = true, value_parser = clap::value_parser!(relay_core::SqliteDurability))]
    sqlite_durability: Option<relay_core::SqliteDurability>,
    /// Open an experimental native storage root.
    #[cfg(feature = "native-storage")]
    #[arg(long, global = true)]
    native_storage: bool,
    /// Experimentally encode Native public document bodies before shard staging.
    #[cfg(feature = "native-storage")]
    #[arg(long, global = true)]
    #[cfg_attr(feature = "sqlite-backend", arg(requires = "native_storage"))]
    native_early_document_encoding: bool,
    /// Select the global shared WAL layout for a native root.
    #[cfg(feature = "native-shared-wal")]
    #[arg(long, global = true)]
    #[cfg_attr(feature = "sqlite-backend", arg(requires = "native_storage"))]
    global_wal: bool,
    /// Enable the experimental compact envelope codec for global Native WAL.
    #[cfg(feature = "native-shared-wal")]
    #[arg(long, global = true, requires = "global_wal")]
    native_compact_wal: bool,
    /// Enable experimental adaptive collection of Native WAL groups.
    #[cfg(feature = "native-shared-wal")]
    #[arg(long, global = true, requires = "global_wal")]
    native_adaptive_groups: bool,
    #[cfg(feature = "benchmark-fingerprint")]
    #[arg(long, global = true, hide = true)]
    benchmark_reference_fingerprint: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    data_dir: Option<PathBuf>,
    initial_shards: Option<u32>,
    readers_per_shard: Option<usize>,
    queue_capacity: Option<usize>,
    disk_headroom_bytes: Option<u64>,
    idle_unload_seconds: Option<u64>,
    sqlite_durability: Option<relay_core::SqliteDurability>,
    listen: Option<SocketAddr>,
    max_connections: Option<usize>,
    persistent_memory_expiry: Option<Vec<relay_server::PersistentExpiryScope>>,
    #[cfg(feature = "workflow-event-triggers")]
    voice_session_expiry: Option<Vec<relay_server::VoiceExpiryScope>>,
    #[cfg(feature = "workflow-runtime")]
    workflow_runtime: Option<Vec<relay_server::WorkflowRuntimeScope>>,
}

impl Config {
    fn load(path: Option<PathBuf>) -> Result<Self, Box<dyn std::error::Error>> {
        let path = path.or_else(|| env::var_os("RELAYDB_CONFIG").map(PathBuf::from));
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(32 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 32 * 1024 {
            return Err("configuration exceeds 32 KiB".into());
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

fn setting<T: std::str::FromStr>(
    flag: Option<T>,
    name: &str,
    config: Option<T>,
    default: T,
) -> Result<T, Box<dyn std::error::Error>> {
    if let Some(value) = flag {
        return Ok(value);
    }
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("invalid value for {name}").into()),
        Err(env::VarError::NotPresent) => Ok(config.unwrap_or(default)),
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CheckpointTier {
    Passive,
    Restart,
    Truncate,
}

impl From<CheckpointTier> for CheckpointMode {
    fn from(tier: CheckpointTier) -> Self {
        match tier {
            CheckpointTier::Passive => Self::Passive,
            CheckpointTier::Restart => Self::Restart,
            CheckpointTier::Truncate => Self::Truncate,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CredentialRole {
    Reader,
    Writer,
    TenantReader,
}

impl From<CredentialRole> for Role {
    fn from(role: CredentialRole) -> Self {
        match role {
            CredentialRole::Reader => Role::Reader,
            CredentialRole::Writer => Role::Writer,
            CredentialRole::TenantReader => Role::TenantReader,
        }
    }
}

#[derive(Subcommand)]
enum Command {
    #[command(flatten)]
    Remote(agent_cli::Remote),
    /// Install or inspect RelayDB integrations for coding agents.
    Agent(relay_agent_install::AgentArgs),
    /// Run an MCP transport until the client disconnects or the process stops.
    #[command(subcommand)]
    Mcp(agent_cli::Mcp),
    /// Manage durable agent identities and their partition keys as the local owner.
    #[command(subcommand)]
    AgentIdentity(identity_cli::AgentIdentityCommand),
    /// Sweep expired agent memories on one SQLite shard as the local owner.
    AgentMemorySweep {
        shard: ShardId,
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    /// Initialize a database or expand its physical shard count.
    Init {
        #[arg(long)]
        shards: Option<u32>,
    },
    /// Serve authenticated HTTP and WebSocket on loopback.
    Serve {
        #[arg(long)]
        listen: Option<SocketAddr>,
        #[arg(long)]
        max_connections: Option<usize>,
        #[arg(long)]
        metrics_on_shutdown: bool,
        #[arg(long)]
        browser_origin: Option<String>,
        /// Enable Studio operator controls on a separate numeric loopback address.
        #[cfg(feature = "studio")]
        #[arg(long)]
        studio_operator_listen: Option<SocketAddr>,
        /// Existing private directory for Studio-created backups.
        #[cfg(feature = "studio")]
        #[arg(long, requires = "studio_operator_listen")]
        studio_backup_dir: Option<PathBuf>,
        #[cfg(feature = "webrtc")]
        #[arg(long)]
        webrtc: bool,
        #[cfg(feature = "webrtc")]
        #[arg(long, requires = "webrtc")]
        rtc_lan: bool,
        #[cfg(feature = "webrtc")]
        #[arg(long, requires = "webrtc")]
        rtc_ice_config: Option<PathBuf>,
    },
    /// Report physical placement, lifecycle and queue load.
    Status,
    /// Verify SQLite databases and catalog foreign keys.
    Doctor,
    /// Checkpoint all database files.
    Checkpoint {
        #[arg(long, value_enum, default_value = "passive")]
        tier: CheckpointTier,
    },
    /// Apply a supported compatible schema migration.
    Migrate,
    /// Set relative capacity for future partition assignments.
    ShardWeight { shard: ShardId, weight: u32 },
    /// Move one partition to an existing shard.
    PartitionMove {
        tenant: String,
        partition: String,
        target: ShardId,
    },
    /// Set and apply a partition's maximum number of retained change events.
    EventRetention {
        tenant: String,
        partition: String,
        count: u32,
    },
    /// Permanently remove a tenant and all its partitions from the live database.
    TenantPurge {
        tenant: String,
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Page through local administrative audit records.
    Audit {
        #[arg(long, default_value_t = 0)]
        after: i64,
        #[arg(long, default_value_t = 25)]
        limit: u32,
    },
    /// Apply a memory request from standard input using RELAYDB_API_KEY.
    Memory,
    /// Run one experimental durable-job request from stdin on a local database.
    Jobs { collection: String },
    /// Display local-build support and limits for experimental durable jobs.
    JobsCapabilities,
    /// Print whether this build includes the bounded RelayQL adapter.
    RelayqlCapabilities,
    /// Compile a bounded RelayQL v1 statement into an authenticated document query.
    Relayql {
        statement: String,
        #[arg(long, default_value_t = 1024)]
        scan_limit: u32,
    },
    /// Create a tenant and print its one-time API key.
    TenantCreate { id: String },
    /// Create a partition and print its actor's one-time API key.
    PartitionCreate {
        tenant: String,
        partition: String,
        user: String,
    },
    /// Issue an expiring API key for an existing partition.
    CredentialIssue {
        tenant: String,
        partition: String,
        #[arg(long, value_enum)]
        role: CredentialRole,
        #[arg(long)]
        collection: Option<String>,
        #[arg(long, default_value_t = 3600)]
        ttl_seconds: u64,
    },
    /// Grant or revoke read access to one shared graph catalog collection.
    #[cfg(feature = "graph")]
    GraphCatalogAccess {
        tenant: String,
        credential_id: String,
        target_partition: String,
        collection: String,
        /// Remove this exact grant instead of issuing it.
        #[arg(long)]
        revoke: bool,
    },
    /// Revoke an API key by its public credential identifier.
    CredentialRevoke { id: String },
    /// Read a tenant document using RELAYDB_API_KEY.
    Get {
        collection: String,
        id: String,
        #[arg(long)]
        versioned: bool,
    },
    /// List a page of tenant documents using RELAYDB_API_KEY.
    List {
        collection: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 25)]
        limit: u32,
        #[arg(long)]
        versioned: bool,
    },
    /// Apply a JSON array of mutations from stdin using RELAYDB_API_KEY.
    Transact {
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// Back up a local database to a new directory.
    Backup { destination: PathBuf },
    /// Convert a verified backup into a fresh root with the selected storage backend.
    #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
    ConvertBackup { source: PathBuf },
    /// Move an interrupted backup or restore aside so its destination can be retried.
    QuarantineInterrupted { destination: PathBuf },
    /// Verify and restore a backup into a new data directory.
    Restore { source: PathBuf },
    /// Run a local administrative SELECT with optional JSON array parameters.
    Query {
        #[arg(long)]
        shard: ShardId,
        sql: String,
        #[arg(long, default_value = "[]")]
        params: String,
        #[arg(long, default_value_t = 25)]
        limit: u32,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::try_parse().unwrap_or_else(|error| {
        if error.use_stderr() {
            eprintln!(
                "{}",
                json!({"error":{"code":"USAGE","message":error.kind().to_string()}})
            );
            std::process::exit(2);
        }
        error.exit()
    });
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => agent_cli::report(error.as_ref()),
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = || {
        cli.url
            .clone()
            .or_else(|| env::var("RELAYDB_URL").ok())
            .unwrap_or_else(|| "http://127.0.0.1:7400".to_owned())
    };
    match cli.command {
        Command::Remote(command) => {
            let origin = endpoint();
            let deadline = Duration::from_millis(cli.timeout_ms);
            let result = tokio::select! {
                result = tokio::time::timeout(deadline, agent_cli::run(command, &origin, deadline, cli.non_interactive)) =>
                    result.map_err(|_| agent_cli::failure("DEADLINE_EXCEEDED"))??,
                _ = tokio::signal::ctrl_c() => return Err(agent_cli::failure("CANCELLED").into()),
            };
            return cli.output.write(&result);
        }
        Command::Agent(args) => return cli.output.write(&relay_agent_install::run(args)?),
        Command::Mcp(mode) => return mode.serve(&endpoint()).await,
        Command::JobsCapabilities => return cli.output.write(&job_cli::capabilities()?),
        Command::RelayqlCapabilities => {
            let enabled = cfg!(feature = "relayql");
            return cli.output.write(
                &json!({"enabled":enabled,"version":enabled.then_some(1),"experimental":true}),
            );
        }
        Command::Jobs { .. } if !cfg!(feature = "durable-jobs") => {
            return Err(agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
        }
        Command::Relayql { .. } if !cfg!(feature = "relayql") => {
            return Err(agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
        }
        _ if cli.url.is_some() => return Err(agent_cli::failure("LOCAL_COMMAND_WITH_URL").into()),
        _ => {}
    }
    let config = Config::load(cli.config)?;
    let data_dir = cli
        .data_dir
        .or_else(|| env::var_os("RELAYDB_DATA_DIR").map(PathBuf::from))
        .or(config.data_dir)
        .unwrap_or_else(|| PathBuf::from("./data"));
    let mut options = Options::new(data_dir);
    options.bounded_background_progress = cli.bounded_background_progress;
    #[cfg(feature = "benchmark-fingerprint")]
    {
        options.benchmark_reference_fingerprint = cli.benchmark_reference_fingerprint;
    }
    #[cfg(feature = "native-storage")]
    {
        options.native_storage |= cli.native_storage;
        options.native_early_document_encoding = cli.native_early_document_encoding;
    }
    #[cfg(feature = "native-shared-wal")]
    if cli.global_wal {
        options.native_durability = relay_core::NativeDurability::Global;
        options.native_shared_wal.compact_wal = cli.native_compact_wal;
        options.native_shared_wal.adaptive_groups = cli.native_adaptive_groups;
    }
    options.readers_per_shard = setting(
        cli.readers_per_shard,
        "RELAYDB_READERS_PER_SHARD",
        config.readers_per_shard,
        options.readers_per_shard,
    )?;
    options.queue_capacity = setting(
        cli.queue_capacity,
        "RELAYDB_QUEUE_CAPACITY",
        config.queue_capacity,
        options.queue_capacity,
    )?;
    options.disk_headroom_bytes = setting(
        cli.disk_headroom_bytes,
        "RELAYDB_DISK_HEADROOM_BYTES",
        config.disk_headroom_bytes,
        options.disk_headroom_bytes,
    )?;
    options.sqlite_durability = setting(
        cli.sqlite_durability,
        "RELAYDB_SQLITE_DURABILITY",
        config.sqlite_durability,
        options.sqlite_durability,
    )?;
    let idle = setting(
        cli.idle_unload_seconds,
        "RELAYDB_IDLE_UNLOAD_SECONDS",
        config.idle_unload_seconds,
        60,
    )?;
    let idle_unload = (idle != 0).then(|| Duration::from_secs(idle));
    #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
    if let Command::ConvertBackup { source } = cli.command {
        Database::convert_storage_backup(source, options).await?;
        println!("{{\"converted\":true}}");
        return Ok(());
    }
    let output = if let Command::Restore { source } = cli.command {
        Database::restore_backup(source, options.data_dir).await?;
        json!({ "restored": true })
    } else if let Command::QuarantineInterrupted { destination } = cli.command {
        let preserved = Database::quarantine_interrupted_backup(destination).await?;
        json!({ "preserved": preserved })
    } else {
        if let Command::Init { shards } = &cli.command {
            options.initial_shards = setting(
                *shards,
                "RELAYDB_INITIAL_SHARDS",
                config.initial_shards,
                options.initial_shards,
            )?;
        } else if !options.catalog_exists()? {
            return Err("catalog does not exist; initialize this data directory first".into());
        }

        let database = Database::open_with_idle_unload(options, idle_unload).await?;
        if let Command::Serve {
            listen,
            max_connections,
            metrics_on_shutdown,
            browser_origin,
            #[cfg(feature = "studio")]
            studio_operator_listen,
            #[cfg(feature = "studio")]
            studio_backup_dir,
            #[cfg(feature = "webrtc")]
            webrtc,
            #[cfg(feature = "webrtc")]
            rtc_lan,
            #[cfg(feature = "webrtc")]
            rtc_ice_config,
        } = cli.command
        {
            let listen = setting(
                listen,
                "RELAYDB_LISTEN",
                config.listen,
                SocketAddr::from(([127, 0, 0, 1], 7400)),
            )?;
            let max_connections = setting(
                max_connections,
                "RELAYDB_MAX_CONNECTIONS",
                config.max_connections,
                128,
            )?;
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let address = listener.local_addr()?;
            let database = Arc::new(database);
            #[cfg(feature = "studio")]
            let studio = if let Some(listen) = studio_operator_listen {
                if !listen.ip().is_loopback() {
                    return Err("Studio operator requires a loopback listener".into());
                }
                let key = env::var("RELAYDB_STUDIO_OPERATOR_KEY").map_err(
                    |_| "set RELAYDB_STUDIO_OPERATOR_KEY to enable Studio operator access",
                )?;
                let operator_listener = tokio::net::TcpListener::bind(listen).await?;
                let operator_address = operator_listener.local_addr()?;
                let settings = relay_server::StudioOperatorOptions::new(
                    operator_listener,
                    &key,
                    studio_backup_dir,
                )?;
                Some((operator_address, settings))
            } else {
                None
            };
            let metrics = relay_server::ServerMetrics::default();
            #[cfg(feature = "webrtc")]
            let rtc = if webrtc {
                let ice_servers = rtc_ice_config
                    .map(|path| -> Result<_, Box<dyn std::error::Error>> {
                        let mut data = Vec::new();
                        std::fs::File::open(path)?
                            .take(32 * 1024 + 1)
                            .read_to_end(&mut data)?;
                        if data.len() > 32 * 1024 {
                            return Err("ICE configuration exceeds 32 KiB".into());
                        }
                        Ok(serde_json::from_slice(&data)?)
                    })
                    .transpose()?
                    .unwrap_or_default();
                Some(relay_server::RtcOptions {
                    ice_servers,
                    allow_lan: rtc_lan,
                })
            } else {
                None
            };
            let transports = relay_server::ServerOptions {
                browser_origin,
                persistent_memory_expiry: config.persistent_memory_expiry.unwrap_or_default(),
                #[cfg(feature = "workflow-event-triggers")]
                voice_session_expiry: config.voice_session_expiry.unwrap_or_default(),
                #[cfg(feature = "workflow-runtime")]
                workflow_runtime: config.workflow_runtime.unwrap_or_default(),
                #[cfg(feature = "webrtc")]
                rtc,
            };
            let shutdown = async {
                let _ = tokio::signal::ctrl_c().await;
            };
            eprintln!("RelayDB listening on {address}");
            #[cfg(feature = "studio")]
            {
                if let Some((address, _)) = &studio {
                    eprintln!("Studio operator listening on http://{address}/studio/operator/");
                }
                relay_server::serve_with_studio_operator(
                    listener,
                    database.clone(),
                    max_connections,
                    metrics.clone(),
                    transports,
                    studio.map(|(_, settings)| settings),
                    shutdown,
                )
                .await?;
            }
            #[cfg(not(feature = "studio"))]
            relay_server::serve_with_options(
                listener,
                database.clone(),
                max_connections,
                metrics.clone(),
                transports,
                shutdown,
            )
            .await?;
            if metrics_on_shutdown {
                let delivery = metrics.delivery_age();
                #[cfg(feature = "native-shared-wal")]
                let native_durability: Vec<_> = database
                    .native_durability_stats()
                    .into_iter()
                    .map(|domain| {
                        json!({
                            "group":domain.group,
                            "barriers":domain.stats.barriers,
                            "transactions":domain.stats.logical_transactions,
                            "coordinator_busy_ns":domain.stats.coordinator_busy_ns,
                            "sync_ns":domain.stats.sync_ns,
                            "appended_bytes":domain.stats.appended_bytes,
                            "retained_bytes":domain.stats.retained_bytes,
                            "peak_retained_bytes":domain.stats.peak_retained_bytes,
                            "pending_submissions":domain.stats.pending_submissions,
                            "rotations":domain.stats.segment_rotations,
                            "checkpoint_notices":domain.stats.checkpoint_notices,
                            "bytes_pending":domain.stats.pending_payload_bytes,
                            "recovery_required":domain.stats.recovery_required,
                        })
                    })
                    .collect();
                #[cfg(not(feature = "native-shared-wal"))]
                let native_durability: Vec<Value> = Vec::new();
                println!(
                    "{}",
                    json!({
                        "write_queues": database.write_queue_metrics(),
                        "write_budget": database.write_budget_metrics(),
                        "native_durability": native_durability,
                        "event_time_to_socket_send": {
                            "samples": delivery.samples(),
                            "p50_us": delivery.percentile_upper_us(50),
                            "p95_us": delivery.percentile_upper_us(95),
                            "p99_us": delivery.percentile_upper_us(99),
                        },
                    })
                );
            }
            if let Ok(database) = Arc::try_unwrap(database) {
                database.close().await?;
            }
            return Ok(());
        }
        if let Command::Backup { destination, .. } = cli.command {
            database.backup(destination).await?;
            json!({ "backed_up": true })
        } else {
            let result = execute(&database, cli.command).await;
            database.close().await?;
            result?
        }
    };
    serde_json::to_writer(io::stdout().lock(), &output)?;
    println!();
    Ok(())
}

async fn execute(
    database: &Database,
    command: Command,
) -> Result<Value, Box<dyn std::error::Error>> {
    Ok(match command {
        Command::Remote(_) | Command::Agent(_) | Command::Mcp(_) => {
            unreachable!("handled before opening a local catalog")
        }
        Command::JobsCapabilities | Command::RelayqlCapabilities => {
            unreachable!("handled without opening a local catalog")
        }
        Command::Relayql {
            statement,
            scan_limit,
        } => {
            #[cfg(feature = "relayql")]
            {
                let tenant = database.authenticate(&api_key()?).await?;
                serde_json::to_value(tenant.relayql(&statement, scan_limit).await?)?
            }
            #[cfg(not(feature = "relayql"))]
            {
                let _ = (statement, scan_limit);
                unreachable!("checked unavailable capability before opening the catalog")
            }
        }
        #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
        Command::ConvertBackup { .. } => unreachable!("handled by run"),
        Command::Serve { .. }
        | Command::Backup { .. }
        | Command::Restore { .. }
        | Command::QuarantineInterrupted { .. } => {
            unreachable!("handled by run")
        }
        Command::Init { .. } => {
            json!({ "shards": database.shard_ids().collect::<Vec<_>>() })
        }
        Command::AgentIdentity(command) => command.run(database).await?,
        Command::AgentMemorySweep { shard, limit } => {
            json!({"shard": shard, "deleted": database.sweep_expired_agent_memory(shard, limit).await?})
        }
        Command::Status => json!({
            "shards": database.shard_ids().collect::<Vec<_>>(),
            "placement": database.shard_placement().await?,
            "lifecycle": database.shard_status(),
            "write_queues": database.write_queue_metrics(),
            "write_budget": database.write_budget_metrics(),
            "sqlite_durability": database.sqlite_durability(),
        }),
        Command::Doctor => {
            database.doctor().await?;
            json!({"ok": true})
        }
        Command::Checkpoint { tier } => {
            json!({"checkpoints": database.checkpoint(tier.into()).await?})
        }
        Command::Migrate => json!({
            "applied_to": database.migrate_online(OnlineMigration::ConversationEventIndex).await?,
        }),
        Command::ShardWeight { shard, weight } => {
            database.set_shard_weight(shard, weight).await?;
            json!({"shard": shard, "weight": weight})
        }
        Command::PartitionMove {
            tenant,
            partition,
            target,
        } => {
            database.move_partition(tenant, partition, target).await?;
            json!({"shard": target})
        }
        Command::EventRetention {
            tenant,
            partition,
            count,
        } => {
            database
                .set_event_retention(tenant, partition, count)
                .await?;
            json!({"retained_events": count})
        }
        Command::TenantPurge { tenant, confirm: _ } => {
            database.purge_tenant(tenant).await?;
            json!({"purged": true})
        }
        Command::Audit { after, limit } => {
            json!({"entries": database.audit_entries(after, limit).await?})
        }
        Command::Memory => {
            let key = env::var("RELAYDB_API_KEY")?;
            let mut bytes = Vec::new();
            io::stdin()
                .lock()
                .take(256 * 1024 + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() > 256 * 1024 {
                return Err("memory request exceeds 256 KiB".into());
            }
            let request: MemoryRequest = serde_json::from_slice(&bytes)?;
            serde_json::to_value(database.authenticate(&key).await?.memory(request).await?)?
        }
        Command::Jobs { collection } => job_cli::run(database, collection).await?,
        Command::TenantCreate { id } => {
            let (shard, key) = database.provision_tenant(id).await?;
            let credential_id = database
                .authenticate(&key)
                .await?
                .credential_id()
                .to_owned();
            json!({ "shard": shard, "api_key": key, "credential_id": credential_id })
        }
        Command::PartitionCreate {
            tenant,
            partition,
            user,
        } => {
            let (shard, key) = database
                .provision_partition(tenant, partition, user)
                .await?;
            let credential_id = database
                .authenticate(&key)
                .await?
                .credential_id()
                .to_owned();
            json!({ "shard": shard, "api_key": key, "credential_id": credential_id })
        }
        Command::CredentialIssue {
            tenant,
            partition,
            role,
            collection,
            ttl_seconds,
        } => {
            let credential = database
                .issue_credential(tenant, partition, role.into(), collection, ttl_seconds)
                .await?;
            json!({"credential_id": credential.id, "api_key": credential.api_key, "expires_at": credential.expires_at})
        }
        #[cfg(feature = "graph")]
        Command::GraphCatalogAccess {
            tenant,
            credential_id,
            target_partition,
            collection,
            revoke,
        } => {
            database
                .set_graph_catalog_access(
                    tenant,
                    credential_id,
                    target_partition,
                    collection,
                    !revoke,
                )
                .await?;
            json!({"allowed":!revoke})
        }
        Command::CredentialRevoke { id } => {
            database.revoke_credential(id).await?;
            json!({"revoked": true})
        }
        Command::Get {
            collection,
            id,
            versioned,
        } => {
            let tenant = database.authenticate(&api_key()?).await?;
            if versioned {
                serde_json::to_value(tenant.get_versioned(collection, id).await?)?
            } else {
                serde_json::to_value(tenant.get(collection, id).await?)?
            }
        }
        Command::List {
            collection,
            after,
            limit,
            versioned,
        } => {
            let tenant = database.authenticate(&api_key()?).await?;
            if versioned {
                serde_json::to_value(tenant.list_versioned(collection, after, limit).await?)?
            } else {
                serde_json::to_value(tenant.list(collection, after, limit).await?)?
            }
        }
        Command::Transact { idempotency_key } => {
            let tenant = database.authenticate(&api_key()?).await?;
            const MAX_INPUT: u64 = 512 * 1024;
            let mut input = Vec::new();
            io::stdin()
                .lock()
                .take(MAX_INPUT + 1)
                .read_to_end(&mut input)?;
            if input.len() as u64 > MAX_INPUT {
                return Err("transaction input exceeds 512 KiB".into());
            }
            let batch: Vec<Mutation> = serde_json::from_slice(&input)?;
            if let Some(key) = idempotency_key {
                serde_json::to_value(tenant.transact_idempotent(key, batch).await?)?
            } else {
                tenant.transact(batch).await?;
                json!({ "committed": true })
            }
        }
        Command::Query {
            shard,
            sql,
            params,
            limit,
        } => {
            let parameters: Vec<SqlValue> = serde_json::from_str(&params)?;
            serde_json::to_value(database.admin_query(shard, sql, parameters, limit).await?)?
        }
    })
}

fn api_key() -> Result<String, &'static str> {
    env::var("RELAYDB_API_KEY").map_err(|_| "set RELAYDB_API_KEY to authenticate")
}
