#![forbid(unsafe_code)]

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
#[command(name = "relaydb", version, about = "Operate a local RelayDB database")]
struct Cli {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    readers_per_shard: Option<usize>,
    #[arg(long, global = true)]
    queue_capacity: Option<usize>,
    #[arg(long, global = true)]
    idle_unload_seconds: Option<u64>,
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
    idle_unload_seconds: Option<u64>,
    listen: Option<SocketAddr>,
    max_connections: Option<usize>,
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
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(cli.config)?;
    let data_dir = cli
        .data_dir
        .or_else(|| env::var_os("RELAYDB_DATA_DIR").map(PathBuf::from))
        .or(config.data_dir)
        .unwrap_or_else(|| PathBuf::from("./data"));
    let mut options = Options::new(data_dir);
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
    let idle = setting(
        cli.idle_unload_seconds,
        "RELAYDB_IDLE_UNLOAD_SECONDS",
        config.idle_unload_seconds,
        60,
    )?;
    let idle_unload = (idle != 0).then(|| Duration::from_secs(idle));
    let output = if let Command::Restore { source } = cli.command {
        Database::restore_backup(source, options.data_dir).await?;
        json!({ "restored": true })
    } else {
        if let Command::Init { shards } = &cli.command {
            options.initial_shards = setting(
                *shards,
                "RELAYDB_INITIAL_SHARDS",
                config.initial_shards,
                options.initial_shards,
            )?;
        } else if !options.data_dir.join("catalog.db").try_exists()? {
            return Err("catalog does not exist; initialize this data directory first".into());
        }

        let database = Database::open_with_idle_unload(options, idle_unload).await?;
        if let Command::Serve {
            listen,
            max_connections,
            metrics_on_shutdown,
            browser_origin,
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
            eprintln!("RelayDB listening on {address}");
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
                #[cfg(feature = "webrtc")]
                rtc,
            };
            relay_server::serve_with_options(
                listener,
                database.clone(),
                max_connections,
                metrics.clone(),
                transports,
                async {
                    let _ = tokio::signal::ctrl_c().await;
                },
            )
            .await?;
            if metrics_on_shutdown {
                let delivery = metrics.delivery_age();
                println!(
                    "{}",
                    json!({
                        "write_queues": database.write_queue_metrics(),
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
        if let Command::Backup { destination } = cli.command {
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
        Command::Serve { .. } | Command::Backup { .. } | Command::Restore { .. } => {
            unreachable!("handled by run")
        }
        Command::Init { .. } => {
            json!({ "shards": database.shard_ids().collect::<Vec<_>>() })
        }
        Command::Status => json!({
            "shards": database.shard_ids().collect::<Vec<_>>(),
            "placement": database.shard_placement().await?,
            "lifecycle": database.shard_status(),
            "write_queues": database.write_queue_metrics(),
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
