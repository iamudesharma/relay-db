#![forbid(unsafe_code)]

use std::{
    env,
    io::{self, Read},
    path::PathBuf,
    process::ExitCode,
};

use clap::{Parser, Subcommand};
use relay_core::{Database, Mutation, Options, ShardId, SqlValue};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(name = "relaydb", version, about = "Operate a local RelayDB database")]
struct Cli {
    #[arg(long, global = true, default_value = "./data")]
    data_dir: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize a database or expand its physical shard count.
    Init {
        #[arg(long, default_value_t = 1)]
        shards: u32,
    },
    /// List physical shards.
    Status,
    /// Create a tenant and print its one-time API key.
    TenantCreate { id: String },
    /// Read a tenant document using RELAYDB_API_KEY.
    Get { collection: String, id: String },
    /// List a page of tenant documents using RELAYDB_API_KEY.
    List {
        collection: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 25)]
        limit: u32,
    },
    /// Apply a JSON array of mutations from stdin using RELAYDB_API_KEY.
    Transact,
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
    let mut options = Options::new(cli.data_dir);
    if let Command::Init { shards } = &cli.command {
        options.initial_shards = *shards;
    } else if !options.data_dir.join("catalog.db").try_exists()? {
        return Err("catalog does not exist; initialize this data directory first".into());
    }

    let database = Database::open(options).await?;
    let result = execute(&database, cli.command).await;
    database.close().await?;
    let output = result?;
    serde_json::to_writer(io::stdout().lock(), &output)?;
    println!();
    Ok(())
}

async fn execute(
    database: &Database,
    command: Command,
) -> Result<Value, Box<dyn std::error::Error>> {
    Ok(match command {
        Command::Init { .. } | Command::Status => {
            json!({ "shards": database.shard_ids().collect::<Vec<_>>() })
        }
        Command::TenantCreate { id } => {
            let (shard, key) = database.provision_tenant(id).await?;
            json!({ "shard": shard, "api_key": key })
        }
        Command::Get { collection, id } => {
            let tenant = database.authenticate(&api_key()?).await?;
            serde_json::to_value(tenant.get(collection, id).await?)?
        }
        Command::List {
            collection,
            after,
            limit,
        } => {
            let tenant = database.authenticate(&api_key()?).await?;
            serde_json::to_value(tenant.list(collection, after, limit).await?)?
        }
        Command::Transact => {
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
            tenant.transact(batch).await?;
            json!({ "committed": true })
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
