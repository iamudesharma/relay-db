//! Disposable authenticated HTTP target for the 32-tenant capacity diagnostic.
use relay_core::{Database, Document, Mutation, Options};
use serde_json::{Value, json};
use std::{error::Error, io::Read, sync::Arc};
use tokio::net::TcpListener;

async fn transport_fixture() -> Result<(), Box<dyn Error>> {
    use axum::{Json, Router, http::StatusCode, routing::post};

    async fn respond(Json(body): Json<Value>) -> Result<Json<Value>, StatusCode> {
        let command = &body["command"];
        let result = match command["op"].as_str() {
            Some("get") => {
                let id = command["id"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
                let index = id
                    .strip_prefix("record-")
                    .and_then(|suffix| suffix.parse::<u32>().ok())
                    .ok_or(StatusCode::BAD_REQUEST)?;
                json!({"id":id,"version":1,"body":{"index":index,"label":index%4,"text":"p".repeat(384)}})
            }
            Some("transact") => json!({"committed":true}),
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        Ok(Json(
            json!({"version":1,"request_id":body["request_id"],"result":result}),
        ))
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let grants = [["transport-control"; 8]; 4];
    println!(
        "{}",
        json!({"port":listener.local_addr()?.port(),"grants":grants})
    );
    axum::serve(listener, Router::new().route("/v1/command", post(respond)))
        .with_graceful_shutdown(async {
            let _ = tokio::task::spawn_blocking(|| std::io::stdin().read(&mut [0])).await;
        })
        .await?;
    println!("{{\"synthetic_responses\":true}}");
    Ok(())
}

#[cfg(feature = "native-shared-wal")]
fn native_sample(database: &Database) -> Value {
    json!(
        database
            .native_durability_stats()
            .into_iter()
            .map(|domain| {
                let s = domain.stats;
                json!({"group":domain.group,"shards":domain.shards,"barriers":s.barriers,
            "transactions":s.logical_transactions,"prep_ns":s.envelope_prepare_ns,
            "busy_ns":s.coordinator_busy_ns,"queue_ns":s.queue_wait_ns,
            "dwell_ns":s.dwell_ns,"append_ns":s.append_ns,"sync_ns":s.sync_ns,
            "checkpoint_ns":s.checkpoint_ns,"bytes":s.appended_bytes,
            "retained_bytes":s.retained_bytes,"peak_retained_bytes":s.peak_retained_bytes})
            })
            .collect::<Vec<_>>()
    )
}

#[cfg(not(feature = "native-shared-wal"))]
fn native_sample(_: &Database) -> Value {
    json!([])
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite, native or transport")?;
    let rate: u32 = args.next().ok_or("expected per-tenant rate")?.parse()?;
    if args.next().is_some() || !(100..=2000).contains(&rate) {
        return Err("invalid capacity fixture configuration".into());
    }
    if backend == "transport" {
        return transport_fixture().await;
    }
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.initial_shards = 4;
    match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => (),
        #[cfg(feature = "native-shared-wal")]
        "native" => {
            options.native_storage = true;
            options.native_durability = relay_core::NativeDurability::Global;
        }
        _ => return Err("backend unsupported".into()),
    }
    let db = Arc::new(Database::open(options).await?);
    let mut grants = [const { Vec::new() }; 4];
    for i in 0..32 {
        let (shard, key) = db.provision_tenant(format!("fixture-{i:02}")).await?;
        let tenant = db.authenticate(&key).await?;
        for first in (0..1024).step_by(32) {
            tenant
                .transact(
                    (first..first + 32)
                        .map(|index| Mutation::Insert {
                            collection: "notes".into(),
                            document: Document {
                                id: format!("record-{index:04}"),
                                body: json!({"index":index,"label":index%4,"text":"p".repeat(384)}),
                            },
                        })
                        .collect(),
                )
                .await?;
        }
        grants[shard as usize - 1].push(key);
    }
    if grants.iter().any(|shard| shard.len() != 8) {
        return Err("fixture requires eight tenants per shard".into());
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!(
        "{}",
        json!({"port":listener.local_addr()?.port(), "grants":grants,
        "native_before":native_sample(&db),"writer_before":db.write_queue_metrics()})
    );
    let stop = tokio::task::spawn_blocking(|| {
        let _ = std::io::stdin().read(&mut [0]);
    });
    relay_server::serve_capacity_fixture(listener, db.clone(), 128, rate, async {
        let _ = stop.await;
    })
    .await?;
    println!(
        "{}",
        json!({"native_after":native_sample(&db),"writer_after":db.write_queue_metrics(),
        "write_budget_after":db.write_budget_metrics()})
    );
    Arc::into_inner(db)
        .ok_or("server still holds fixture state")?
        .close()
        .await?;
    Ok(())
}
