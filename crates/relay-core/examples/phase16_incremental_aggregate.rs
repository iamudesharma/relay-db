//! Matched live, full rebuild and incremental grouped aggregate controls.

use std::{error::Error, fs, path::Path, time::Instant};

use relay_core::{
    Database, Document, Mutation, Options, Tenant,
    document_query::DocumentQuery,
    materialized_query::{MaterializedQuery, MaterializedQueryState, RefreshPath},
};
use serde_json::{Value, json};

const ROWS: u32 = 1_024;
const SAMPLES: u32 = 24;
const WARMUPS: u32 = 4;
const COLLECTION: &str = "voice-status";

fn file_bytes(root: &Path) -> std::io::Result<u64> {
    let mut total = 0;
    for file in fs::read_dir(root)? {
        let file = file?;
        let metadata = file.metadata()?;
        total += if metadata.is_dir() {
            file_bytes(&file.path())?
        } else {
            metadata.len()
        };
    }
    Ok(total)
}

fn row(id: u32, sequence: u32, numeric: bool) -> Mutation {
    let status = ["completed", "failed", "pending", "running"][(sequence % 4) as usize];
    let mut body = json!({
        "channel":"voice",
        "status":status,
        "detail":"bounded fixture for replacing one authoritative record",
    });
    if numeric {
        body["units"] = json!(i64::from(sequence % 13) - 6);
    }
    Mutation::Upsert {
        collection: COLLECTION.into(),
        document: Document {
            id: format!("call-{id:04}"),
            body,
        },
    }
}

fn data(view: MaterializedQuery) -> Result<Value, Box<dyn Error>> {
    let MaterializedQueryState::Current { data, .. } = view.state else {
        return Err("expected current count".into());
    };
    Ok(serde_json::to_value(data)?)
}

async fn live(tenant: &Tenant<'_>, query: &DocumentQuery) -> Result<Value, Box<dyn Error>> {
    let result = tenant
        .query_documents(COLLECTION.into(), query.clone())
        .await?;
    assert!(result.complete);
    Ok(serde_json::to_value(result.data)?)
}

fn elapsed_us(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1e6
}

async fn run(
    backend: &str,
    native: bool,
    mode: &str,
    numeric: bool,
    corpus_rows: u32,
    mutation_rows: u32,
) -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.initial_shards = 1;
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options).await?;
    let (_, key) = db
        .provision_tenant("materialized-incremental".into())
        .await?;
    let tenant = db.authenticate(&key).await?;
    for start in (0..corpus_rows).step_by(32) {
        tenant
            .transact(
                (start..(start + 32).min(corpus_rows))
                    .map(|id| row(id, id, numeric))
                    .collect(),
            )
            .await?;
    }
    let mut selection = json!({"kind":"grouped_aggregate","group_by":["status"],"group_limit":4});
    if numeric {
        selection["field"] = json!("units");
    }
    let mut query = json!({
        "scan_limit":ROWS,
        "filters":[{"field":"channel","value":"voice"}],
        "select":selection,
    });
    if corpus_rows > ROWS {
        query["through_id"] = json!(format!("call-{:04}", ROWS - 1));
    }
    let query: DocumentQuery = serde_json::from_value(query)?;
    if mode != "live" {
        tenant
            .define_materialized_query(COLLECTION, query.clone(), None)
            .await?;
        let start = Instant::now();
        let initial = if mode == "incremental" || mode == "adaptive" {
            let seeded = if mode == "adaptive" {
                tenant
                    .refresh_materialized_query_adaptive(COLLECTION)
                    .await?
            } else {
                tenant.refresh_materialized_query(COLLECTION).await?
            };
            assert!(matches!(seeded.path, RefreshPath::FullRebuild));
            seeded.view
        } else {
            tenant.rebuild_materialized_query(COLLECTION).await?
        };
        let seed_us = elapsed_us(start);
        assert_eq!(data(initial)?, live(&tenant, &query).await?);
        println!(
            "{}",
            json!({"stage":"seed","backend":backend,"mode":mode,"elapsed_us":seed_us})
        );
    }
    let before = file_bytes(root.path())?;
    for sample in 0..SAMPLES {
        let mutation_start = Instant::now();
        tenant
            .transact(
                (0..mutation_rows)
                    .map(|id| row(id, sample + id + 1, numeric))
                    .collect(),
            )
            .await?;
        let mutation_us = elapsed_us(mutation_start);
        let maintain = async {
            let start = Instant::now();
            let (view, path) = match mode {
                "incremental" | "adaptive" => {
                    let step = if mode == "adaptive" {
                        tenant
                            .refresh_materialized_query_adaptive(COLLECTION)
                            .await?
                    } else {
                        tenant.refresh_materialized_query(COLLECTION).await?
                    };
                    if mode == "incremental" {
                        assert!(matches!(
                            &step.path,
                            RefreshPath::Incremental { events, documents }
                                if *events == mutation_rows && *documents == mutation_rows
                        ));
                    }
                    (step.view, Some(step.path))
                }
                "full" => {
                    let updated = tenant.rebuild_materialized_query(COLLECTION).await?;
                    (updated, Some(RefreshPath::FullRebuild))
                }
                _ => {
                    let data = live(&tenant, &query).await?;
                    return Ok::<_, Box<dyn Error>>((data, None, Some(elapsed_us(start)), None));
                }
            };
            let duration = elapsed_us(start);
            Ok((data(view)?, Some(duration), None, path))
        };
        let foreground = async {
            let start = Instant::now();
            let row = tenant.get(COLLECTION.into(), "call-1023".into()).await?;
            assert_eq!(row.unwrap().id, "call-1023");
            Ok::<_, Box<dyn Error>>(elapsed_us(start))
        };
        let (maintained, foreground_us) = tokio::join!(maintain, foreground);
        let (result, refresh_us, live_us, refresh_path) = maintained?;
        let lookup_us = if let Some(live_us) = live_us {
            live_us
        } else {
            let start = Instant::now();
            let read = tenant.inspect_materialized_query(COLLECTION).await?;
            let duration = elapsed_us(start);
            assert_eq!(data(read)?, result);
            duration
        };
        assert_eq!(result, live(&tenant, &query).await?);
        println!(
            "{}",
            json!({
                "stage":"sample","backend":backend,"mode":mode,"sample":sample,"warmup":sample<WARMUPS,
                "rows":ROWS,"corpus_rows":corpus_rows,"mutation_rows":mutation_rows,
                "numeric":numeric,"mutation_us":mutation_us,"refresh_us":refresh_us,"lookup_us":lookup_us,
                "foreground_us":foreground_us?,"result_bytes":serde_json::to_vec(&result)?.len(),
                "refresh_path":refresh_path
            })
        );
    }
    println!(
        "{}",
        json!({
            "stage":"files","backend":backend,"mode":mode,"before":before,"after":file_bytes(root.path())?
        })
    );
    db.close().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite or native")?;
    let native = match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => false,
        "native" if cfg!(feature = "native-storage") => true,
        _ => return Err("backend unsupported".into()),
    };
    let modes = if native {
        ["incremental", "full", "live"]
    } else {
        ["live", "full", "incremental"]
    };
    let numeric = match args.next().as_deref() {
        None | Some("count") => false,
        Some("numeric") => true,
        _ => return Err("expected count or numeric".into()),
    };
    let corpus_rows = args.next().map_or(Ok(ROWS), |arg| arg.parse::<u32>())?;
    let mutation_rows = args.next().map_or(Ok(1), |arg| arg.parse::<u32>())?;
    let adaptive = match args.next().as_deref() {
        None => false,
        Some("adaptive") if args.next().is_none() => true,
        _ => return Err("expected optional adaptive mode".into()),
    };
    if !(ROWS..=10_000).contains(&corpus_rows) || !(1..=32).contains(&mutation_rows) {
        return Err("expected 1024 to 10000 corpus rows and 1 to 32 mutations".into());
    }
    for mode in modes.into_iter().chain(adaptive.then_some("adaptive")) {
        run(&backend, native, mode, numeric, corpus_rows, mutation_rows).await?;
    }
    Ok(())
}
