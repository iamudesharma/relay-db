//! Sequential embedded workload. Only the SQLite arm runs through RelayDB worker admission.
use std::{hint::black_box, path::Path, time::Instant};

use anyhow::Result;
use relay_core::{Database, Options};
use relay_native_storage_research::{Document, Mutation, Store};
use serde_json::{Value, json};

const SCOPE: (&str, &str) = ("benchmark", "default");
const COLLECTION: &str = "notes";
const SINGLES: usize = 1_200;
const BATCHES: usize = 160;
const BATCH_LEN: usize = 8;
const GETS: usize = 1_200;

fn workload() -> Vec<(String, Vec<Mutation>)> {
    let payload = "r".repeat(384);
    let row = |id| Mutation::Insert {
        collection: COLLECTION.into(),
        document: Document {
            id: format!("record-{id:06}"),
            body: json!({"text": payload, "index": id}),
        },
    };
    (0..SINGLES)
        .map(|i| (format!("single-{i}"), vec![row(i)]))
        .chain((0..BATCHES).map(|i| {
            let first = SINGLES + i * BATCH_LEN;
            (
                format!("batch-{i}"),
                (first..first + BATCH_LEN).map(row).collect(),
            )
        }))
        .collect()
}

fn metrics(mut samples: Vec<u64>, elapsed_seconds: f64) -> Value {
    samples.sort_unstable();
    let percentile = |p| samples[(samples.len() * p as usize).div_ceil(100) - 1];
    json!({
        "operations": samples.len(),
        "operations_per_second": samples.len() as f64 / elapsed_seconds,
        "p50_us": percentile(50),
        "p95_us": percentile(95),
        "p99_us": percentile(99),
    })
}

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros() as u64
}

async fn sqlite(root: &Path) -> Result<Value> {
    let root = root.join("sqlite");
    let database = Database::open(Options::new(&root)).await?;
    let (_, key) = database.provision_tenant(SCOPE.0.into()).await?;
    let tenant = database.authenticate(&key).await?;
    let mut operations = workload()
        .into_iter()
        .map(|(key, native)| {
            Ok((
                key,
                serde_json::from_value::<Vec<relay_core::Mutation>>(serde_json::to_value(native)?)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter();
    let mut report = serde_json::Map::new();
    for (name, count) in [("single_commit", SINGLES), ("batch_commit", BATCHES)] {
        let mut samples = Vec::with_capacity(count);
        let total = Instant::now();
        for (key, batch) in operations.by_ref().take(count) {
            let started = Instant::now();
            assert!(tenant.transact_idempotent(key, batch).await?.committed);
            samples.push(micros(started));
        }
        report.insert(name.into(), metrics(samples, total.elapsed().as_secs_f64()));
    }
    let mut samples = Vec::with_capacity(GETS);
    let total = Instant::now();
    for i in 0..GETS {
        let id = format!("record-{:06}", i * 113 % (SINGLES + BATCHES * BATCH_LEN));
        let started = Instant::now();
        let row = tenant.get_versioned(COLLECTION.into(), id).await?;
        samples.push(micros(started));
        assert!(black_box(row).is_some());
    }
    report.insert(
        "point_read".into(),
        metrics(samples, total.elapsed().as_secs_f64()),
    );
    database.close().await?;
    report.insert(
        "closed_shard_bytes".into(),
        json!(std::fs::metadata(root.join("shards/shard-000001/data.db"))?.len()),
    );
    Ok(report.into())
}

fn native(root: &Path) -> Result<Value> {
    let path = root.join("shard.redb");
    let store = Store::create(&path)?;
    let mut operations = workload().into_iter();
    let mut report = serde_json::Map::new();
    for (name, count) in [("single_commit", SINGLES), ("batch_commit", BATCHES)] {
        let mut samples = Vec::with_capacity(count);
        let total = Instant::now();
        for (key, batch) in operations.by_ref().take(count) {
            let started = Instant::now();
            store.transact(SCOPE, Some(&key), &batch)?;
            samples.push(micros(started));
        }
        report.insert(name.into(), metrics(samples, total.elapsed().as_secs_f64()));
    }
    let mut samples = Vec::with_capacity(GETS);
    let total = Instant::now();
    for i in 0..GETS {
        let id = format!("record-{:06}", i * 113 % (SINGLES + BATCHES * BATCH_LEN));
        let started = Instant::now();
        let row = store.get(SCOPE, COLLECTION, &id)?;
        samples.push(micros(started));
        assert!(black_box(row).is_some());
    }
    report.insert(
        "point_read".into(),
        metrics(samples, total.elapsed().as_secs_f64()),
    );
    drop(store);
    report.insert(
        "closed_shard_bytes".into(),
        json!(std::fs::metadata(path)?.len()),
    );
    Ok(report.into())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut runs = Vec::new();
    for sqlite_first in [true, false, true] {
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        let (sqlite, native) = if sqlite_first {
            (sqlite(path).await?, native(path)?)
        } else {
            let native = native(path)?;
            (sqlite(path).await?, native)
        };
        runs.push(json!({"sqlite": sqlite, "redb": native}));
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({"rounds": runs, "batch_size": BATCH_LEN}))?
    );
    Ok(())
}
