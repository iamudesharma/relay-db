//! Authenticated graph qualification on a fresh SQLite or native root.
use relay_core::*;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

mod history_probe;
mod mixed;
mod quality;
mod scale;
mod search_mixed;
#[path = "../storage_lab/sqlite_sync.rs"]
mod sqlite_sync;

const COLLECTION: &str = "knowledge";
fn fact(source: &str) -> Fact {
    Fact {
        valid_from: 0,
        valid_until: None,
        evidence: source.into(),
        inferred: false,
    }
}
fn node(id: &str, label: &str, properties: Value) -> ModelMutation {
    ModelMutation::PutNode {
        node: Node {
            id: id.into(),
            properties,
            fact: fact(&format!("catalog/{id}")),
        },
        labels: vec![label.into()],
    }
}
fn edge(id: &str, from: &str, kind: &str, to: &str) -> Edge {
    Edge {
        id: id.into(),
        from: from.into(),
        to: to.into(),
        relationship: kind.into(),
        fact: fact(&format!("event/{id}")),
    }
}
fn vector(id: &str, a: f32, b: f32) -> ModelMutation {
    let mut values = vec![0.; 384];
    values[0] = a;
    values[1] = b;
    ModelMutation::UpsertVector(Embedding {
        id: id.into(),
        values,
        metadata: BTreeMap::from([
            ("model".into(), "fixture".into()),
            ("model_version".into(), "1".into()),
        ]),
    })
}
fn semantic() -> GraphVectorQuery {
    let mut embedding = vec![0.; 384];
    embedding[0] = 1.;
    GraphVectorQuery {
        model: "fixture".into(),
        model_version: "1".into(),
        embedding,
        distance: Distance::Cosine,
    }
}
async fn read(t: &Tenant<'_>, operation: GraphOperation, at: i64) -> Result<GraphResult> {
    t.graph_query(
        COLLECTION.into(),
        GraphQuery {
            valid_at: at,
            recorded_at: None,
            limits: GraphLimits::default(),
            operation,
        },
    )
    .await
}
async fn commit(t: &Tenant<'_>, ops: Vec<ModelMutation>, key: Option<String>) -> Result<()> {
    t.model_transact_with_priority(COLLECTION.into(), ops, key, WritePriority::Bulk)
        .await?;
    Ok(())
}
#[derive(Default)]
struct Times(Vec<u64>);
impl Times {
    fn add(&mut self, start: Instant) {
        self.0.push(start.elapsed().as_nanos() as u64);
    }
    fn emit(&self, name: &str, units: usize) {
        let mut samples = self.0.clone();
        samples.sort_unstable();
        let n = samples.len();
        if n == 0 {
            return;
        }
        let q = |p: usize| samples[(p * n).div_ceil(100) - 1] as f64 / 1e3;
        println!(
            "{}",
            json!({"type":"timing","operation":name,"samples":n,"units":units,
            "p50_us":q(50),"p95_us":q(95),"p99_us":q(99),"elapsed_ns":samples.iter().sum::<u64>(),
            "samples_ns":self.0})
        );
    }
}
async fn counters(db: &Database, phase: &str, start: Instant) -> Result<()> {
    let mut bytes = 0;
    let mut checkpoints = 0;
    for id in db.shard_ids() {
        let shard = db.native_shard_diagnostics(id).await?;
        bytes += shard.data.write_bytes;
        checkpoints += shard.checkpoints.completed;
    }
    let domain = db
        .native_durability_stats()
        .into_iter()
        .next()
        .ok_or(Error::Invalid("missing shared WAL"))?
        .stats;
    println!(
        "{}",
        json!({"type":"native_counters","phase":phase,"elapsed_ns":start.elapsed().as_nanos(),
        "data_write_bytes":bytes,"checkpoint_count":checkpoints,"appended_wal_bytes":domain.appended_bytes,
        "logical_wal_bytes":domain.logical_payload_bytes,"coordinator_busy_ns":domain.coordinator_busy_ns,
        "commit_sync_ns":domain.sync_ns,"barriers":domain.barriers,"retained_wal_bytes":domain.retained_bytes,
        "global_memory":db.native_memory_usage()})
    );
    Ok(())
}
fn file_sizes(root: &Path, totals: &mut BTreeMap<String, u64>) -> std::io::Result<()> {
    for item in root.read_dir()? {
        let p = item?.path();
        if p.is_dir() {
            file_sizes(&p, totals)?;
        } else if p.is_file() {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            let kind =
                if name.ends_with("-wal") || name.ends_with(".wal") || name.starts_with("segment-")
                {
                    "wal"
                } else if name.ends_with(".db") || name == "data.native" {
                    "data"
                } else {
                    "other"
                };
            *totals.entry(kind.into()).or_default() += p.metadata()?.len();
        }
    }
    Ok(())
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [backend, mode, nodes, edges] = &args[..] else {
        return Err(Error::Invalid("expected backend mode nodes edges"));
    };
    let native = match backend.as_str() {
        "native" => true,
        "sqlite" => false,
        _ => return Err(Error::Invalid("invalid backend")),
    };
    let count = nodes
        .parse::<usize>()
        .map_err(|_| Error::Invalid("invalid node count"))?;
    let links = edges
        .parse::<usize>()
        .map_err(|_| Error::Invalid("invalid edge count"))?;
    if !(16..=1_000_000).contains(&count) || !(16..=5_000_000).contains(&links) {
        return Err(Error::Invalid("fixture size out of range"));
    }
    let temp = tempfile::tempdir()?;
    let mut opts = Options::new(temp.path());
    opts.initial_shards = 4;
    opts.readers_per_shard = 1;
    opts.native_storage = native;
    opts.native_compact_events = true;
    if native {
        opts.native_durability = NativeDurability::Global;
        opts.native_shared_wal.prepare_wal_envelopes = true;
        opts.native_shared_wal.compact_wal = true;
        opts.native_shared_wal.group_delay = Duration::from_millis(1);
        opts.native_shared_wal.segment_bytes = 64 << 20;
        opts.native_config.cache_pages = 1024;
        opts.native_config.dirty_cache_pages = 1024;
        opts.native_config.checkpoint_bytes = 48 << 20;
        opts.native_config.checkpoint_schedule =
            relay_storage_native::CheckpointSchedule::foreground_aware(0);
        opts.native_config.checkpoint_schedule.background_sync = true;
        opts.native_config.checkpoint_schedule.coalesce_dirty = true;
    }
    if !native {
        sqlite_sync::install().map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
    }
    let db = Database::open(opts.clone()).await?;
    let (_, key) = db.provision_tenant("scenario".into()).await?;
    let t = db.authenticate(&key).await?;
    println!(
        "{}",
        json!({"type":"fixture","backend":backend,"mode":mode,"physical_shards":4,
        "seed":7204,"vectors":384,"graph_limits":GraphLimits::default(),"compact_global_wal":native,"fixed_dwell_us":if native{1000}else{0}})
    );
    let io = sqlite_sync::Snapshot::now();
    let start = Instant::now();
    if native {
        counters(&db, "start", start).await?;
    }
    let mut search_recovery = None;
    match mode.as_str() {
        "search_mixed" if count == 64 => {
            search_recovery = Some(search_mixed::run(&db, &t, links, start).await?);
        }
        "scale" => scale::run(&db, &t, count, links, start).await?,
        "quality" => quality::run(&t).await?,
        "history_probe" => history_probe::run(&t).await?,
        "mixed" | "voice" => mixed::run(&db, &t, mode == "mixed").await?,
        _ => return Err(Error::Invalid("unknown graph fixture")),
    }
    if native {
        counters(&db, "complete", start).await?;
    }
    if !native {
        println!(
            "{}",
            json!({"type":"sqlite_counters","io":sqlite_sync::Snapshot::now().since(&io)})
        );
    }
    let mut sizes = BTreeMap::new();
    file_sizes(temp.path(), &mut sizes)?;
    if let Some(state) = search_recovery {
        db.close().await?;
        let db = Database::open(opts).await?;
        search_mixed::recover(&db.authenticate(&key).await?, state).await?;
        db.close().await?;
    } else if mode == "history_probe" {
        db.close().await?;
        let db = Database::open(opts).await?;
        history_probe::compare(&db.authenticate(&key).await?, "reopened", 20).await?;
        db.close().await?;
    }
    println!(
        "{}",
        json!({"type":"complete","mode":mode,"elapsed_ns":start.elapsed().as_nanos(),"file_sizes_bytes":sizes})
    );
    Ok(())
}
