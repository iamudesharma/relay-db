//! Embedded RelayDB API cases. Includes production catalog, worker, and query paths.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use relay_core::{Database, Document, Mutation, Options, WritePriority};
use serde_json::{Value, json};
use tokio::runtime::{Builder, Runtime};

use crate::{native, phase83, queue, sqlite_sync};

pub fn executor() -> Result<Runtime> {
    Ok(Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?)
}

fn read_queue(profile: bool, origin: Instant) -> Result<queue::ReadQueue> {
    let capacity = std::env::var_os("PHASE85_READ_QUEUE");
    let diagnostics = std::env::var_os("PHASE85_READ_DIAGNOSTICS");
    ensure!(
        profile || (capacity.is_none() && diagnostics.is_none()),
        "Phase 8.5 read options require a profiled runtime scenario"
    );
    let capacity = match capacity.as_deref() {
        None => 32,
        Some(value) if value == "32" => 32,
        Some(value) if value == "64" => 64,
        Some(_) => anyhow::bail!("PHASE85_READ_QUEUE must be 32 or 64"),
    };
    let origin = match diagnostics.as_deref() {
        None => None,
        Some(value) if value == "0" => None,
        Some(value) if value == "1" => Some(origin),
        Some(_) => anyhow::bail!("PHASE85_READ_DIAGNOSTICS must be 0 or 1"),
    };
    queue::ReadQueue::new(capacity, origin)
}

fn read_error(
    diagnostic: bool,
    stage: queue::ReadStage,
    error: relay_core::Error,
) -> anyhow::Error {
    let error = anyhow::Error::new(error);
    if diagnostic {
        error.context(stage)
    } else {
        error
    }
}

pub(super) async fn open_engine(
    path: &Path,
    shards: usize,
    native: bool,
    scenario: &str,
) -> Result<Database> {
    let mut options = Options::new(path);
    options.initial_shards = shards.try_into()?;
    options.readers_per_shard = 1;
    options.native_storage = native;
    options.sqlite_fullfsync = scenario == "runtime-fullfsync";
    if scenario == "runtime-checkpoint" {
        options.native_config.checkpoint_transactions = 4;
    }
    if phase83::is_scenario(scenario) {
        phase83::configure(&mut options, shards, scenario)?;
    }
    Ok(Database::open_with_idle_unload(options, None).await?)
}

fn record(id: u64) -> String {
    format!("record-{id:04}")
}

fn mutations(job: native::Write, text_bytes: usize, varied_payload: bool) -> Vec<Mutation> {
    (0..job.count)
        .map(|offset| {
            let id = (job.first + offset) % native::ROWS;
            let text = if varied_payload {
                let mut state = job.key.rotate_left(23) ^ id;
                const ALPHABET: &[u8; 64] =
                    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
                (0..text_bytes)
                    .map(|_| {
                        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                        char::from(ALPHABET[(state >> 58) as usize])
                    })
                    .collect()
            } else {
                "p".repeat(text_bytes)
            };
            Mutation::Upsert {
                collection: "notes".into(),
                document: Document {
                    id: record(id),
                    body: json!({"index":id,"label":(id+job.key)%4,"text":text}),
                },
            }
        })
        .collect()
}

// Only splits a single caller-owned stream of independent bulk records.
// It drains the rows already available, with no fill timer or realtime admission delay.
struct BulkBatch {
    target_rows: usize,
}

impl BulkBatch {
    const MAX_ROWS: usize = 32;
    const MAX_BYTES: usize = 32 * 1024;

    fn new() -> Self {
        Self { target_rows: 8 }
    }

    fn ready(&self, available: usize, estimated_bytes_per_row: usize) -> usize {
        available
            .min(self.target_rows)
            .min(Self::MAX_BYTES / estimated_bytes_per_row.max(1))
    }

    fn observe(&mut self, elapsed: Duration) {
        if elapsed > Duration::from_millis(8) {
            self.target_rows = (self.target_rows / 2).max(1);
        } else if elapsed < Duration::from_millis(4) {
            self.target_rows = (self.target_rows * 2).min(Self::MAX_ROWS);
        }
    }
}

pub(super) async fn seed(
    db: &Database,
    shards: usize,
    adaptive: bool,
    shared: bool,
) -> Result<Vec<Vec<String>>> {
    let ids = db.shard_ids().collect::<Vec<_>>();
    let mut grants = vec![Vec::new(); shards];
    for namespaced in [false, true] {
        for round in 0..native::PARTITIONS / 2 {
            for (shard, &expected) in ids.iter().enumerate() {
                let name = format!("tenant-{round}-{shard}");
                let (id, token) = if namespaced {
                    db.provision_partition(name, "benchmark".into(), "writer".into())
                        .await?
                } else {
                    db.provision_tenant(name).await?
                };
                ensure!(id == expected, "catalog placement differs from fixture");
                grants[shard].push(token);
            }
        }
    }
    for (shard, keys) in ids.into_iter().zip(&mut grants) {
        let mut pairs = Vec::with_capacity(native::PARTITIONS);
        for index in 0..native::PARTITIONS / 2 {
            pairs.push(std::mem::take(&mut keys[index]));
            pairs.push(std::mem::take(&mut keys[index + native::PARTITIONS / 2]));
        }
        *keys = pairs;
        for token in keys {
            let tenant = db.authenticate(token).await?;
            let mut first = 0;
            let mut batch = BulkBatch::new();
            while first < native::ROWS {
                let remaining = (native::ROWS - first) as usize;
                let count = if adaptive {
                    batch.ready(remaining, 512)
                } else {
                    remaining.min(32)
                } as u64;
                let began = Instant::now();
                let job = native::Write {
                    scope: 0,
                    key: 0,
                    first,
                    count,
                };
                // Sequential fixture seeding leaves previously touched shards idle.
                // A typed overload is a pre-append refusal and can be retried.
                for attempt in 0..=5 {
                    let result = tenant
                        .transact_with_priority(
                            mutations(job, 384, false),
                            None,
                            WritePriority::Bulk,
                        )
                        .await;
                    if shared
                        && attempt < 5
                        && matches!(&result, Err(relay_core::Error::Overloaded))
                    {
                        match db.checkpoint_native_shard(shard).await {
                            Ok(()) | Err(relay_core::Error::Overloaded) => (),
                            Err(error) => return Err(error.into()),
                        }
                        tokio::time::sleep(Duration::from_millis(25 << attempt)).await;
                    } else {
                        result?;
                        break;
                    }
                }
                batch.observe(began.elapsed());
                first += count;
            }
        }
        if shared {
            db.checkpoint_native_shard(shard).await?;
        }
    }
    Ok(grants)
}

fn copy_tree(source: &Path, target: &Path) -> Result<()> {
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let dest = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            std::fs::create_dir(&dest)?;
            copy_tree(&entry.path(), &dest)?;
        } else {
            std::fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

pub fn run(
    engine: &str,
    shards: usize,
    config: queue::Config,
    writers_per_shard: usize,
    scenario: &str,
) -> Result<Value> {
    ensure!(
        config.batch <= 32,
        "RelayDB accepts at most 32 mutations per transaction"
    );
    let profile = phase83::is_scenario(scenario);
    let profile_start = Instant::now();
    let read_queue = read_queue(profile, profile_start)?;
    let diagnose_reads = read_queue.diagnostic();
    let mut observations = Vec::new();
    if profile {
        observations.push(phase83::before_open());
    }
    sqlite_sync::install()?;
    let root = tempfile::tempdir()?;
    let executor = Arc::new(executor()?);
    let open_live =
        |path: &Path| executor.block_on(open_engine(path, shards, engine == "native", scenario));
    let cache = std::env::var_os("RELAY_BENCH_FIXTURES").map(std::path::PathBuf::from);
    let shared = matches!(scenario, "runtime83-grouped" | "runtime83-global");
    // Exact replay always preserves the original adaptive seed and warm adapter.
    let reusable = cache.as_ref().filter(|_| scenario != "runtime");
    let (db, grants) = if let Some(cache) = reusable {
        let label = if profile {
            phase83::fixture_label(engine, shards, scenario)?
        } else {
            format!("{engine}-{shards}")
        };
        let fixture = cache.join(label);
        if !fixture.exists() {
            let staging = tempfile::tempdir_in(cache)?;
            let dir = staging.path().join("data");
            let db = open_live(&dir)?;
            let tokens = executor.block_on(seed(&db, shards, false, shared))?;
            executor.block_on(db.close())?;
            std::fs::write(
                staging.path().join("tokens.json"),
                serde_json::to_vec(&tokens)?,
            )?;
            std::fs::rename(staging.path(), &fixture)?;
        }
        let tokens = serde_json::from_slice(&std::fs::read(fixture.join("tokens.json"))?)?;
        copy_tree(&fixture.join("data"), root.path())?;
        (open_live(root.path())?, tokens)
    } else {
        let db = open_live(root.path())?;
        let tokens = executor.block_on(seed(&db, shards, !profile, shared))?;
        (db, tokens)
    };
    let db = Arc::new(db);
    let native = engine == "native";
    let varied_payload =
        std::env::var_os("PHASE84_VARIED_PAYLOAD").is_some_and(|value| value == "1");
    let default_text_bytes = if matches!(scenario, "runtime-overflow" | "runtime83-overflow") {
        16 * 1024
    } else {
        384
    };
    let text_bytes = std::env::var("PHASE84_VALUE_BYTES")
        .ok()
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(default_text_bytes);
    ensure!((1..=32 * 1024).contains(&text_bytes));
    let workers = grants
        .into_iter()
        .map(|tokens| {
            let read_tokens = tokens.clone();
            let (read_db, read_rt) = (db.clone(), executor.clone());
            let write = (0..writers_per_shard)
                .map(|_| {
                    let (write_db, write_rt, tokens) =
                        (db.clone(), executor.clone(), tokens.clone());
                    Box::new(move |job: native::Write| {
                        write_rt.block_on(async {
                            let tenant = write_db.authenticate(&tokens[job.scope as usize]).await?;
                            let batch = mutations(job, text_bytes, varied_payload);
                            let payload = batch
                                .iter()
                                .map(|mutation| match mutation {
                                    Mutation::Upsert { document, .. } => {
                                        document.body.to_string().len() as u64
                                    }
                                    _ => unreachable!(),
                                })
                                .sum();
                            tenant
                                .transact_idempotent(format!("request-{}", job.key), batch)
                                .await?;
                            Ok(native::Profile {
                                ns: [0; native::PHASES.len()],
                                payload,
                                allocated_pages: None,
                            })
                        })
                    }) as queue::WriteWorker
                })
                .collect();
            queue::Shard {
                read: Box::new(move |scope, id, sampled| {
                    read_rt.block_on(async {
                        let began = Instant::now();
                        let tenant = read_db
                            .authenticate(&read_tokens[scope as usize])
                            .await
                            .map_err(|error| {
                                read_error(diagnose_reads, queue::ReadStage::Authentication, error)
                            })?;
                        if sampled && native {
                            let auth = began.elapsed();
                            let (doc, t) = tenant
                                .get_native_profiled("notes".into(), record(id))
                                .await
                                .map_err(|error| {
                                    read_error(diagnose_reads, queue::ReadStage::PointRead, error)
                                })?;
                            ensure!(doc.is_some());
                            let k = t.kernel;
                            let ns = |d: Duration| d.as_nanos() as u64;
                            return Ok(Some(json!({
                                "auth":ns(auth),"lease":ns(t.lease),"dispatch":ns(t.dispatch),"decode":ns(t.decode),
                                "reply":ns(t.reply),"kernel_total":ns(k.total),"snapshot":ns(k.snapshot),
                                "release":ns(k.snapshot_release),"checkpoint_overlap":k.checkpoint_overlap,"publication_overlap":k.publication_overlap,"reservation":ns(k.reservation),
                                "cache_lock":ns(k.cache_lock_wait),"cache_lookup":ns(k.cache_lookup),
                                "io":ns(k.file_read_time),"validation":ns(k.page_decode),"internal_search":ns(k.internal_search),
                                "leaf_search":ns(k.leaf_search),"materialization":ns(k.materialize),
                                "cache_hits":k.cache_hits,"dirty_hits":k.dirty_hits,"file_reads":k.file_reads,
                            })));
                        }
                        let doc = tenant
                            .get("notes".into(), record(id))
                            .await
                            .map_err(|error| {
                                read_error(diagnose_reads, queue::ReadStage::PointRead, error)
                            })?;
                        ensure!(doc.is_some());
                        Ok(None)
                    })
                }),
                write,
                counters: None,
            }
        })
        .collect();
    let io = || {
        executor.block_on(async {
            let mut counts = Vec::new();
            if native {
                for id in db.shard_ids() {
                    let (data, log) = db.native_file_io(id).await?;
                    counts.push([
                        data.syncs,
                        log.syncs,
                        data.sync_ns,
                        log.sync_ns,
                        data.write_bytes,
                        log.write_bytes,
                    ]);
                }
            }
            Ok::<_, anyhow::Error>(counts)
        })
    };
    let before_io = io()?;
    let before = db.write_queue_metrics();
    if profile {
        observations.push(executor.block_on(phase83::sample(
            &db,
            native,
            "window_start",
            profile_start,
        ))?);
    }
    let sqlite_before = sqlite_sync::Snapshot::now();
    let run = || queue::run_with_read_queue(workers, config, root.path(), read_queue);
    let mut result = if profile {
        let (result, samples) = phase83::measure(&executor, &db, native, profile_start, run)?;
        observations.extend(samples);
        result
    } else {
        run()?
    };
    result["sqlite_vfs_sync"] = sqlite_sync::Snapshot::now().since(&sqlite_before);
    let deltas = io()?
        .iter()
        .zip(before_io)
        .map(|(end, start)| std::array::from_fn::<_, 6, _>(|i| end[i] - start[i]))
        .collect::<Vec<_>>();
    if native {
        result["native_vfs_per_shard"] = json!({"columns":["data_syncs","wal_syncs","data_sync_ns","wal_sync_ns","data_bytes","wal_bytes"],"deltas":deltas});
    }
    result["native_budget_capacity_reserved_peak"] = json!(db.native_memory_usage());
    result["runtime_queue_metrics_at_window_start"] = json!(&before);
    let groups = db
        .write_queue_metrics()
        .into_iter()
        .zip(before)
        .map(|((id, after), (_, before))| {
            let after =
                serde_json::to_value(after.document_groups).expect("group metrics serialization");
            let before =
                serde_json::to_value(before.document_groups).expect("group metrics serialization");
            let delta = after
                .as_object()
                .expect("metric fields")
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        json!(
                            v.as_u64()
                                .unwrap()
                                .saturating_sub(before[k].as_u64().unwrap())
                        ),
                    )
                })
                .collect::<serde_json::Map<_, _>>();
            json!({"shard":id,"metrics":delta})
        })
        .collect::<Vec<_>>();
    result["scheduler_document_groups"] = json!(groups);
    result["write"]["phase_ns"] = Value::Null;
    result["aggregate_runtime_admission_metrics_including_seed"] = json!(db.write_queue_metrics());
    for shard in result["shard_results"]
        .as_array_mut()
        .expect("shard reports")
    {
        shard["write"]["phase_ns"] = Value::Null;
    }
    result["runtime"] = json!({
        "sqlite_device_barrier_requested": matches!(scenario,"runtime-fullfsync" | "runtime83-fullfsync"),
        "seed_setup":if reusable.is_some() {"independent copy of closed fixed-32-row seeded fixture"} else if profile {"fresh fixed-32-row seeded fixture"} else {"fresh adaptive seed, warm adapter"},
        "engine":engine,"transport":"embedded","reader_workers_per_shard":1,"write_submitters_per_shard":writers_per_shard,
        "authentication":"per request","production_schema":engine=="sqlite","production_cache":engine=="sqlite",
        "note":"Document semantics are matched; caches and adapter implementation differ."
    });
    if profile {
        observations.extend(executor.block_on(phase83::after_drain(&db, native, profile_start))?);
        result["phase83_observations"] = json!(observations);
    }
    let db = Arc::try_unwrap(db).map_err(|_| anyhow::anyhow!("worker retained database"))?;
    executor.block_on(db.close())?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_bulk_never_waits_to_fill() {
        let mut batch = BulkBatch::new();
        assert_eq!(batch.ready(0, 512), 0);
        assert_eq!(batch.ready(1, 512), 1);
        assert_eq!(batch.ready(40, 512), 8);
        for _ in 0..4 {
            batch.observe(Duration::from_millis(1));
        }
        assert_eq!(batch.ready(40, 512), 32);
        assert_eq!(batch.ready(32, 4096), 8);
        batch.observe(Duration::from_millis(10));
        assert_eq!(batch.ready(40, 512), 16);
        for _ in 0..8 {
            batch.observe(Duration::from_millis(10));
        }
        assert_eq!(batch.ready(40, 512), 1);
    }
}
