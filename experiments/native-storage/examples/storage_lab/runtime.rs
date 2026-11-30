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

use crate::{native, queue};

pub fn executor() -> Result<Runtime> {
    Ok(Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?)
}

pub async fn open(path: &Path, shards: usize) -> Result<Database> {
    open_engine(path, shards, false).await
}

async fn open_engine(path: &Path, shards: usize, native: bool) -> Result<Database> {
    let mut options = Options::new(path);
    options.initial_shards = shards.try_into()?;
    options.readers_per_shard = 1;
    options.native_storage = native;
    Ok(Database::open_with_idle_unload(options, None).await?)
}

fn record(id: u64) -> String {
    format!("record-{id:04}")
}

fn mutations(job: native::Write) -> Vec<Mutation> {
    (0..job.count)
        .map(|offset| {
            let id = (job.first + offset) % native::ROWS;
            Mutation::Upsert {
                collection: "notes".into(),
                document: Document {
                    id: record(id),
                    body: json!({"index":id,"label":(id+job.key)%4,"text":"p".repeat(384)}),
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

pub fn run(
    engine: &str,
    shards: usize,
    config: queue::Config,
    writers_per_shard: usize,
) -> Result<Value> {
    ensure!(
        config.batch <= 32,
        "RelayDB accepts at most 32 mutations per transaction"
    );
    let root = tempfile::tempdir()?;
    let executor = Arc::new(executor()?);
    let db = Arc::new(if engine == "native" {
        executor.block_on(open_engine(root.path(), shards, true))?
    } else {
        executor.block_on(open(root.path(), shards))?
    });
    let grants = executor.block_on(async {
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
        for keys in &mut grants {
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
                    let count = batch.ready((native::ROWS - first) as usize, 512) as u64;
                    let began = Instant::now();
                    tenant
                        .transact_with_priority(
                            mutations(native::Write {
                                scope: 0,
                                key: 0,
                                first,
                                count,
                            }),
                            None,
                            WritePriority::Bulk,
                        )
                        .await?;
                    batch.observe(began.elapsed());
                    first += count;
                }
            }
        }
        Ok::<_, anyhow::Error>(grants)
    })?;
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
                            let batch = mutations(job);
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
                read: Box::new(move |scope, id| {
                    read_rt.block_on(async {
                        let tenant = read_db.authenticate(&read_tokens[scope as usize]).await?;
                        ensure!(tenant.get("notes".into(), record(id)).await?.is_some());
                        Ok(())
                    })
                }),
                write,
                counters: None,
            }
        })
        .collect();
    let before = db.write_queue_metrics();
    let mut result = queue::run(workers, config, root.path())?;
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
        "engine":engine,"transport":"embedded","reader_workers_per_shard":1,"write_submitters_per_shard":writers_per_shard,
        "authentication":"per request","production_schema":engine=="sqlite","production_cache":engine=="sqlite",
        "note":"Document semantics are matched; caches and adapter implementation differ."
    });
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
