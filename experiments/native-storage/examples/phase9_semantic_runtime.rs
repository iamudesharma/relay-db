//! Matched authenticated graph, document and durable replay control.
//! Usage: phase9_semantic_runtime <sqlite-production|sqlite-device|native-compact> <seconds> [rate] [seed]
#[allow(dead_code)]
#[path = "storage_lab/io.rs"]
mod io;
#[allow(dead_code)]
#[path = "storage_lab/native.rs"]
mod native;
#[allow(dead_code)]
#[path = "storage_lab/phase83.rs"]
mod phase83;
#[allow(dead_code)]
#[path = "storage_lab/queue.rs"]
mod queue;
#[path = "storage_lab/sqlite_sync.rs"]
mod sqlite_sync;

use anyhow::{Context, Result, ensure};
use relay_core::{
    Database, Direction, Document, Edge, EventFilter, Fact, GraphCandidates, GraphData,
    GraphLimits, GraphOperation, GraphQuery, GraphStep, ModelMutation, Mutation, NativeDurability,
    Node, Options, Role, StreamCursor, Tenant,
};
use relay_storage_native::CheckpointSchedule;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};

const SHARDS: usize = 4;
const ITEMS: u64 = 32;
const BATCH: u64 = 32;
const WRITERS: usize = 4;
const COLLECTION: &str = "inventory";
const REPLAY_LIMIT: u32 = 96;
const READ_CLASSES: [&str; 4] = ["document", "outgoing", "property", "replay"];
type ServiceHistograms = [Mutex<relay_core::LatencyHistogram>; 4];

struct Args {
    profile: String,
    seconds: u64,
    rate: u64,
    seed: u64,
}
impl Args {
    fn parse() -> Result<Self> {
        let mut args = std::env::args().skip(1);
        let profile = args
            .next()
            .context("expected sqlite-production, sqlite-device or native-compact")?;
        ensure!(
            matches!(
                profile.as_str(),
                "sqlite-production" | "sqlite-device" | "native-compact"
            ),
            "unknown profile"
        );
        let seconds = args
            .next()
            .context("expected duration in seconds")?
            .parse()?;
        let rate = args.next().as_deref().unwrap_or("1300").parse()?;
        let seed = args.next().as_deref().unwrap_or("7204").parse()?;
        ensure!(
            args.next().is_none() && (1..=7200).contains(&seconds) && (1..=10000).contains(&rate),
            "invalid arguments"
        );
        Ok(Self {
            profile,
            seconds,
            rate,
            seed,
        })
    }
    fn options(&self, path: &Path) -> Options {
        let mut o = Options::new(path);
        o.initial_shards = SHARDS as u32;
        o.readers_per_shard = 1;
        o.sqlite_fullfsync = self.profile == "sqlite-device";
        o.native_storage = self.profile == "native-compact";
        if o.native_storage {
            o.native_compact_events = true;
            o.native_durability = NativeDurability::Global;
            o.native_shared_wal.prepare_wal_envelopes = true;
            o.native_shared_wal.compact_wal = true;
            o.native_shared_wal.adaptive_groups = false;
            o.native_shared_wal.group_delay = Duration::from_millis(1);
            o.native_shared_wal.segment_bytes = 64 << 20;
            o.native_config.cache_pages = 1024;
            o.native_config.dirty_cache_pages = 1024;
            o.native_config.checkpoint_bytes = 48 << 20;
            o.native_config.checkpoint_schedule = CheckpointSchedule::foreground_aware(0);
            o.native_config.checkpoint_schedule.coalesce_dirty = true;
            o.native_config.checkpoint_schedule.background_sync = true;
        }
        o
    }
}

fn fact(epoch: u64) -> Fact {
    Fact {
        valid_from: 0,
        valid_until: None,
        evidence: format!("application-event-{epoch}"),
        inferred: false,
    }
}
fn node(kind: &str, i: u64, epoch: u64) -> ModelMutation {
    let id = format!("{kind}-{i}");
    ModelMutation::PutNode {
        node: Node {
            id: id.clone(),
            properties: json!({"sku":id,"stock_class":epoch%3}),
            fact: fact(epoch),
        },
        labels: vec![kind.into()],
    }
}
fn edge(i: u64, epoch: u64) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: format!("choice-{i}"),
            from: format!("account-{i}"),
            to: format!("product-{}", (i + epoch % ITEMS) % ITEMS),
            relationship: "INTERESTED_IN".into(),
            fact: fact(epoch),
        },
        properties: json!({"origin":"purchase-history"}),
        confidence: None,
    }
}
fn document(i: u64, epoch: u64) -> ModelMutation {
    ModelMutation::Document(Mutation::Upsert {
        collection: COLLECTION.into(),
        document: Document {
            id: format!("document-{i}"),
            body: json!({"sku":i,"epoch":epoch,"topic":epoch.to_string(),"text":"inventory-note ".repeat(25)}),
        },
    })
}
fn transaction(job: native::Write) -> Vec<ModelMutation> {
    let i = job.first % ITEMS;
    let mut ops = (0..job.count - 2)
        .map(|n| document((n + i) % ITEMS, job.key))
        .collect::<Vec<_>>();
    ops.push(node("product", i, job.key));
    ops.push(edge(i, job.key));
    ops
}

#[derive(Clone, Default)]
struct Reference {
    document: [u64; ITEMS as usize],
    product: [u64; ITEMS as usize],
    edge: [u64; ITEMS as usize],
}
struct Replay {
    reference: Reference,
    cursor: StreamCursor,
    events: u64,
}
struct Scope {
    name: String,
    partition: String,
    reader: String,
    writer: String,
    replay: Mutex<Replay>,
    commits: AtomicU64,
    retries: AtomicU64,
    ops: [AtomicU64; 4],
    overload_results: [AtomicU64; 2],
    graph_rejections: Mutex<std::collections::BTreeMap<relay_core::GraphOverloadReason, [u64; 4]>>,
    rejection_samples: Mutex<Vec<Value>>,
}

async fn seed(db: &Database, native: bool) -> Result<Vec<Vec<Arc<Scope>>>> {
    let mut grants = (0..SHARDS).map(|_| Vec::new()).collect::<Vec<_>>();
    let mut tenants = Vec::new();
    for round in 0..native::PARTITIONS / 2 {
        for (index, rows) in grants.iter_mut().enumerate() {
            let name = format!("customer-{round}-{index}");
            let (shard, _) = db.provision_tenant(name.clone()).await?;
            ensure!(
                shard as usize == index + 1,
                "unexpected catalog tenant placement"
            );
            tenants.push(name.clone());
            rows.push((name, relay_core::DEFAULT_PARTITION.to_owned()));
        }
    }
    for (n, name) in tenants.into_iter().enumerate() {
        let index = n % SHARDS;
        let (shard, _) = db
            .provision_partition(name.clone(), "orders".into(), "buyer".into())
            .await?;
        ensure!(
            shard as usize == index + 1,
            "unexpected catalog partition placement"
        );
        let position = (n / SHARDS) * 2 + 1;
        grants[index].insert(position, (name, "orders".into()));
    }
    let mut scopes = Vec::new();
    for (index, rows) in grants.into_iter().enumerate() {
        let mut shard = Vec::new();
        for (name, partition) in rows {
            let credential = |role| {
                db.issue_credential(
                    name.clone(),
                    partition.clone(),
                    role,
                    Some(COLLECTION.into()),
                    24 * 3600,
                )
            };
            let writer = credential(Role::Writer).await?.api_key;
            let reader = credential(Role::Reader).await?.api_key;
            let tenant = db.authenticate(&writer).await?;
            for (start, len) in [(0, 16), (16, 16)] {
                let ids = start..start + len;
                let nodes = ids
                    .clone()
                    .flat_map(|i| [node("account", i, 0), node("product", i, 0)])
                    .collect();
                tenant
                    .model_transact(COLLECTION.into(), nodes, None)
                    .await?;
                let links = ids.flat_map(|i| [edge(i, 0), document(i, 0)]).collect();
                tenant
                    .model_transact(COLLECTION.into(), links, None)
                    .await?;
            }
            let cursor = tenant.event_head().await?;
            shard.push(Arc::new(Scope {
                name,
                partition,
                reader,
                writer,
                replay: Mutex::new(Replay {
                    cursor,
                    events: 0,
                    reference: Reference::default(),
                }),
                commits: AtomicU64::new(0),
                retries: AtomicU64::new(0),
                ops: Default::default(),
                overload_results: Default::default(),
                graph_rejections: Default::default(),
                rejection_samples: Default::default(),
            }));
        }
        if native {
            db.checkpoint_native_shard(index as u32 + 1).await?;
        }
        scopes.push(shard);
    }
    Ok(scopes)
}

fn query(operation: GraphOperation) -> GraphQuery {
    GraphQuery {
        valid_at: 1,
        recorded_at: None,
        limits: GraphLimits {
            max_depth: 1,
            max_nodes: 8,
            max_edges: 8,
            max_intermediate: 24,
            max_result_bytes: 8 << 10,
            max_memory_bytes: 128 << 10,
            timeout_ms: 250,
        },
        operation,
    }
}

async fn replay(tenant: &Tenant<'_>, scope: &Scope) -> Result<bool> {
    let (cursor, mut reference) = {
        let state = scope.replay.lock().expect("replay cursor");
        (state.cursor.clone(), state.reference.clone())
    };
    let page = tenant
        .read_events(
            Some(cursor.clone()),
            EventFilter {
                collection: Some(COLLECTION.into()),
                ..Default::default()
            },
            REPLAY_LIMIT,
        )
        .await?;
    ensure!(
        page.events.len().is_multiple_of(BATCH as usize),
        "incomplete transaction in event stream"
    );
    let mut sequence = cursor.sequence;
    for batch in page.events.chunks_exact(BATCH as usize) {
        let epoch = batch[0]
            .topic
            .as_deref()
            .context("first document lacks event epoch")?
            .parse::<u64>()?;
        for (i, e) in batch.iter().enumerate() {
            let prefix = match i {
                30 => "product-",
                31 => "choice-",
                _ => "document-",
            };
            ensure!(
                e.collection == COLLECTION
                    && e.tenant_id == scope.name
                    && e.partition_id == scope.partition
                    && e.shard_id == tenant.shard_id()
                    && e.sequence > sequence
                    && e.transaction_id == batch[0].transaction_id
                    && e.operation == "upsert"
                    && e.record_id.starts_with(prefix),
                "unexpected durable replay contents"
            );
            let slot = e
                .record_id
                .strip_prefix(prefix)
                .context("unknown event namespace")?
                .parse::<usize>()?;
            ensure!(slot < ITEMS as usize, "event ID outside fixture");
            match i {
                30 => reference.product[slot] = epoch,
                31 => reference.edge[slot] = epoch,
                _ => {
                    ensure!(
                        e.topic == batch[0].topic,
                        "document belongs to another logical write"
                    );
                    reference.document[slot] = epoch;
                }
            }
            sequence = e.sequence;
        }
    }
    ensure!(
        sequence == page.cursor.sequence,
        "replay cursor skipped an event"
    );
    let mut saved = scope.replay.lock().expect("replay cursor");
    saved.events += page.events.len() as u64;
    saved.cursor = page.cursor;
    saved.reference = reference;
    Ok(page.has_more)
}

async fn product_by_sku(tenant: &Tenant<'_>, i: u64) -> Result<Node> {
    let id = format!("product-{i}");
    let result = tenant
        .graph_query_detailed(
            COLLECTION.into(),
            query(GraphOperation::FindNodes {
                candidates: GraphCandidates::Property {
                    name: "sku".into(),
                    value: json!(id),
                },
                filter: Default::default(),
                limit: 2,
            }),
        )
        .await?;
    let GraphData::Nodes { mut nodes } = result.data else {
        anyhow::bail!("wrong property result")
    };
    ensure!(nodes.len() == 1, "expected one indexed product");
    let product = nodes.pop().unwrap();
    ensure!(
        product.node.id == id
            && product.tenant_id == tenant.id()
            && product.partition_id == tenant.partition_id(),
        "incorrect scoped product"
    );
    Ok(product.node)
}

async fn outgoing_choice(tenant: &Tenant<'_>, i: u64) -> Result<Edge> {
    let result = tenant
        .graph_query_detailed(
            COLLECTION.into(),
            query(GraphOperation::Neighbors {
                start: format!("account-{i}"),
                step: GraphStep {
                    direction: Direction::Outgoing,
                    relationship: Some("INTERESTED_IN".into()),
                    target: Default::default(),
                    edge_properties: Default::default(),
                },
                limit: 2,
            }),
        )
        .await?;
    let GraphData::Paths { mut paths } = result.data else {
        anyhow::bail!("wrong adjacency result")
    };
    ensure!(paths.len() == 1, "expected one outgoing choice");
    let mut path = paths.pop().unwrap();
    ensure!(
        path.edges.len() == 1 && path.nodes.len() == 2,
        "incorrect path length"
    );
    let choice = path.edges.pop().unwrap().edge;
    ensure!(
        choice.id == format!("choice-{i}") && path.nodes[1] == choice.to,
        "wrong edge or endpoint"
    );
    Ok(choice)
}

async fn read(db: &Database, scope: &Scope, id: u64) -> Result<()> {
    let tenant = db.authenticate(&scope.reader).await?;
    let family = (id % 4) as usize;
    let i = (id / 4) % ITEMS;
    match family {
        0 => {
            let primary = tenant
                .get(COLLECTION.into(), format!("document-{i}"))
                .await?
                .context("missing document")?;
            ensure!(primary.body["sku"] == i, "incorrect document");
        }
        1 => {
            outgoing_choice(&tenant, i).await?;
        }
        2 => {
            product_by_sku(&tenant, i).await?;
        }
        _ => {
            replay(&tenant, scope).await?;
        }
    }
    scope.ops[family].fetch_add(1, Relaxed);
    Ok(())
}

async fn write(db: &Database, scope: &Scope, job: native::Write) -> Result<native::Profile> {
    let tenant = db.authenticate(&scope.writer).await?;
    let key = format!("event-{}", job.key);
    let ops = transaction(job);
    let payload = serde_json::to_vec(&ops)?.len() as u64;
    ensure!(
        tenant
            .model_transact(COLLECTION.into(), ops, Some(key.clone()))
            .await?
            .committed,
        "missing receipt"
    );
    scope.commits.fetch_add(1, Relaxed);
    if (job.key / 5).is_multiple_of(16) {
        ensure!(
            tenant
                .model_transact(COLLECTION.into(), transaction(job), Some(key))
                .await?
                .committed,
            "idempotent retry failed"
        );
        scope.retries.fetch_add(1, Relaxed);
    }
    Ok(native::Profile {
        ns: [0; native::PHASES.len()],
        payload,
        allocated_pages: None,
    })
}

async fn verify_recovered_state(tenant: &Tenant<'_>, scope: &Scope) -> Result<()> {
    let expected = scope
        .replay
        .lock()
        .expect("replay cursor")
        .reference
        .clone();
    for i in 0..ITEMS as usize {
        let doc = tenant
            .get(COLLECTION.into(), format!("document-{i}"))
            .await?
            .context("missing restored document")?;
        ensure!(
            doc.body["epoch"] == expected.document[i] && doc.body["sku"] == i,
            "document differs from committed event stream"
        );
        let product = product_by_sku(tenant, i as u64).await?;
        ensure!(
            product.fact == fact(expected.product[i])
                && product.properties["stock_class"] == expected.product[i] % 3,
            "recovered product/property index differs from durable events"
        );
        let choice = outgoing_choice(tenant, i as u64).await?;
        let target = format!("product-{}", (i as u64 + expected.edge[i] % ITEMS) % ITEMS);
        ensure!(
            choice.to == target && choice.fact == fact(expected.edge[i]),
            "recovered edge/adjacency differs from durable events"
        );
    }
    Ok(())
}

fn workers(
    db: &Arc<Database>,
    runtime: &Arc<Runtime>,
    scopes: &[Vec<Arc<Scope>>],
    service: &Arc<ServiceHistograms>,
) -> Vec<queue::Shard> {
    scopes
        .iter()
        .map(|shard| {
            let (rt, db_read, readers) = (runtime.clone(), db.clone(), shard.clone());
            let histograms = service.clone();
            let read = Box::new(move |scope: u64, id: u64, sampled: bool| {
                let began = Instant::now();
                let s = &readers[scope as usize];
                let result = rt.block_on(read(&db_read, s, id));
                let error = result.as_ref().err().and_then(|e| e.downcast_ref::<relay_core::Error>());
                if let Some(relay_core::Error::GraphOverload(reason)) = error {
                    let family = (id % 4) as usize;
                    s.graph_rejections.lock().expect("rejection counters").entry(*reason).or_default()[family] += 1;
                    let mut samples = s.rejection_samples.lock().expect("rejection samples");
                    if samples.len() < 32 {
                        samples.push(json!({"unix_ms":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis(),
                            "class":READ_CLASSES[family],"reason":reason,"service_us":began.elapsed().as_micros()}));
                    }
                }
                if matches!(error, Some(relay_core::Error::Overloaded | relay_core::Error::GraphOverload(_))) {
                    s.overload_results[0].fetch_add(1, Relaxed);
                }
                result?;
                let index = (id % 4) as usize;
                let elapsed = began.elapsed();
                histograms[index]
                    .lock()
                    .expect("read service histogram")
                    .record(elapsed);
                let kind = READ_CLASSES[index];
                Ok(sampled.then(|| json!({"operation":kind})))
            }) as queue::ReadWorker;
            let write = (0..WRITERS)
                .map(|_| {
                    let (rt, db, rows) = (runtime.clone(), db.clone(), shard.clone());
                    Box::new(move |job: native::Write| {
                        let scope = &rows[job.scope as usize];
                        let result = rt.block_on(write(&db, scope, job));
                        if matches!(
                            result
                                .as_ref()
                                .err()
                                .and_then(|e| e.downcast_ref::<relay_core::Error>()),
                            Some(relay_core::Error::Overloaded)
                        ) {
                            scope.overload_results[1].fetch_add(1, Relaxed);
                        }
                        result
                    }) as queue::WriteWorker
                })
                .collect();
            queue::Shard {
                read,
                write,
                counters: None,
            }
        })
        .collect()
}

fn fingerprint() -> Result<String> {
    let mut binary = std::fs::File::open(std::env::current_exe()?)?;
    let mut digest = Sha256::new();
    let mut block = [0u8; 32768];
    loop {
        let n = binary.read(&mut block)?;
        if n == 0 {
            break;
        }
        digest.update(&block[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn main() -> Result<()> {
    let args = Args::parse()?;
    let dir = tempfile::tempdir()?;
    let options = args.options(dir.path());
    let native = options.native_storage;
    let config = queue::Config {
        seconds: args.seconds,
        millis: 0,
        rate: args.rate,
        read_pct: 80,
        pattern: "uniform",
        batch: BATCH,
        seed: args.seed,
    };
    println!(
        "{}",
        json!({"type":"phase9_semantic_configuration","profile":args.profile,"binary_sha256":fingerprint()?,
        "requested_seconds":args.seconds,"offered_requests_s":args.rate,"seed":args.seed,"shards":SHARDS,
        "partitions_per_shard":native::PARTITIONS,"items_per_scope":ITEMS,"read_percent":config.read_pct,
        "read_queue_slots":64,"write_queue_slots":32,"writers_per_shard":WRITERS,"reader_workers_per_shard":1,
        "mutations_per_commit":[30,1,1],"mutation_classes":["document","indexed_node","directed_edge"],
        "read_classes":["document","outgoing","property","replay"],"graph_timeout_ms":250,"measurement":"scheduled arrival to completion, including authentication and queued work",
        "deadline":"arrivals generated after window end expire. Accepted writes finish with a definitive outcome. Latency includes final drain.",
        "memory":"same bounded harness and runtime queues and graph execution limits. SQLite uses runtime pager settings. Native uses global memory reservations.",
        "durability":{"sqlite_fullfsync_requested":options.sqlite_fullfsync,"native_global_compact":native,"native_dwell_us":native.then_some(1000),
            "native_segment_mib":native.then_some(64),"native_checkpoint_mib":native.then_some(48),"native_cache_dirty_pages_each":native.then_some(1024)}})
    );
    sqlite_sync::install()?;
    let rt = Arc::new(
        Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?,
    );
    let db = Arc::new(rt.block_on(Database::open_with_idle_unload(options.clone(), None))?);
    let scopes = rt.block_on(seed(&db, native))?;
    let service = Arc::new(ServiceHistograms::default());
    let workers = workers(&db, &rt, &scopes, &service);
    let origin = Instant::now();
    let origin_unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64;
    let before = rt.block_on(phase83::sample(&db, native, "start", origin))?;
    let sync = sqlite_sync::Snapshot::now();
    let (mut workload, samples) = phase83::measure(&rt, &db, native, origin, || {
        queue::run_with_read_queue(
            workers,
            config,
            dir.path(),
            queue::ReadQueue::new(64, Some(origin))?,
        )
    })?;
    let sqlite = sqlite_sync::Snapshot::now().since(&sync);
    let after = rt.block_on(phase83::sample(&db, native, "drained", origin))?;
    workload["write"]["phase_ns"] = Value::Null;
    let service_metrics = READ_CLASSES
        .iter()
        .zip(service.iter())
        .map(|(kind, histogram)| {
            let h = histogram.lock().expect("read service metrics");
            let values = json!({
                "completed":h.samples(),
                "p50_us":h.percentile_upper_us(50),
                "p95_us":h.percentile_upper_us(95),
                "p99_us":h.percentile_upper_us(99),
            });
            ((*kind).into(), values)
        })
        .collect::<serde_json::Map<String, Value>>();
    let occupancy = if native {
        let stats = |s: &Value, k: &str| {
            s["domains"][0]["stats"][k]
                .as_u64()
                .context("missing native coordinator statistic")
        };
        let delta = |k| Ok::<u64, anyhow::Error>(stats(&after, k)? - stats(&before, k)?);
        let ns = (after["elapsed_ms"].as_u64().unwrap() - before["elapsed_ms"].as_u64().unwrap())
            .max(1)
            * 1_000_000;
        let data_bytes = after["shards"]
            .as_array()
            .unwrap()
            .iter()
            .zip(before["shards"].as_array().unwrap())
            .map(|(a, b)| {
                a["data"]["write_bytes"].as_u64().unwrap()
                    - b["data"]["write_bytes"].as_u64().unwrap()
            })
            .sum::<u64>();
        Some(json!({
            "interval_ns":ns,
            "sync_occupancy":delta("sync_ns")? as f64/ns as f64,
            "serialized_occupancy":delta("coordinator_busy_ns")? as f64/ns as f64,
            "barriers":delta("barriers")?,
            "transactions":delta("logical_transactions")?,
            "data_file_write_bytes":data_bytes,
            "physical_wal_bytes":delta("appended_bytes")?,
            "segment_syncs":delta("segment_file_syncs")?,
            "manifest_syncs":delta("manifest_file_syncs")?,
            "directory_syncs":delta("directory_syncs")?,
        }))
    } else {
        None
    };
    println!(
        "{}",
        json!({"type":"phase9_semantic_window","profile":args.profile,"result":workload,"sqlite_vfs":sqlite,
        "observation_origin_unix_ms":origin_unix_ms,"coordinator":occupancy,"service_by_read_operation":service_metrics,"native_runtime_sample_start":before,"rolling_samples":samples,"native_runtime_sample_end":after})
    );
    let db = Arc::try_unwrap(db).map_err(|_| anyhow::anyhow!("workload retained database"))?;
    rt.block_on(db.close())?;
    let db = rt.block_on(Database::open_with_idle_unload(options, None))?;
    let mut checks = Vec::new();
    let mut matched = true;
    for scope in scopes.iter().flatten() {
        let tenant = rt.block_on(db.authenticate(&scope.reader))?;
        let live = scope.replay.lock().expect("cursor").events;
        let recovery = rt.block_on(async {
            while replay(&tenant, scope).await? {}
            verify_recovered_state(&tenant, scope).await
        });
        let events = scope.replay.lock().expect("cursor").events;
        let commits = scope.commits.load(Relaxed);
        matched &= recovery.is_ok() && events == BATCH * commits;
        checks.push(json!({"tenant":scope.name,"partition":scope.partition,"commits":commits,"retries":scope.retries.load(Relaxed),
            "completed_reads_document_outgoing_property_replay":scope.ops.each_ref().map(|n|n.load(Relaxed)),
            "runtime_overload_read_write":scope.overload_results.each_ref().map(|n|n.load(Relaxed)),
            "graph_rejections_document_outgoing_property_replay":*scope.graph_rejections.lock().expect("rejection counters"),
            "first_32_rejections":*scope.rejection_samples.lock().expect("rejection samples"),
            "live_replayed_events":live,"replayed_after_reopen":events-live,"replay_error":recovery.err().map(|e|e.to_string())}));
    }
    rt.block_on(db.close())?;
    let exercised = READ_CLASSES.iter().all(|name| {
        service_metrics[*name]["completed"]
            .as_u64()
            .is_some_and(|n| n > 0)
    }) && checks
        .iter()
        .any(|row| row["retries"].as_u64().is_some_and(|n| n > 0))
        && checks
            .iter()
            .any(|row| row["live_replayed_events"].as_u64().is_some_and(|n| n > 0));
    let passed_arrivals = ["read", "write"]
        .iter()
        .all(|lane| workload[lane]["offered"] == workload[lane]["completed"]);
    let fraction = workload["write"]["completed"]
        .as_u64()
        .filter(|&n| n > 0)
        .map(|n| {
            1. - workload["write"]["completed_at_or_above_50ms"]
                .as_u64()
                .unwrap() as f64
                / n as f64
        });
    println!(
        "{}",
        json!({"type":"phase9_semantic_checks","profile":args.profile,"all_offered_succeeded":passed_arrivals,
        "all_acknowledged_events_accounted":matched,"all_semantic_operations_exercised":exercised,"recovered_state_compared_with_event_stream":matched,"write_fraction_below_50ms":fraction,"operations_by_scope":checks,
        "read_p99_below_3ms":workload["read"]["scheduled_to_completion"]["p99_us"].as_f64().is_some_and(|x|x<3000.),
        "write_p99_below_50ms":workload["write"]["scheduled_to_completion"]["p99_us"].as_f64().is_some_and(|x|x<50000.)})
    );
    ensure!(
        matched,
        "durable replay reconciliation failed, see captured scope details"
    );
    Ok(())
}
