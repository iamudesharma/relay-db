//! Sustained, paced local mixed workload with independent transport clients.
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use relay_client::{Client, Command, Message};
use relay_core::{
    CheckpointMode, Database, Distance, Document, EventFilter, EventPage, MemoryEntry,
    MemoryRequest, Mutation, Options, Role, WritePriority,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Barrier, oneshot},
    task::JoinSet,
    time::{MissedTickBehavior, timeout},
};

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Default)]
struct Samples {
    micros: Vec<u128>,
    errors: BTreeMap<String, usize>,
    completed: usize,
    records: usize,
}

impl Samples {
    fn push(&mut self, started: Instant, result: Result<usize, Failure>) {
        self.micros.push(started.elapsed().as_micros());
        match result {
            Ok(records) => {
                self.completed += 1;
                self.records += records;
            }
            Err(error) => *self.errors.entry(error.to_string()).or_default() += 1,
        }
    }

    fn report(mut self, seconds: f64) -> Value {
        self.micros.sort_unstable();
        let percentile = |pct: usize| {
            let rank = (self.micros.len() * pct).div_ceil(100usize);
            self.micros.get(rank.saturating_sub(1))
        };
        json!({
            "attempts": self.micros.len(), "successes": self.completed, "records": self.records,
            "successes_per_second": self.completed as f64 / seconds,
            "p50_us": percentile(50), "p95_us": percentile(95), "p99_us": percentile(99),
            "errors": self.errors,
        })
    }
}

async fn paced(
    start: Arc<Barrier>,
    duration: Duration,
    period: Duration,
    mut operation: impl AsyncFnMut(usize) -> Result<usize, Failure>,
) -> Samples {
    start.wait().await;
    let deadline = Instant::now() + duration;
    let mut timer = tokio::time::interval(period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut samples = Samples::default();
    for index in 0.. {
        timer.tick().await;
        if Instant::now() >= deadline {
            break;
        }
        let started = Instant::now();
        samples.push(started, operation(index).await);
    }
    samples
}

fn vector(index: usize) -> Vec<f32> {
    (0..256)
        .map(|dim| ((index * 3 + dim * 7) % 73) as f32 - 36.)
        .collect()
}

fn write(id: String) -> Mutation {
    Mutation::Upsert {
        collection: "notes".into(),
        document: Document {
            id,
            body: json!({"payload": "v".repeat(384)}),
        },
    }
}

async fn command(client: &mut Client, op: Command) -> Result<Value, Failure> {
    client.send("load", op).await?;
    match timeout(Duration::from_secs(5), client.recv()).await?? {
        Message::Response { result, .. } => Ok(result),
        Message::Error { error, .. } => Err(error.code.into()),
        _ => Err("unexpected reply".into()),
    }
}

fn directory_bytes(dir: &Path) -> std::io::Result<u64> {
    let mut bytes = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        match entry.metadata() {
            Ok(meta) if meta.is_dir() => bytes += directory_bytes(&entry.path())?,
            Ok(meta) => bytes += meta.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(bytes)
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tokio::task::LocalSet::new().run_until(run()).await
}

async fn run() -> Result<(), Failure> {
    let seconds: u64 = std::env::args().nth(1).as_deref().unwrap_or("90").parse()?;
    if !(1..=600).contains(&seconds) {
        return Err("duration must be 1 to 600 seconds".into());
    }
    let duration = Duration::from_secs(seconds);
    let directory = tempfile::tempdir()?;
    let mut options = Options::new(directory.path());
    options.initial_shards = 2;
    let db = Arc::new(Database::open(options).await?);
    let (_, realtime_key) = db.provision_tenant("realtime".into()).await?;
    let (_, bulk_key) = db
        .provision_partition("realtime".into(), "other".into(), "bulk".into())
        .await?;
    let read_key = db
        .issue_credential(
            "realtime".into(),
            "default".into(),
            Role::TenantReader,
            Some("notes".into()),
            720,
        )
        .await?
        .api_key;
    // This tenant lands on the same shard as the realtime writer and adds read pressure.
    let (_, search_key) = db.provision_tenant("memory".into()).await?;
    for batch in 0..64 {
        db.authenticate(&search_key)
            .await?
            .memory(MemoryRequest::Upsert {
                collection: "facts".into(),
                entries: (batch * 16..batch * 16 + 16)
                    .map(|i| MemoryEntry {
                        id: format!("entry-{i}"),
                        text: "meeting note".into(),
                        tag: Some(format!("tag-{}", i % 4)),
                        embedding: vector(i),
                    })
                    .collect(),
            })
            .await?;
    }
    for key in [&realtime_key, &bulk_key] {
        db.authenticate(key)
            .await?
            .transact(vec![write("anchor".into())])
            .await?;
    }
    let initial_cursor = db.authenticate(&realtime_key).await?.event_head().await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 64, async {
        let _ = shutdown.await;
    }));

    let start = Arc::new(Barrier::new(7));
    let mut workers = JoinSet::new();
    for (name, key, priority, batch, ms) in [
        (
            "realtime_write",
            realtime_key.clone(),
            WritePriority::Realtime,
            1,
            40,
        ),
        ("bulk_write", bulk_key, WritePriority::Bulk, 8, 80),
    ] {
        let mut client = Client::connect(address, &key).await?;
        let start = start.clone();
        workers.spawn_local(async move {
            let samples = paced(start, duration, Duration::from_millis(ms), async |index| {
                let transaction = Command::Transact {
                    mutations: (0..batch)
                        .map(|offset| write(format!("{:09}", index * batch + offset)))
                        .collect(),
                    idempotency_key: Some(format!("{name}-{index}")),
                    priority,
                };
                let value = command(&mut client, transaction).await?;
                if value.get("committed").and_then(Value::as_bool) != Some(true) {
                    return Err("missing write receipt".into());
                }
                Ok(batch)
            })
            .await;
            (name, samples)
        });
    }

    let mut search = Client::connect(address, &search_key).await?;
    let vector_start = start.clone();
    workers.spawn_local(async move {
        let samples = paced(
            vector_start,
            duration,
            Duration::from_millis(45),
            async |index| {
                let value = command(
                    &mut search,
                    Command::Memory {
                        request: MemoryRequest::Search {
                            collection: "facts".into(),
                            text: Some("meeting note".into()),
                            embedding: Some(vector(index)),
                            tag: Some(format!("tag-{}", index % 4)),
                            distance: Distance::Cosine,
                            limit: 10,
                        },
                    },
                )
                .await?;
                match value.get("hits").and_then(Value::as_array).map(Vec::len) {
                    Some(10) => Ok(10),
                    _ => Err("unexpected vector result count".into()),
                }
            },
        )
        .await;
        ("hybrid_search", samples)
    });

    let mut fanout = Client::connect(address, &read_key).await?;
    let fanout_start = start.clone();
    workers.spawn_local(async move {
        let samples = paced(
            fanout_start,
            duration,
            Duration::from_millis(125),
            async |_| {
                let value = command(
                    &mut fanout,
                    Command::TenantDocuments {
                        partitions: vec!["default".into(), "other".into()],
                        collection: "notes".into(),
                        id: "anchor".into(),
                    },
                )
                .await?;
                match value.as_array() {
                    Some(partitions)
                        if partitions.len() == 2
                            && partitions.iter().all(|item| item["document"].is_object()) =>
                    {
                        Ok(2)
                    }
                    _ => Err("missing fan-out data".into()),
                }
            },
        )
        .await;
        ("fanout_documents", samples)
    });

    let checkpoint_db = db.clone();
    let checkpoint_start = start.clone();
    workers.spawn_local(async move {
        let samples = paced(
            checkpoint_start,
            duration,
            Duration::from_secs(1),
            async |_| {
                let files = checkpoint_db.checkpoint(CheckpointMode::Passive).await?;
                if files.iter().any(|report| report.busy) {
                    return Err("checkpoint busy".into());
                }
                Ok(files.len())
            },
        )
        .await;
        ("passive_checkpoint", samples)
    });

    let reconnect_start = start.clone();
    workers.spawn_local(async move {
        let mut cursor = initial_cursor;
        let mut last_record = None;
        let samples = paced(
            reconnect_start,
            duration,
            Duration::from_millis(250),
            async |_| {
                let mut client = Client::connect(address, &realtime_key).await?;
                let reply = command(
                    &mut client,
                    Command::Replay {
                        after: Some(cursor.clone()),
                        filter: EventFilter::default(),
                        limit: 16,
                    },
                )
                .await?;
                let page: EventPage = serde_json::from_value(reply)?;
                for event in &page.events {
                    let index = event.record_id.parse::<usize>()?;
                    if last_record.map_or(index != 0, |last| index != last + 1) {
                        return Err("replay gap, duplicate, or reordered record".into());
                    }
                    last_record = Some(index);
                }
                cursor = page.cursor;
                Ok(page.events.len())
            },
        )
        .await;
        ("reconnect_replay", samples)
    });

    let started = Instant::now();
    let deadline = started + duration;
    let largest = async {
        let mut bytes = directory_bytes(directory.path())?;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            bytes = bytes.max(directory_bytes(directory.path())?);
            if Instant::now() >= deadline {
                break;
            }
        }
        Ok::<_, std::io::Error>(bytes)
    };
    start.wait().await;
    let peak_bytes = largest.await?;
    let elapsed = started.elapsed().as_secs_f64();
    let mut results = BTreeMap::new();
    let mut errors = 0;
    while let Some(result) = workers.join_next().await {
        let (name, samples) = result?;
        errors += samples.errors.values().sum::<usize>();
        results.insert(name, samples.report(elapsed));
    }
    stop.send(()).map_err(|_| "server already stopped")?;
    server.await??;
    let queues = db.write_queue_metrics();
    Arc::into_inner(db)
        .ok_or("database still in use")?
        .close()
        .await?;
    println!(
        "{}",
        json!({
            "duration_seconds": elapsed, "operations": results, "write_queues": queues, "errors": errors,
            "sampled_peak_data_bytes": peak_bytes, "closed_data_bytes": directory_bytes(directory.path())?,
        })
    );
    if errors != 0 {
        return Err("mixed workload reported errors".into());
    }
    Ok(())
}
