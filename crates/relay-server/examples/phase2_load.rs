use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use relay_client::{Client, Command, Message};
use relay_core::{
    Database, Document, EventFilter, LatencyHistogram, Mutation, Options, WritePriority,
};
use relay_server::ServerMetrics;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Barrier, oneshot},
    task::JoinSet,
    time::{MissedTickBehavior, timeout},
};

const TENANTS: usize = 4;
const WRITES_PER_TENANT: usize = 128;
const TICK: Duration = Duration::from_millis(20);
const PAYLOAD_BYTES: usize = 512;

fn percentiles(histogram: &LatencyHistogram) -> Value {
    json!({ "samples": histogram.samples(), "p50_us": histogram.percentile_upper_us(50),
           "p95_us": histogram.percentile_upper_us(95), "p99_us": histogram.percentile_upper_us(99) })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let mut options = Options::new(directory.path());
    options.initial_shards = 2;
    let db = Arc::new(Database::open(options).await?);
    let mut credentials = Vec::new();
    for tenant in 0..TENANTS {
        credentials.push(db.provision_tenant(format!("load-{tenant}")).await?.1);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let metrics = ServerMetrics::default();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve_with_metrics(
        listener,
        db.clone(),
        64,
        metrics.clone(),
        async {
            let _ = shutdown.await;
        },
    ));

    let start_writers = Arc::new(Barrier::new(TENANTS + 1));
    let mut readers = JoinSet::new();
    let mut writers = JoinSet::new();
    let mut sent_readers = Vec::new();
    for key in credentials {
        let mut reader = Client::connect(address, &key).await?;
        reader
            .send(
                "sub",
                Command::Subscribe {
                    after: None,
                    filter: EventFilter::default(),
                },
            )
            .await?;
        if !matches!(
            timeout(Duration::from_secs(5), reader.recv()).await??,
            Message::Response { .. }
        ) {
            return Err("subscription was rejected".into());
        }
        let (drained, done) = oneshot::channel();
        sent_readers.push(done);
        readers.spawn(async move {
            let mut delivered = 0;
            let mut last_sequence = 0;
            while delivered < WRITES_PER_TENANT {
                match reader.recv().await? {
                    Message::Events { page, .. } => {
                        for event in page.events {
                            if event.sequence <= last_sequence
                                || event.record_id != format!("m-{delivered:03}")
                            {
                                return Err("out of order or missing event".into());
                            }
                            delivered += 1;
                            last_sequence = event.sequence;
                        }
                    }
                    _ => return Err("unexpected subscription message".into()),
                }
            }
            let _ = drained.send(());
            Ok::<usize, Box<dyn std::error::Error + Send + Sync>>(delivered)
        });
        let mut writer = Client::connect(address, &key).await?;
        let start = start_writers.clone();
        writers.spawn(async move {
            start.wait().await;
            let mut clock = tokio::time::interval(TICK);
            clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
            let mut errors = 0;
            let text = "x".repeat(PAYLOAD_BYTES);
            for index in 0..WRITES_PER_TENANT {
                clock.tick().await;
                let id = format!("m-{index:03}");
                writer
                    .send(
                        id.clone(),
                        Command::Transact {
                            mutations: vec![Mutation::Insert {
                                collection: "messages".into(),
                                document: Document {
                                    id: id.clone(),
                                    body: json!({ "text": text }),
                                },
                            }],
                            idempotency_key: Some(id),
                            priority: if index % 4 == 0 {
                                WritePriority::Bulk
                            } else {
                                WritePriority::Realtime
                            },
                        },
                    )
                    .await?;
                if !matches!(writer.recv().await?, Message::Response { .. }) {
                    errors += 1;
                }
            }
            Ok::<usize, Box<dyn std::error::Error + Send + Sync>>(errors)
        });
    }

    let started = Instant::now();
    start_writers.wait().await;
    let (errors, delivered) = timeout(Duration::from_secs(30), async {
        let mut errors = 0;
        let mut delivered = 0;
        while let Some(writer) = writers.join_next().await {
            errors += writer
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
        }
        if errors == 0 {
            for done in sent_readers {
                done.await.map_err(|error| error.to_string())?;
            }
            while let Some(reader) = readers.join_next().await {
                delivered += reader
                    .map_err(|error| error.to_string())?
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok::<_, String>((errors, delivered))
    })
    .await??;
    let elapsed = started.elapsed().as_secs_f64();
    stop.send(()).map_err(|_| "server already stopped")?;
    server.await??;
    let queues: Vec<_> = db
        .write_queue_metrics()
        .into_iter()
        .map(|(id, metrics)| {
            json!({ "shard": id, "admitted": metrics.admitted, "rejected": metrics.rejected,
               "queue_wait": percentiles(&metrics.wait) })
        })
        .collect();
    let delivery = metrics.delivery_age();
    println!(
        "{}",
        json!({
            "tenants": TENANTS, "writers": TENANTS, "subscribers": TENANTS,
            "transactions_per_tenant": WRITES_PER_TENANT, "text_bytes": PAYLOAD_BYTES,
            "offered_interval_ms": TICK.as_millis(), "offered_transactions": TENANTS * WRITES_PER_TENANT,
            "seconds": elapsed, "failures": errors, "events": delivered, "events_per_second": delivered as f64 / elapsed,
            "queue": queues, "event_time_to_socket_send": percentiles(&delivery)
        })
    );
    Arc::try_unwrap(db)
        .map_err(|_| "database still in use")?
        .close()
        .await?;
    if delivered != TENANTS * WRITES_PER_TENANT
        || errors != 0
        || delivery.samples() != delivered as u64
    {
        return Err("load correctness or metrics check failed".into());
    }
    Ok(())
}
