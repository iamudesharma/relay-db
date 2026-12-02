//! Synthetic client lifecycles over embedded database APIs.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use relay_core::{
    Database, Document, EventFilter, Mutation, Options, VoiceAction, VoiceResult, VoiceTurn,
};
use serde_json::{Value, json};
use tokio::{
    sync::{Barrier, Semaphore},
    task::JoinSet,
    time::timeout,
};

const SHARDS: usize = 8;
const PER_SHARD: usize = 2;
const STEPS: [&str; 9] = [
    "authenticate_and_open",
    "partial_and_fanout",
    "final_transcript",
    "history",
    "advance_and_interrupt",
    "context",
    "durable_commit_delivery",
    "checkpoint",
    "reconnect_replay",
];

async fn session(
    db: &Database,
    token: &str,
    id: String,
    times: &mut [u64; STEPS.len()],
) -> Result<()> {
    let mut began = Instant::now();
    let tenant = db.authenticate(token).await?;
    let opened = tenant
        .open_voice_session(id.clone(), id.clone(), 120)
        .await?;
    times[0] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    let mut first = tenant.subscribe_ephemeral()?;
    let mut second = tenant.subscribe_ephemeral()?;
    for text in ["please", "please check"] {
        tenant.ephemeral_set(id.clone(), json!(text), 1000, None)?;
        for subscription in [&mut first, &mut second] {
            timeout(Duration::from_secs(1), async {
                loop {
                    let (key, _) = subscription.recv().await?;
                    if key == id {
                        return Ok::<_, relay_core::Error>(());
                    }
                }
            })
            .await??;
        }
    }
    times[1] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    let turn = VoiceTurn {
        transcript: "please check my balance".into(),
        generated: "balance available".into(),
    };
    tenant
        .commit_voice_turn(opened.fence.clone(), turn.clone())
        .await?;
    times[2] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    ensure!(tenant.voice_turn(opened.fence.clone()).await? == Some(turn));
    times[3] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    let next = tenant
        .advance_voice_turn(opened.fence, "advance".into())
        .await?;
    let interrupted = tenant
        .interrupt_voice_turn(next.clone(), "interrupt".into())
        .await?;
    ensure!(interrupted.turn_epoch == next.turn_epoch + 1);
    times[4] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    ensure!(matches!(
        tenant
            .voice_action(VoiceAction::Context {
                session_id: id.clone(),
                query_embedding: None,
                budget_bytes: 4096,
            })
            .await?,
        VoiceResult::Context(_)
    ));
    times[5] = began.elapsed().as_nanos() as u64;

    let filter = EventFilter {
        collection: Some("delivery".into()),
        record_id: Some(id.clone()),
        ..EventFilter::default()
    };
    let notification = |message| {
        vec![Mutation::Upsert {
            collection: "delivery".into(),
            document: Document {
                id: id.clone(),
                body: json!({"message":message}),
            },
        }]
    };
    began = Instant::now();
    let head = tenant.event_head().await?;
    tenant
        .transact_idempotent(format!("{id}-final"), notification("final"))
        .await?;
    let page = tenant.wait_events(head, filter.clone(), 8).await?;
    ensure!(page.events.len() == 1);
    times[6] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    let fingerprint = filter.fingerprint()?;
    let (cursor, nonce) = tenant
        .acknowledge(id.clone(), fingerprint.clone(), page.cursor, filter.clone())
        .await?;
    times[7] = began.elapsed().as_nanos() as u64;

    began = Instant::now();
    tenant
        .transact_idempotent(format!("{id}-replay"), notification("while disconnected"))
        .await?;
    let resumed = db.authenticate(token).await?;
    resumed
        .consume_resume(id.clone(), fingerprint.clone(), nonce)
        .await?;
    ensure!(
        resumed
            .subscription_checkpoint(id.clone(), fingerprint)
            .await?
            == Some(cursor.clone())
    );
    ensure!(
        resumed
            .read_events(Some(cursor), filter, 8)
            .await?
            .events
            .len()
            == 1
    );
    ensure!(resumed.voice_session(id).await?.fence == interrupted);
    times[8] = began.elapsed().as_nanos() as u64;
    Ok(())
}

fn latency(values: &mut [u64]) -> Value {
    values.sort_unstable();
    let percentile = |pct| {
        (!values.is_empty())
            .then(|| values[(values.len() * pct as usize).div_ceil(100) - 1] as f64 / 1_000.)
    };
    json!({"samples":values.len(),"p50_us":percentile(50),"p95_us":percentile(95),"p99_us":percentile(99)})
}

pub fn run(clients: usize, native: bool) -> Result<()> {
    ensure!([100, 500, 1000, 5000, 10000].contains(&clients));
    let directory = tempfile::tempdir()?;
    super::runtime::executor()?.block_on(async {
        let mut options = Options::new(directory.path());
        options.native_storage = native;
        options.initial_shards = SHARDS as u32;
        options.readers_per_shard = 2;
        options.queue_capacity = 64;
        let db = Arc::new(Database::open_with_idle_unload(options, None).await?);
        let mut tenants = Vec::new();
        let ids = db.shard_ids().collect::<Vec<_>>();
        let shard_limits = (0..SHARDS)
            .map(|_| Arc::new(Semaphore::new(PER_SHARD)))
            .collect::<Vec<_>>();
        // Keep one consumer per simulated client within the catalog's scoped limit.
        let scopes_per_shard = clients.div_ceil(SHARDS * 100);
        for round in 0..scopes_per_shard {
            for (shard, limit) in shard_limits.iter().enumerate() {
                let (id, token) = db.provision_tenant(format!("voice-{round}-{shard}")).await?;
                ensure!(id == ids[shard], "voice catalog placement differs from fixture");
                tenants.push((Arc::new(token), limit.clone()));
            }
        }
        let barrier = Arc::new(Barrier::new(clients + 1));
        let mut tasks = JoinSet::new();
        for client in 0..clients {
            let db = db.clone();
            let barrier = barrier.clone();
            let (token, admission) = tenants[client % tenants.len()].clone();
            tasks.spawn(async move {
                let id = format!("client-{client}");
                barrier.wait().await;
                let waiting = Instant::now();
                let _permit = admission.acquire().await.expect("admission remains open");
                let queue = waiting.elapsed().as_nanos() as u64;
                let active = Instant::now();
                let mut times = [0; STEPS.len()];
                let result = timeout(Duration::from_secs(30), session(&db, &token, id, &mut times))
                    .await.map_err(anyhow::Error::from).and_then(|result| result);
                (queue, active.elapsed().as_nanos() as u64, times, result)
            });
        }
        eprintln!("measurement_start");
        let began = Instant::now();
        barrier.wait().await;
        let mut queued = Vec::new();
        let mut elapsed = Vec::new();
        let mut by_step = std::array::from_fn::<_, { STEPS.len() }, _>(|_| Vec::new());
        let mut errors = std::collections::BTreeMap::<String, usize>::new();
        while let Some(result) = tasks.join_next().await {
            let (queue, total, times, result) = result?;
            queued.push(queue);
            if let Err(error) = result {
                *errors.entry(error.to_string()).or_default() += 1;
            } else {
                elapsed.push(total);
            }
            for (bucket, value) in by_step.iter_mut().zip(times) {
                if value != 0 {
                    bucket.push(value);
                }
            }
        }
        let seconds = began.elapsed().as_secs_f64();
        eprintln!("measurement_end");
        let result = json!({
            "type":"voice","engine":if native {"native"} else {"sqlite"},"clients":clients,"shards":SHARDS,
            "max_active_db_lifecycles":SHARDS*PER_SHARD,"readers_per_shard":2,"catalog_queue":64,"scopes_per_shard":scopes_per_shard,"completed":elapsed.len(),
            "seconds":seconds,"completed_per_second":elapsed.len() as f64 / seconds,
            "errors":errors,"client_admission":latency(&mut queued),"active_lifecycle":latency(&mut elapsed),
            "stages":STEPS.iter().zip(by_step.iter_mut()).map(|(&label, times)| (label,latency(times)))
                .collect::<std::collections::BTreeMap<_,_>>(),
        });
        Arc::try_unwrap(db).map_err(|_| anyhow::anyhow!("client retained database"))?.close().await?;
        println!("{result}");
        Ok(())
    })
}
