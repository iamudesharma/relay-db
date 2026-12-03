//! Phase 7.2 production-runtime latency, concurrency and isolation cases.
//!
//! Every case drives the embedded SQLite runtime through its public API with
//! per-request authentication, admission and the production schema. Results
//! report closed-loop service latency, admission refusals and throughput.
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use relay_core::{Database, Document, Mutation, Options, VoiceTurn, WritePriority};
use serde_json::{Value, json};
use tokio::task::JoinSet;

use crate::runtime;

const ROWS: u64 = 512;
const BATCH: usize = 32;

fn latency(values: &mut [u64]) -> Value {
    values.sort_unstable();
    let percentile = |pct: usize| {
        (!values.is_empty()).then(|| values[(values.len() * pct).div_ceil(100) - 1] as f64 / 1_000.)
    };
    json!({"samples":values.len(),"p50_us":percentile(50),"p95_us":percentile(95),"p99_us":percentile(99)})
}

fn mutations(first: u64) -> Vec<Mutation> {
    (0..BATCH as u64)
        .map(|offset| {
            let id = (first + offset) % ROWS;
            Mutation::Upsert {
                collection: "notes".into(),
                document: Document {
                    id: format!("record-{id:04}"),
                    body: json!({"index":id,"label":id%4,"text":"p".repeat(384)}),
                },
            }
        })
        .collect()
}

async fn seed(db: &Database, tokens: &[String]) -> Result<()> {
    for token in tokens {
        let tenant = db.authenticate(token).await?;
        let mut first = 0;
        while first < ROWS {
            tenant
                .transact_with_priority(mutations(first), None, WritePriority::Bulk)
                .await?;
            first += BATCH as u64;
        }
    }
    Ok(())
}

async fn provision(db: &Database, shards: usize) -> Result<Vec<String>> {
    let ids = db.shard_ids().collect::<Vec<_>>();
    let mut tokens = Vec::with_capacity(shards);
    for (expected, _) in ids.iter().enumerate().take(shards) {
        let (id, token) = db.provision_tenant(format!("phase72-{expected}")).await?;
        ensure!(
            id == ids[expected],
            "catalog placement differs from fixture"
        );
        tokens.push(token);
    }
    Ok(tokens)
}

/// Closed-loop concurrency case. `read_pct` of requests read one document;
/// the rest commit `BATCH` upserts. Tasks authenticate on every request.
#[allow(clippy::too_many_arguments)]
pub fn concurrency(
    shards: usize,
    clients: usize,
    seconds: u64,
    read_pct: u64,
    readers_per_shard: usize,
    queue_capacity: usize,
    tenants_per_shard: usize,
    native: bool,
) -> Result<Value> {
    ensure!((1..=64).contains(&shards) && clients > 0 && seconds > 0 && read_pct <= 100);
    ensure!((1..=64).contains(&tenants_per_shard));
    let root = tempfile::tempdir()?;
    let executor = Arc::new(runtime::executor()?);
    let db = Arc::new(executor.block_on(async {
        let mut options = Options::new(root.path());
        options.initial_shards = shards.try_into()?;
        options.readers_per_shard = readers_per_shard;
        options.queue_capacity = queue_capacity;
        options.native_storage = native;
        Ok::<_, anyhow::Error>(Database::open_with_idle_unload(options, None).await?)
    })?);
    let tokens = executor.block_on(async {
        let mut tokens = Vec::with_capacity(shards * tenants_per_shard);
        for tenant in 0..shards * tenants_per_shard {
            let (_, token) = db.provision_tenant(format!("phase72-{tenant}")).await?;
            tokens.push(token);
        }
        seed(&db, &tokens).await?;
        Ok::<_, anyhow::Error>(tokens)
    })?;
    let tokens = Arc::new(tokens);
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let warmup = Duration::from_millis(750);
    let mut tasks = JoinSet::new();
    executor.block_on(async {
        for client in 0..clients {
            let db = db.clone();
            let tokens = tokens.clone();
            let measuring = measuring.clone();
            let stop = stop.clone();
            tasks.spawn(async move {
                let mut state = (client as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                let mut reads = Vec::new();
                let mut writes = Vec::new();
                let mut read_refused = 0u64;
                let mut write_refused = 0u64;
                let mut errors = BTreeMap::<String, u64>::new();
                let mut first = (client as u64 * 37) % ROWS;
                let mut sequence = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let read = (state % 100) < read_pct;
                    let token = &tokens[(state as usize >> 8) % tokens.len()];
                    let began = Instant::now();
                    let result = if read {
                        let id = format!("record-{:04}", state % ROWS);
                        match db.authenticate(token).await {
                            Ok(tenant) => tenant.get("notes".into(), id).await.map(|_| ()),
                            Err(error) => Err(error),
                        }
                    } else {
                        first = first.wrapping_add(BATCH as u64) % ROWS;
                        sequence += 1;
                        match db.authenticate(token).await {
                            Ok(tenant) => tenant
                                .transact_with_priority(
                                    mutations(first),
                                    Some(format!("c{client}-{sequence}")),
                                    WritePriority::Realtime,
                                )
                                .await
                                .map(|_| ()),
                            Err(error) => Err(error),
                        }
                    };
                    let elapsed = began.elapsed().as_nanos() as u64;
                    match result {
                        Ok(()) if measuring.load(Ordering::Relaxed) => {
                            if read {
                                reads.push(elapsed);
                            } else {
                                writes.push(elapsed);
                            }
                        }
                        Ok(()) => {}
                        Err(_) if !measuring.load(Ordering::Relaxed) => {}
                        Err(relay_core::Error::Overloaded) => {
                            if read {
                                read_refused += 1;
                            } else {
                                write_refused += 1;
                            }
                        }
                        Err(error) => *errors.entry(error.to_string()).or_default() += 1,
                    }
                }
                (reads, writes, read_refused, write_refused, errors)
            });
        }
    });
    executor.block_on(async {
        tokio::time::sleep(warmup).await;
        let before = db.write_queue_metrics();
        measuring.store(true, Ordering::Relaxed);
        let began = Instant::now();
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        measuring.store(false, Ordering::Relaxed);
        stop.store(true, Ordering::Relaxed);
        let elapsed = began.elapsed().as_secs_f64();
        let mut reads = Vec::new();
        let mut writes = Vec::new();
        let (mut read_refused, mut write_refused) = (0, 0);
        let mut errors = BTreeMap::<String, u64>::new();
        while let Some(result) = tasks.join_next().await {
            let (mut r, mut w, rr, wr, e) = result?;
            reads.append(&mut r);
            writes.append(&mut w);
            read_refused += rr;
            write_refused += wr;
            for (error, count) in e {
                *errors.entry(error).or_default() += count;
            }
        }
        let result = json!({
            "type":"phase72_concurrency","engine":if native {"native"} else {"sqlite"},"shards":shards,
            "groups_and_barriers_including_drain":db.write_queue_metrics().into_iter().zip(before).map(|((id, a), (_, b))| json!({
                "shard": id, "groups":a.document_groups.scheduler_groups-b.document_groups.scheduler_groups,
                "requests":a.document_groups.scheduler_requests-b.document_groups.scheduler_requests,
                "barriers":a.document_groups.native_barriers-b.document_groups.native_barriers,
                "transactions":a.document_groups.native_transactions-b.document_groups.native_transactions,
            })).collect::<Vec<_>>(),
            "clients":clients,"read_pct":read_pct,"seconds":elapsed,
            "readers_per_shard":readers_per_shard,"queue_capacity":queue_capacity,
            "tenants_per_shard":tenants_per_shard,
            "read_qps":reads.len() as f64/elapsed,"write_rows_per_second":
                writes.len() as f64*BATCH as f64/elapsed,
            "read_refused":read_refused,"write_refused":write_refused,"errors":errors,
            "read":latency(&mut reads),"write":latency(&mut writes),
        });
        Arc::try_unwrap(db)
            .map_err(|_| anyhow::anyhow!("client retained database"))?
            .close()
            .await?;
        Ok::<_, anyhow::Error>(result)
    })
}

/// Voice isolation case: voice commits share the writer with bulk and realtime
/// document traffic. It reports stage latency for each lane separately.
pub fn isolation(
    shards: usize,
    voice_clients: usize,
    bulk_clients: usize,
    realtime_clients: usize,
    seconds: u64,
    native: bool,
) -> Result<Value> {
    ensure!(shards >= 1 && voice_clients > 0 && seconds > 0);
    let root = tempfile::tempdir()?;
    let executor = Arc::new(runtime::executor()?);
    let db = Arc::new(executor.block_on(async {
        let mut options = Options::new(root.path());
        options.native_storage = native;
        options.initial_shards = shards.try_into()?;
        options.readers_per_shard = 2;
        options.queue_capacity = 64;
        Ok::<_, anyhow::Error>(Database::open_with_idle_unload(options, None).await?)
    })?);
    let (tokens, fences) = executor.block_on(async {
        let tokens = provision(&db, shards).await?;
        let mut fences = Vec::with_capacity(voice_clients);
        for client in 0..voice_clients {
            let tenant = db.authenticate(&tokens[client % tokens.len()]).await?;
            let id = format!("voice-{client}");
            let session = tenant
                .open_voice_session(id.clone(), id.clone(), 3600)
                .await?;
            fences.push(session.fence);
        }
        Ok::<_, anyhow::Error>((tokens, fences))
    })?;
    let tokens = Arc::new(tokens);
    let fences = Arc::new(fences);
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = JoinSet::new();
    executor.block_on(async {
        for client in 0..voice_clients {
            let db = db.clone();
            let token = tokens[client % tokens.len()].clone();
            let mut fence = fences[client].clone();
            let measuring = measuring.clone();
            let stop = stop.clone();
            tasks.spawn(async move {
                let mut commits = Vec::new();
                let mut advances = Vec::new();
                let mut errors = BTreeMap::<String, u64>::new();
                let mut epoch = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let began = Instant::now();
                    let advance = match db.authenticate(&token).await {
                        Ok(tenant) => {
                            tenant
                                .advance_voice_turn(fence.clone(), format!("a{client}-{epoch}"))
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    let advance_ns = began.elapsed().as_nanos() as u64;
                    match advance {
                        Ok(next) => fence = next,
                        Err(error) => {
                            *errors.entry(format!("advance: {error}")).or_default() += 1;
                            continue;
                        }
                    }
                    let began = Instant::now();
                    let turn = VoiceTurn {
                        transcript: "please check my balance".into(),
                        generated: "balance available".into(),
                    };
                    let commit = match db.authenticate(&token).await {
                        Ok(tenant) => tenant.commit_voice_turn(fence.clone(), turn).await,
                        Err(error) => Err(error),
                    };
                    let commit_ns = began.elapsed().as_nanos() as u64;
                    match commit {
                        Ok(()) => {
                            if measuring.load(Ordering::Relaxed) {
                                advances.push(advance_ns);
                                commits.push(commit_ns);
                            }
                            epoch += 1;
                        }
                        Err(error) => *errors.entry(format!("commit: {error}")).or_default() += 1,
                    }
                }
                (advances, commits, errors)
            });
        }
        for client in 0..bulk_clients {
            let db = db.clone();
            let token = tokens[client % tokens.len()].clone();
            let stop = stop.clone();
            tasks.spawn(async move {
                let mut first = (client as u64 * 17) % ROWS;
                let mut errors = BTreeMap::<String, u64>::new();
                while !stop.load(Ordering::Relaxed) {
                    first = first.wrapping_add(BATCH as u64) % ROWS;
                    match db.authenticate(&token).await {
                        Ok(tenant) => match tenant
                            .transact_with_priority(mutations(first), None, WritePriority::Bulk)
                            .await
                        {
                            Ok(_) | Err(relay_core::Error::Overloaded) => {}
                            Err(error) => *errors.entry(error.to_string()).or_default() += 1,
                        },
                        Err(relay_core::Error::Overloaded) => {}
                        Err(error) => *errors.entry(error.to_string()).or_default() += 1,
                    }
                }
                (Vec::new(), Vec::new(), errors)
            });
        }
        for client in 0..realtime_clients {
            let db = db.clone();
            let token = tokens[client % tokens.len()].clone();
            let stop = stop.clone();
            tasks.spawn(async move {
                let mut first = (client as u64 * 29) % ROWS;
                let mut errors = BTreeMap::<String, u64>::new();
                while !stop.load(Ordering::Relaxed) {
                    first = first.wrapping_add(BATCH as u64) % ROWS;
                    match db.authenticate(&token).await {
                        Ok(tenant) => match tenant
                            .transact_with_priority(mutations(first), None, WritePriority::Realtime)
                            .await
                        {
                            Ok(_) | Err(relay_core::Error::Overloaded) => {}
                            Err(error) => *errors.entry(error.to_string()).or_default() += 1,
                        },
                        Err(relay_core::Error::Overloaded) => {}
                        Err(error) => *errors.entry(error.to_string()).or_default() += 1,
                    }
                }
                (Vec::new(), Vec::new(), errors)
            });
        }
    });
    executor.block_on(async {
        tokio::time::sleep(Duration::from_millis(750)).await;
        measuring.store(true, Ordering::Relaxed);
        let began = Instant::now();
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        measuring.store(false, Ordering::Relaxed);
        stop.store(true, Ordering::Relaxed);
        let elapsed = began.elapsed().as_secs_f64();
        let mut advances = Vec::new();
        let mut commits = Vec::new();
        let mut errors = BTreeMap::<String, u64>::new();
        while let Some(result) = tasks.join_next().await {
            let (mut a, mut c, e) = result?;
            advances.append(&mut a);
            commits.append(&mut c);
            for (error, count) in e {
                *errors.entry(error).or_default() += count;
            }
        }
        let completed = commits.len();
        let result = json!({
            "type":"phase72_isolation","engine":if native {"native"} else {"sqlite"},"shards":shards,
            "voice_clients":voice_clients,"bulk_clients":bulk_clients,
            "realtime_clients":realtime_clients,"seconds":elapsed,
            "in_window_turns":completed,"voice_turns_per_second":completed as f64/elapsed,"errors":errors,
            "voice_advance":latency(&mut advances),"voice_commit":latency(&mut commits),
        });
        Arc::try_unwrap(db)
            .map_err(|_| anyhow::anyhow!("client retained database"))?
            .close()
            .await?;
        Ok::<_, anyhow::Error>(result)
    })
}
