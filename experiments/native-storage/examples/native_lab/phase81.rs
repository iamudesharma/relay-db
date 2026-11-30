use std::{
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use relay_storage_native::{CommitOptions, Config, Engine, WriteBatch};
use serde_json::json;

use super::{Latencies, key, value};

fn database(path: &std::path::Path, rows: u64, pages: usize) -> Result<Engine> {
    let engine = Engine::open_with_config(
        path,
        Config {
            cache_pages: pages,
            ..Default::default()
        },
    )?;
    for first in (0..rows).step_by(128) {
        let mut batch = WriteBatch::new();
        for id in first..(first + 128).min(rows) {
            batch.put(key(id).into_bytes(), value(id));
        }
        engine.commit(batch, CommitOptions::default())?;
    }
    engine.checkpoint()?;
    Ok(engine)
}

pub(super) fn profile(rows: u64, points: u64, ranges: u64, pages: usize) -> Result<()> {
    ensure!(rows >= 100 && points > 0 && ranges > 0 && pages >= 16);
    let root = tempfile::tempdir()?;
    let path = root.path().join("kernel");
    let engine = database(&path, rows, pages)?;
    drop(engine);
    let engine = Engine::open_with_config(
        path,
        Config {
            cache_pages: pages,
            ..Default::default()
        },
    )?;
    let mut results = Vec::new();
    for hot in [true, false] {
        let working_set = if hot { 64 } else { rows };
        for id in 0..working_set.min(128) {
            ensure!(engine.get(key(id).as_bytes())?.is_some());
        }
        let mut hit = Latencies::default();
        let mut miss = Latencies::default();
        let mut latency = Latencies::default();
        let mut stats = [0_u64; 14];
        let began = Instant::now();
        for index in 0..points {
            let id = index.wrapping_mul(7_919) % working_set;
            let (body, p) = engine.get_profiled(key(id).as_bytes())?;
            ensure!(body.is_some_and(|body| body == value(id)));
            latency.push(p.total);
            (if p.file_reads == 0 {
                &mut hit
            } else {
                &mut miss
            })
            .push(p.total);
            for (counter, measured) in stats.iter_mut().zip([
                p.snapshot.as_nanos() as u64,
                p.cache_lock_wait.as_nanos() as u64,
                p.cache_lookup.as_nanos() as u64,
                p.file_read_time.as_nanos() as u64,
                p.page_decode.as_nanos() as u64,
                p.key_search.as_nanos() as u64,
                p.materialize.as_nanos() as u64,
                p.pages,
                p.cache_hits,
                p.internal_pages,
                p.internal_cache_hits,
                p.file_reads,
                p.file_bytes,
                p.value_bytes,
            ]) {
                *counter += measured;
            }
        }
        let seconds = began.elapsed().as_secs_f64();
        let (hits, misses) = (hit.0.len(), miss.0.len());
        results.push(json!({
            "mode":if hot {"hot_64"} else {"uniform"},"working_set_rows":working_set,
            "point":latency.report(points,seconds),"resident":hit.report(hits as u64,seconds),
            "file_path":miss.report(misses as u64,seconds),"elapsed_seconds":seconds,
            "totals": {
                "snapshot_ns":stats[0],"cache_lock_wait_ns":stats[1],"cache_lookup_ns":stats[2],
                "positioned_read_ns":stats[3],"page_validation_and_decode_ns":stats[4],
                "key_search_ns":stats[5],"value_copy_ns":stats[6],"pages":stats[7],
                "cache_hits":stats[8],"internal_pages":stats[9],"internal_cache_hits":stats[10],
                "file_reads":stats[11],"file_bytes":stats[12],"value_bytes":stats[13]
            }
        }));
    }
    let mut latency = Latencies::default();
    let began = Instant::now();
    for index in 0..ranges {
        let start = (index * 131) % (rows - 99);
        let before = Instant::now();
        let page = engine.range(Some(key(start).as_bytes()), None, 100)?;
        latency.push(before.elapsed());
        ensure!(page.len() == 100 && page[0].1 == value(start) && page[99].1 == value(start + 99));
    }
    println!(
        "{}",
        json!({
            "type":"phase81_read","rows":rows,"cache_pages":pages,"points":results,
            "range_100":latency.report(ranges,began.elapsed().as_secs_f64())
        })
    );
    Ok(())
}

struct Job {
    due: Instant,
    record: u64,
}

pub(super) fn paced(shards: usize, seconds: u64, rate: u64) -> Result<()> {
    ensure!([1, 2, 4, 8, 16, 32].contains(&shards));
    ensure!((1..=300).contains(&seconds) && (1..=20_000).contains(&rate));
    const ROWS: u64 = 1024;
    const CACHE_PAGES: usize = 2048;
    const BATCH: u64 = 8;
    let root = tempfile::tempdir()?;
    let engines = (0..shards)
        .map(|i| {
            database(
                &root.path().join(format!("shard-{i}")),
                ROWS,
                CACHE_PAGES / shards,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    for engine in &engines {
        for i in 0..64 {
            ensure!(engine.get(key(i).as_bytes())?.is_some());
        }
    }
    let mut senders = Vec::new();
    let mut workers = Vec::new();
    let start = Instant::now() + Duration::from_millis(100);
    let end = start + Duration::from_secs(seconds);
    for engine in engines {
        let engine = Arc::new(engine);
        for read in [true, false] {
            let engine = engine.clone();
            let (send, receive) = mpsc::sync_channel::<Job>(32);
            senders.push(send);
            workers.push(std::thread::spawn(move || {
                let mut in_window = 0;
                let mut latency = Latencies::default();
                let mut queue = Latencies::default();
                let mut errors = 0;
                let baseline = engine.wal_commit_stats();
                while let Ok(job) = receive.recv() {
                    queue.push(job.due.elapsed());
                    let result = if read {
                        engine.get(key(job.record).as_bytes()).map(|v| v.is_some())
                    } else {
                        let mut batch = WriteBatch::new();
                        for i in 0..BATCH {
                            let id = (job.record + i) % ROWS;
                            batch.put(key(id).into_bytes(), value(id));
                        }
                        engine.commit(batch, CommitOptions::default()).map(|_| true)
                    };
                    if matches!(result, Ok(true)) {
                        latency.push(job.due.elapsed());
                        in_window += u64::from(Instant::now() < end);
                    } else {
                        errors += 1;
                    }
                }
                let outcome = engine.wal_commit_stats();
                (
                    in_window,
                    errors,
                    latency,
                    queue,
                    outcome.groups - baseline.groups,
                )
            }));
        }
    }
    let mut offered = vec![0_u64; shards * 2];
    let mut refused = offered.clone();
    let mut expired = offered.clone();
    for i in 0..rate * seconds {
        let due = start + Duration::from_nanos(i * 1_000_000_000 / rate);
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            std::thread::sleep(wait);
        }
        let random = i.wrapping_add(1).wrapping_mul(0x9e3779b97f4a7c15);
        let shard = (random >> 32) as usize % shards;
        let lane = shard * 2 + usize::from(i % 5 == 0);
        offered[lane] += 1;
        let record = (random >> 12) % ROWS;
        if Instant::now() >= end {
            expired[lane] += 1;
        } else if senders[lane].try_send(Job { due, record }).is_err() {
            refused[lane] += 1;
        }
    }
    if let Some(remaining) = end.checked_duration_since(Instant::now()) {
        std::thread::sleep(remaining);
    }
    drop(senders);
    let mut results = Vec::new();
    let mut aggregate = [Latencies::default(), Latencies::default()];
    let mut completed = [0_u64; 2];
    for (i, worker) in workers.into_iter().enumerate() {
        let (in_window, errors, latency, queue, groups) = worker.join().expect("paced worker");
        let total = latency.0.len() as u64;
        ensure!(offered[i] == total + errors + refused[i] + expired[i]);
        aggregate[i % 2].0.extend_from_slice(&latency.0);
        completed[i % 2] += in_window;
        results.push(json!({
            "shard":i/2,"lane":if i%2==0 {"read"} else {"write"},"offered":offered[i],
            "refused":refused[i],"expired":expired[i],"errors":errors,"in_window":in_window,
            "drained":total-in_window,"response":latency.report(total,seconds as f64),
            "arrival_to_service":queue.report(total+errors,seconds as f64),
            "commit_syncs":if i%2==1 {Some(groups)} else {None}
        }));
    }
    println!(
        "{}",
        json!({
            "type":"phase81_paced","shards":shards,"seconds":seconds,"rate":rate,"write_pct":20,
            "batch_rows":BATCH,"aggregate_cache_pages":CACHE_PAGES,"rows_per_shard":ROWS,
            "read":std::mem::take(&mut aggregate[0]).report(completed[0],seconds as f64),
            "write":std::mem::take(&mut aggregate[1]).report(completed[1],seconds as f64),
            "lanes":results
        })
    );
    Ok(())
}

pub(super) fn shared(shards: usize, group: usize, rounds: usize) -> Result<()> {
    use relay_storage_native::shared_wal::{ShardCommit, SharedWal};
    ensure!(shards > 0 && shards <= 32 && group > 0 && shards.is_multiple_of(group));
    ensure!((1..=300).contains(&rounds));
    let dir = tempfile::tempdir()?;
    let paths = (0..shards / group)
        .map(|i| dir.path().join(format!("shared-{i}")))
        .collect::<Vec<_>>();
    let mut logs = paths
        .iter()
        .map(|p| SharedWal::open(p).map(|(wal, _)| wal))
        .collect::<relay_storage_native::Result<Vec<_>>>()?;
    let began = Instant::now();
    let mut barriers = Latencies::default();
    for round in 0..rounds {
        for (n, log) in logs.iter_mut().enumerate() {
            let entries = (n * group..(n + 1) * group)
                .map(|shard| ShardCommit {
                    shard: shard as u32,
                    sequence: round as u64 + 1,
                    payload: vec![shard as u8; 4096],
                })
                .collect::<Vec<_>>();
            let start = Instant::now();
            ensure!(log.append(&entries)?.len() == entries.len());
            barriers.push(start.elapsed());
        }
    }
    let elapsed = began.elapsed().as_secs_f64();
    drop(logs);
    let mut recovered = 0;
    for path in paths {
        let (_, entries) = SharedWal::open(&path)?;
        ensure!(
            entries
                .iter()
                .all(|r| r.commit.payload.iter().all(|&b| b == r.commit.shard as u8))
        );
        recovered += entries.len();
    }
    ensure!(recovered == shards * rounds);
    println!(
        "{}",
        json!({
            "type":"phase81_shared_log","shards":shards,"shards_per_log":group,"rounds":rounds,
            "verified_transactions":recovered,"transactions_per_second":recovered as f64/elapsed,
            "barriers":barriers.report((shards/group*rounds) as u64,elapsed)
        })
    );
    Ok(())
}

pub(super) fn multimodel() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(dir.path().join("data"))?;
    let mut graph = Latencies::default();
    let edge = |tag, left: u64, right: u64| {
        [
            vec![tag],
            left.to_be_bytes().to_vec(),
            right.to_be_bytes().to_vec(),
        ]
        .concat()
    };
    let started = Instant::now();
    for first in (0..4096).step_by(32) {
        let mut batch = WriteBatch::new();
        for id in first..first + 32 {
            let target = id % 256;
            batch.put(edge(b'o', 1, id), target.to_be_bytes());
            batch.put(edge(b'i', target, id), 1_u64.to_be_bytes());
        }
        let now = Instant::now();
        engine.commit(batch, CommitOptions::default())?;
        graph.push(now.elapsed());
    }
    let report = graph.report(4096, started.elapsed().as_secs_f64());
    let snapshot = engine.snapshot();
    let begin = Instant::now();
    let outgoing = snapshot.scan_prefix(&edge(b'o', 1, 0)[..9], 4096)?;
    let high_degree_ns = begin.elapsed().as_nanos();
    ensure!(outgoing.len() == 4096 && egress_matches(&outgoing));
    for id in 0..256 {
        let incoming = snapshot.scan_prefix(&edge(b'i', id, 0)[..9], 16)?;
        ensure!(incoming.len() == 16 && incoming.iter().all(|(_, v)| v == &1_u64.to_be_bytes()));
    }
    drop(snapshot);
    let mut vector = Latencies::default();
    let started = Instant::now();
    for first in (0..512).step_by(8) {
        let mut batch = WriteBatch::new();
        for id in first..first + 8 {
            batch.put(edge(b'v', 1, id), vec![(id % 251) as u8; 1536 * 4]);
        }
        let now = Instant::now();
        engine.commit(batch, CommitOptions::default())?;
        vector.push(now.elapsed());
    }
    let vector_insert = vector.report(512, started.elapsed().as_secs_f64());
    let started = Instant::now();
    let mut retrieved = Latencies::default();
    for i in 0..4096 {
        let id = (i * 7919) % 512;
        let now = Instant::now();
        let value = engine.get(&edge(b'v', 1, id))?;
        retrieved.push(now.elapsed());
        ensure!(value.is_some_and(|v| v.len() == 6144 && v.iter().all(|&b| b == (id % 251) as u8)));
    }
    let (data, wal) = engine.file_io_stats();
    println!(
        "{}",
        json!({
            "type":"phase81_multimodel","graph_edges":4096,"edge_writes":report,"high_degree_scan_ns":high_degree_ns,
            "vector_bytes":6144,"inserted_vectors":512,"vector_insert":vector_insert,
            "vector_get":retrieved.report(4096,started.elapsed().as_secs_f64()),
            "data_file_bytes_written":data.write_bytes,"wal_file_bytes_written":wal.write_bytes
        })
    );
    Ok(())
}

fn egress_matches(rows: &[(Vec<u8>, Vec<u8>)]) -> bool {
    rows.iter()
        .enumerate()
        .all(|(i, (_, value))| value == &((i % 256) as u64).to_be_bytes())
}

pub(super) fn closed(shards: usize, mode: &str, seconds: u64) -> Result<()> {
    use std::sync::Barrier;
    ensure!([1, 2, 4, 8, 16, 32].contains(&shards) && (1..=60).contains(&seconds));
    let per_shard = match mode {
        "fixed-total" => 32 / shards,
        "fixed-shard" => 2,
        _ => anyhow::bail!("invalid concurrency mode"),
    };
    let root = tempfile::tempdir()?;
    let engines = (0..shards)
        .map(|id| {
            database(
                &root.path().join(format!("shard-{id}")),
                1024,
                2048 / shards,
            )
            .map(Arc::new)
        })
        .collect::<Result<Vec<_>>>()?;
    let gate = Arc::new(Barrier::new(shards * per_shard + 1));
    let start = Arc::new(std::sync::OnceLock::<Instant>::new());
    let mut handles = Vec::new();
    for (shard, engine) in engines.into_iter().enumerate() {
        for lane in 0..per_shard {
            let (engine, gate, start) = (engine.clone(), gate.clone(), start.clone());
            handles.push(std::thread::spawn(move || {
                gate.wait();
                let measure = *start.get().expect("start set before releasing the gate");
                let finish = measure + Duration::from_secs(seconds);
                let mut reports = [Latencies::default(), Latencies::default()];
                let mut failed = 0;
                let mut drained = 0;
                for i in 0_u64.. {
                    let now = Instant::now();
                    if now >= finish {
                        break;
                    }
                    let idx = i.wrapping_mul(7919).wrapping_add((lane * 65) as u64) % 1024;
                    let write = usize::from((i + lane as u64).is_multiple_of(5));
                    let result = if write == 1 {
                        let mut batch = WriteBatch::new();
                        batch.put(key(idx).into_bytes(), value(idx));
                        engine
                            .commit(
                                batch,
                                CommitOptions::new(
                                    relay_storage_native::Priority::Realtime,
                                    format!("client-{lane}"),
                                ),
                            )
                            .map(|_| true)
                    } else {
                        engine.get(key(idx).as_bytes()).map(|v| v.is_some())
                    };
                    if now < measure {
                        continue;
                    }
                    if matches!(result, Ok(true)) {
                        if Instant::now() < finish {
                            reports[write].push(now.elapsed());
                        } else {
                            drained += 1;
                        }
                    } else {
                        failed += 1;
                    }
                }
                (shard, reports, failed, drained)
            }));
        }
    }
    start
        .set(Instant::now() + Duration::from_secs(1))
        .expect("only one start");
    gate.wait();
    let mut results = (0..shards)
        .map(|_| ([Latencies::default(), Latencies::default()], 0, 0))
        .collect::<Vec<_>>();
    let mut all = [Latencies::default(), Latencies::default()];
    for handle in handles {
        let (shard, reports, failed, drained) = handle.join().expect("client");
        for (lane, report) in reports.into_iter().enumerate() {
            all[lane].0.extend(&report.0);
            results[shard].0[lane].0.extend(report.0);
        }
        results[shard].1 += failed;
        results[shard].2 += drained;
    }
    let report = |latencies: Latencies| {
        let count = latencies.0.len() as u64;
        latencies.report(count, seconds as f64)
    };
    let [read, write] = all;
    println!(
        "{}",
        json!({
            "type":"phase81_closed","shards":shards,"mode":mode,"clients":per_shard*shards,"seconds":seconds,"warmup_seconds":1,
            "read":report(read),"write":report(write),
            "shard_results":results.into_iter().enumerate().map(|(shard,([read,write],failed,drained))| {
                json!({"shard":shard,"read":report(read),"write":report(write),"failed":failed,"drained":drained})
            }).collect::<Vec<_>>()
        })
    );
    Ok(())
}

pub(super) fn beyond_ram(rows: u64) -> Result<()> {
    const SIZE: usize = relay_storage_native::MAX_VALUE_BYTES;
    ensure!((1..=160_000).contains(&rows));
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("beyond");
    let config = Config {
        cache_pages: 2048,
        ..Config::default()
    };
    let engine = Engine::open_with_config(&file, config.clone())?;
    let seeded = Instant::now();
    for first in (0..rows).step_by(32) {
        let mut batch = WriteBatch::new();
        for id in first..(first + 32).min(rows) {
            let mut value = vec![(id % 251) as u8; SIZE];
            value[..8].copy_from_slice(&id.to_le_bytes());
            batch.put(key(id).into_bytes(), value);
        }
        engine.commit(batch, CommitOptions::default())?;
    }
    engine.checkpoint()?;
    let seed_seconds = seeded.elapsed().as_secs_f64();
    let file_bytes = std::fs::metadata(&file)?.len();
    let (data, wal) = engine.file_io_stats();
    drop(engine);
    eprintln!("seeded {rows} rows and {file_bytes} bytes");
    let engine = Engine::open_with_config(&file, config)?;
    let start = Instant::now();
    for first in (0..rows).step_by(32) {
        let want = (rows - first).min(32);
        let records = engine.range(Some(key(first).as_bytes()), None, want as usize)?;
        ensure!(records.len() as u64 == want);
        for (offset, (record, value)) in records.into_iter().enumerate() {
            let id = first + offset as u64;
            ensure!(
                record == key(id).into_bytes()
                    && value.len() == SIZE
                    && value[..8] == id.to_le_bytes()
                    && value[8..].iter().all(|&b| b == (id % 251) as u8)
            );
        }
    }
    println!(
        "{}",
        json!({
            "type":"phase81_beyond_ram","rows":rows,"value_bytes":SIZE,"logical_payload_bytes":rows*SIZE as u64,
            "pager_budget_bytes":2048*4096,"data_file_bytes":file_bytes,
            "seed_seconds":seed_seconds,"scan_seconds":start.elapsed().as_secs_f64(),"verified_rows":rows,
            "seed_data_bytes_written":data.write_bytes,"seed_wal_bytes_written":wal.write_bytes,
            "seed_total_syncs":data.syncs+wal.syncs,"scan_positioned_read_bytes":engine.file_io_stats().0.read_bytes
        })
    );
    Ok(())
}
