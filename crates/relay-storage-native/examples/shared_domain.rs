//! Native B+tree commits under independent or shared physical durability domains.
use relay_storage_native::{
    CommitOptions, Config, Engine, WriteBatch,
    shared_wal::{DomainConfig, SharedDomain},
};
use std::{
    error::Error,
    path::Path,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

enum Layout {
    Independent(Vec<Engine>),
    Shared(Vec<SharedDomain>, usize),
}
impl Layout {
    fn open(path: &Path, shards: usize, width: usize) -> Result<Self, Box<dyn Error>> {
        let config = Config {
            cache_pages: 128,
            checkpoint_bytes: 512 << 10,
            ..Config::default()
        };
        let Some(domain_count) = shards.checked_div(width) else {
            let engines = (0..shards)
                .map(|i| Engine::open_with_config(path.join(format!("shard-{i}")), config.clone()))
                .collect::<relay_storage_native::Result<_>>()?;
            return Ok(Self::Independent(engines));
        };
        let domains = (0..domain_count)
            .map(|i| {
                SharedDomain::open(
                    &path.join(format!("domain-{i}")),
                    DomainConfig {
                        shards: width as u32,
                        segment_bytes: 1 << 20,
                        ..Default::default()
                    },
                    config.clone(),
                )
            })
            .collect::<relay_storage_native::Result<_>>()?;
        Ok(Self::Shared(domains, width))
    }
    fn physical_syncs(&self) -> [u64; 4] {
        let mut counts = [0; 4];
        match self {
            Self::Independent(shards) => {
                for shard in shards {
                    let (data, wal) = shard.file_io_stats();
                    counts[0] += data.syncs;
                    counts[1] += wal.syncs;
                }
            }
            Self::Shared(domains, _) => {
                for domain in domains {
                    let s = domain.stats();
                    counts[0] += s.data_file_syncs;
                    counts[1] += s.segment_file_syncs;
                    counts[2] += s.manifest_file_syncs;
                    counts[3] += s.directory_syncs;
                }
            }
        }
        counts
    }
    fn shard(&self, i: usize) -> relay_storage_native::Result<&Engine> {
        match self {
            Self::Independent(list) => Ok(&list[i]),
            Self::Shared(list, w) => list[i / w].shard((i % w + 1) as u32),
        }
    }
}
#[derive(Default)]
struct Run {
    elapsed: Duration,
    latency_ns: Vec<u64>,
    last: Vec<(usize, [u8; 8])>,
    refused: usize,
    in_window: usize,
}

fn commit(layout: &Layout, id: usize, key: [u8; 8]) -> relay_storage_native::Result<()> {
    let mut batch = WriteBatch::new();
    batch.put(key, vec![id as u8; 256]);
    layout.shard(id)?.commit(batch, CommitOptions::default())?;
    Ok(())
}

fn paced(
    layout: &Layout,
    shards: usize,
    clients: usize,
    seconds: usize,
    rate: usize,
) -> relay_storage_native::Result<Run> {
    let mut run = Run::default();
    let start = std::sync::OnceLock::new();
    thread::scope(|scope| -> relay_storage_native::Result<()> {
        let mut writers = Vec::new();
        let mut queues = Vec::new();
        for _ in 0..clients {
            let (tx, rx) = std::sync::mpsc::sync_channel::<(usize, Instant)>(4);
            queues.push(tx);
            let start = &start;
            writers.push(scope.spawn(move || -> relay_storage_native::Result<_> {
                let mut latency = Vec::new();
                let mut in_window = 0;
                let mut last = None;
                for (ticket, scheduled) in rx {
                    let id = ticket % shards;
                    let key = (ticket as u64).to_be_bytes();
                    commit(layout, id, key)?;
                    let done = Instant::now();
                    latency.push(done.duration_since(scheduled).as_nanos() as u64);
                    in_window += usize::from(
                        done < *start.get().expect("started") + Duration::from_secs(seconds as u64),
                    );
                    last = Some((id, key));
                }
                Ok((latency, in_window, last))
            }));
        }
        let began = Instant::now();
        start.set(began).expect("started once");
        for ticket in 0..seconds * rate {
            let scheduled =
                began + Duration::from_nanos((ticket as u64) * 1_000_000_000 / rate as u64);
            thread::sleep(scheduled.saturating_duration_since(Instant::now()));
            match queues[ticket % clients].try_send((ticket, scheduled)) {
                Ok(()) => {}
                Err(std::sync::mpsc::TrySendError::Full(_)) => run.refused += 1,
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                    return Err(relay_storage_native::Error::Closed);
                }
            }
        }
        drop(queues);
        for w in writers {
            let (mut latency, in_window, last) = w.join().expect("writer")?;
            run.latency_ns.append(&mut latency);
            run.in_window += in_window;
            run.last.extend(last);
        }
        run.elapsed = began.elapsed();
        Ok(())
    })?;
    Ok(run)
}

fn saturated(
    layout: &Layout,
    shards: usize,
    clients: usize,
    seconds: usize,
) -> relay_storage_native::Result<Run> {
    let barrier = Barrier::new(clients + 1);
    let state = std::sync::OnceLock::new();
    let mut samples = Vec::new();
    let mut last = Vec::new();
    let result = thread::scope(|scope| -> relay_storage_native::Result<_> {
        let mut threads = Vec::new();
        for client in 0..clients {
            let (layout, barrier, state) = (&layout, &barrier, &state);
            threads.push(scope.spawn(move || -> relay_storage_native::Result<_> {
                let mut times = Vec::new();
                let mut counter = 0usize;
                let mut in_window = 0;
                let mut last = None;
                barrier.wait();
                let begin: &Instant = state.get().expect("start");
                while begin.elapsed() < Duration::from_secs(seconds as u64) {
                    let id = (client + counter * clients) % shards;
                    let key = ((client as u64) << 48 | counter as u64).to_be_bytes();
                    let start = Instant::now();
                    commit(layout, id, key)?;
                    times.push(start.elapsed().as_nanos() as u64);
                    if begin.elapsed() < Duration::from_secs(seconds as u64) {
                        in_window += 1;
                    }
                    last = Some((id, key));
                    counter += 1;
                }
                Ok((times, last, in_window))
            }));
        }
        state.set(Instant::now()).expect("single starter");
        barrier.wait();
        let mut in_window = 0;
        for t in threads {
            let (mut t, key, count) = t.join().expect("writer")?;
            in_window += count;
            samples.append(&mut t);
            if let Some(key) = key {
                last.push(key);
            }
        }
        Ok(in_window)
    });
    let in_window = result?;
    let elapsed = state.get().unwrap().elapsed().as_secs_f64();
    Ok(Run {
        elapsed: Duration::from_secs_f64(elapsed),
        in_window,
        latency_ns: samples,
        last,
        refused: 0,
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args()
        .skip(1)
        .map(|s| s.parse::<usize>())
        .collect::<Result<Vec<_>, _>>()?;
    let [shards, width, clients, seconds, repeat, ref rest @ ..] = args[..] else {
        return Err(
            "usage: shared_domain SHARDS WIDTH(0=independent) CLIENTS SECONDS REP [RATE]".into(),
        );
    };
    let rate = match rest {
        [] => 0,
        [rate] if *rate > 0 && seconds.checked_mul(*rate).is_some_and(|n| n <= 1_000_000) => *rate,
        _ => return Err("invalid offered rate".into()),
    };
    if !(1..=32).contains(&shards)
        || width > shards
        || (width != 0 && !shards.is_multiple_of(width))
        || !(1..=128).contains(&clients)
        || !(1..=3600).contains(&seconds)
    {
        return Err("invalid domain fixture".into());
    }
    let dir = tempfile::tempdir()?;
    let layout = Layout::open(dir.path(), shards, width)?;
    let syncs_before = layout.physical_syncs();
    let run = if rate == 0 {
        saturated(&layout, shards, clients, seconds)?
    } else {
        paced(&layout, shards, clients, seconds, rate)?
    };
    let Run {
        elapsed,
        mut latency_ns,
        last,
        refused,
        in_window,
    } = run;
    let elapsed = elapsed.as_secs_f64();
    let syncs_after = layout.physical_syncs();
    let syncs: [u64; 4] = std::array::from_fn(|i| syncs_after[i] - syncs_before[i]);
    let (barriers, submitted, reclaimed) = match &layout {
        Layout::Independent(v) => {
            let groups = v.iter().map(|e| e.wal_commit_stats().groups).sum::<u64>();
            (groups, groups, 0)
        }
        Layout::Shared(v, _) => v.iter().map(|d| d.stats()).fold((0, 0, 0), |(a, b, c), s| {
            (
                a + s.barriers,
                b + s.shard_submissions,
                c + s.reclaimed_segments,
            )
        }),
    };
    let txs = latency_ns.len();
    if txs == 0 {
        return Err("no transactions".into());
    }
    latency_ns.sort_unstable();
    for i in 0..shards {
        layout.shard(i)?.checkpoint()?;
    }
    drop(layout);
    let layout = Layout::open(dir.path(), shards, width)?;
    for (id, key) in last {
        if layout.shard(id)?.get(&key)? != Some(vec![id as u8; 256]) {
            return Err("last ack missing".into());
        }
    }
    println!(
        "{}",
        serde_json::json!({
            "shards": shards, "shards_per_shared_domain": width, "clients": clients,
            "duration_s": seconds, "repeat": repeat, "offered_rate": rate,
            "refused": refused, "in_window": in_window, "wall_s": elapsed,
            "transactions": txs, "transactions_s": txs as f64 / elapsed,
            "commit_p50_us": latency_ns[(txs - 1) / 2] as f64 / 1000.,
            "commit_p99_us": latency_ns[(txs - 1) * 99 / 100] as f64 / 1000.,
            "shard_submissions": submitted, "durable_barriers": barriers,
            "reclaimed_segments": reclaimed, "reopen_verified": true,
            "data_file_syncs":syncs[0], "wal_file_syncs":syncs[1], "manifest_syncs":syncs[2], "directory_syncs":syncs[3],
            "all_physical_syncs":syncs.iter().sum::<u64>(),
        })
    );
    Ok(())
}
