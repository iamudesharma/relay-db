//! Open-loop scheduling. Arrivals run on a clock independent of worker progress.
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Mutex,
        mpsc::{self, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use serde_json::{Value, json};

use crate::{
    io::Counters,
    native::{PARTITIONS, PHASES, Profile, ROWS, Write},
};

const QUEUE: usize = 32;
const HISTOGRAM: usize = 64 * 16;

pub type ReadWorker = Box<dyn FnMut(u64, u64) -> Result<()> + Send>;
pub type WriteWorker = Box<dyn FnMut(Write) -> Result<Profile> + Send>;

pub struct Shard {
    pub read: ReadWorker,
    pub write: Vec<WriteWorker>,
    pub counters: Option<std::sync::Arc<Counters>>,
}

#[derive(Clone, Copy)]
pub struct Config {
    pub seconds: u64,
    pub millis: u64,
    pub rate: u64,
    pub read_pct: u64,
    pub pattern: &'static str,
    pub batch: u64,
    pub seed: u64,
}

#[derive(Clone, Copy)]
struct Arrival {
    due: Instant,
    enqueued: Instant,
    scope: u64,
    key: u64,
    id: u64,
}

struct Histogram(Vec<u64>);

impl Default for Histogram {
    fn default() -> Self {
        Self(vec![0; HISTOGRAM])
    }
}

impl Histogram {
    fn record(&mut self, nanos: u64) {
        let x = nanos.max(1);
        let exponent = x.ilog2() as usize;
        let base = 1_u64 << exponent;
        let step = (base / 16).max(1);
        let offset = ((x - base) / step).min(15) as usize;
        self.0[exponent * 16 + offset] += 1;
    }

    fn merge(&mut self, other: &Self) {
        for (left, right) in self.0.iter_mut().zip(&other.0) {
            *left += right;
        }
    }

    fn percentile(&self, pct: u64) -> Option<f64> {
        let count: u64 = self.0.iter().sum();
        let rank = (count * pct).div_ceil(100);
        if rank == 0 {
            return None;
        }
        let mut seen = 0;
        for (i, n) in self.0.iter().enumerate() {
            seen += n;
            if seen >= rank {
                let base = 1_u64 << (i / 16);
                let step = (base / 16).max(1);
                return Some((base + ((i % 16) + 1) as u64 * step - 1) as f64 / 1_000.);
            }
        }
        None
    }

    fn report(&self) -> Value {
        json!({"p50_us":self.percentile(50),"p95_us":self.percentile(95),"p99_us":self.percentile(99)})
    }
}

#[derive(Default)]
struct WorkerStats {
    complete: u64,
    in_window: u64,
    errors: u64,
    first_error: Option<String>,
    records_in_window: u64,
    payload: u64,
    attributed: [u64; PHASES.len()],
    tenants_in_window: [u64; PARTITIONS / 2],
    completions_by_second: BTreeMap<u64, u64>,
    latency: Histogram,
    queue: Histogram,
    service: Histogram,
}

impl WorkerStats {
    fn merge(&mut self, other: &Self) {
        self.complete += other.complete;
        self.in_window += other.in_window;
        self.errors += other.errors;
        self.records_in_window += other.records_in_window;
        self.payload += other.payload;
        if self.first_error.is_none() {
            self.first_error.clone_from(&other.first_error);
        }
        for (left, right) in self.attributed.iter_mut().zip(other.attributed) {
            *left += right;
        }
        for (tenant, count) in self
            .tenants_in_window
            .iter_mut()
            .zip(other.tenants_in_window)
        {
            *tenant += count;
        }
        for (&second, &count) in &other.completions_by_second {
            *self.completions_by_second.entry(second).or_default() += count;
        }
        self.latency.merge(&other.latency);
        self.queue.merge(&other.queue);
        self.service.merge(&other.service);
    }

    fn report(&self, intended: u64, refused: u64, expired: u64, seconds: f64) -> Value {
        let phases = PHASES
            .iter()
            .zip(self.attributed)
            .map(|(&name, ns)| (name, ns))
            .collect::<BTreeMap<_, _>>();
        json!({
            "offered": intended, "queue_refused": refused, "scheduler_expired": expired, "completed": self.complete,
            "completed_in_window": self.in_window, "completions_by_second": self.completions_by_second, "completed_during_drain": self.complete - self.in_window,
            "worker_errors": self.errors, "first_error": self.first_error,
            "requests_per_second": self.in_window as f64 / seconds,
            "records_per_second": self.records_in_window as f64 / seconds,
            "scheduled_to_completion": self.latency.report(), "queue_wait": self.queue.report(),
            "service": self.service.report(), "phase_ns": phases, "logical_payload_bytes": self.payload,
        })
    }
}

fn consume(
    mut next: impl FnMut() -> Option<Arrival>,
    mut operation: impl FnMut(Arrival) -> Result<(u64, Option<Profile>)>,
    start: Instant,
    deadline: Instant,
) -> WorkerStats {
    let mut stats = WorkerStats::default();
    while let Some(arrival) = next() {
        let dequeued = Instant::now();
        match operation(arrival) {
            Ok((records, profile)) => {
                let finished = Instant::now();
                stats.complete += 1;
                if finished < deadline {
                    let second = finished.duration_since(start).as_secs();
                    *stats.completions_by_second.entry(second).or_default() += 1;
                    stats.in_window += 1;
                    stats.records_in_window += records;
                    stats.tenants_in_window[arrival.scope as usize / 2] += 1;
                }
                stats
                    .latency
                    .record(finished.duration_since(arrival.due).as_nanos() as u64);
                stats
                    .queue
                    .record(dequeued.duration_since(arrival.enqueued).as_nanos() as u64);
                stats
                    .service
                    .record(finished.duration_since(dequeued).as_nanos() as u64);
                if let Some(profile) = profile {
                    stats.payload += profile.payload;
                    for (total, duration) in stats.attributed.iter_mut().zip(profile.ns) {
                        *total += duration;
                    }
                }
            }
            Err(error) => {
                stats.errors += 1;
                stats.first_error.get_or_insert_with(|| error.to_string());
            }
        }
    }
    stats
}

fn hash(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn sizes(dir: &Path) -> Result<u64> {
    let mut size = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            size += sizes(&entry.path())?;
        } else {
            size += metadata.len();
        }
    }
    Ok(size)
}

pub fn run(shards: Vec<Shard>, config: Config, root: &Path) -> Result<Value> {
    let count = shards.len();
    ensure!(count > 0);
    let configured = Duration::from_secs(config.seconds) + Duration::from_millis(config.millis);
    let seconds = configured.as_secs_f64();
    ensure!(seconds > 0.);
    let planned = (configured.as_nanos() * u128::from(config.rate) / 1_000_000_000) as u64;
    let mut totals = vec![[0_u64; 2]; count];
    let mut refused = vec![[0_u64; 2]; count];
    let mut expired = vec![[0_u64; 2]; count];
    let mut tenant_offered = vec![[[0_u64; PARTITIONS / 2]; 2]; count];
    let mut generator_lag = Histogram::default();
    let seeded_bytes = sizes(root)?;
    let start = Instant::now() + Duration::from_millis(100);
    let deadline = start + configured;
    let (results, end_bytes) = thread::scope(|group| -> Result<_> {
        let mut targets = Vec::new();
        let mut joins = Vec::new();
        for Shard {
            mut read,
            write,
            counters,
        } in shards
        {
            let baseline = counters.as_ref().map(|io| io.snapshot());
            let (read_tx, read_rx) = mpsc::sync_channel(QUEUE);
            let (write_tx, write_rx) = mpsc::sync_channel(QUEUE);
            targets.push([read_tx, write_tx]);
            let reader = group.spawn(move || {
                consume(
                    || read_rx.recv().ok(),
                    |job| {
                        read(job.scope, job.id)?;
                        Ok((1, None))
                    },
                    start,
                    deadline,
                )
            });
            let write_rx = std::sync::Arc::new(Mutex::new(write_rx));
            let writers = write
                .into_iter()
                .map(|mut write| {
                    let write_rx = write_rx.clone();
                    group.spawn(move || {
                        consume(
                            || write_rx.lock().expect("writer receive mutex").recv().ok(),
                            |job| {
                                let profile = write(Write {
                                    scope: job.scope,
                                    key: job.key,
                                    first: job.id,
                                    count: config.batch,
                                })?;
                                Ok((config.batch, Some(profile)))
                            },
                            start,
                            deadline,
                        )
                    })
                })
                .collect::<Vec<_>>();
            joins.push((reader, writers, counters, baseline));
        }

        if let Some(remaining) = start.checked_duration_since(Instant::now()) {
            thread::sleep(remaining);
        }
        eprintln!("measurement_start");
        for i in 0..planned {
            let due = start
                + Duration::from_nanos(
                    (u128::from(i) * 1_000_000_000 / u128::from(config.rate)) as u64,
                );
            let now = Instant::now();
            if due > now + Duration::from_micros(300) {
                thread::sleep(due.duration_since(now) - Duration::from_micros(150));
            }
            while Instant::now() < due {
                std::hint::spin_loop();
            }
            let now = Instant::now();
            let seed = hash((i + 1).wrapping_add(config.seed.wrapping_mul(0x9e3779b97f4a7c15)));
            let mut shard = (seed as usize) % count;
            let mut scope = (seed >> 12) % PARTITIONS as u64;
            if config.pattern == "skewed-tenant" && (seed >> 24) % 100 < 80 {
                shard = 0;
                scope %= 2;
            }
            let id = if config.pattern == "hot-key" && (seed >> 31) % 100 < 80 {
                0
            } else {
                (seed >> 20) % ROWS
            };
            let lane = usize::from((i + 1) * config.read_pct / 100 == i * config.read_pct / 100);
            totals[shard][lane] += 1;
            tenant_offered[shard][lane][scope as usize / 2] += 1;
            generator_lag.record(now.duration_since(due).as_nanos() as u64);
            if now >= deadline {
                expired[shard][lane] += 1;
                continue;
            }
            match targets[shard][lane].try_send(Arrival {
                due,
                enqueued: now,
                scope,
                key: i + 1,
                id,
            }) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => refused[shard][lane] += 1,
                Err(TrySendError::Disconnected(_)) => anyhow::bail!("a workload worker stopped"),
            }
        }
        if let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            thread::sleep(remaining);
        }
        eprintln!("measurement_end");
        let measured_bytes = sizes(root)?;
        drop(targets);
        let mut results = Vec::new();
        for (reader, writer, io, baseline) in joins {
            let reader = reader.join().expect("reader worker panicked");
            let mut merged = WorkerStats::default();
            for handle in writer {
                merged.merge(&handle.join().expect("writer worker panicked"));
            }
            let writer = merged;
            let io = io
                .zip(baseline)
                .map(|(io, start)| io.snapshot().since(start));
            results.push((reader, writer, io));
        }
        Ok((results, measured_bytes))
    })?;

    let mut reads = WorkerStats::default();
    let mut writes = WorkerStats::default();
    let mut disk_sync_ns = 0;
    let mut sync_calls = 0;
    let mut device_write_bytes = 0;
    let mut tenant_rates = Vec::new();
    let mut shards_json = Vec::new();
    for (index, (reader, writer, io)) in results.into_iter().enumerate() {
        reads.merge(&reader);
        writes.merge(&writer);
        for lane in 0..2 {
            let stat = if lane == 0 { &reader } else { &writer };
            ensure!(
                stat.complete + stat.errors + refused[index][lane] + expired[index][lane]
                    == totals[index][lane]
            );
            for (tenant, &offered) in tenant_offered[index][lane].iter().enumerate() {
                if offered != 0 {
                    tenant_rates.push((
                        index,
                        lane,
                        tenant,
                        offered,
                        stat.tenants_in_window[tenant],
                    ));
                }
            }
        }
        if let Some(io) = io {
            sync_calls += io.sync_calls;
            disk_sync_ns += io.sync_ns;
            device_write_bytes += io.bytes_written;
        }
        shards_json.push(json!({
            "shard": index + 1, "read": reader.report(totals[index][0], refused[index][0], expired[index][0], seconds),
            "write": writer.report(totals[index][1], refused[index][1], expired[index][1], seconds), "redb_backend_io": io,
        }));
    }
    let fairness = |lane| {
        let rates = tenant_rates
            .iter()
            .filter(|row| row.1 == lane)
            .map(|row| row.4 as f64 / row.3 as f64)
            .collect::<Vec<_>>();
        let sum: f64 = rates.iter().sum();
        let square: f64 = rates.iter().map(|rate| rate * rate).sum();
        (square > 0.).then(|| sum * sum / (rates.len() as f64 * square))
    };
    let total = |rows: &Vec<[u64; 2]>, lane: usize| rows.iter().map(|row| row[lane]).sum::<u64>();
    Ok(json!({
        "seconds": seconds,"rate":config.rate,"read_pct":config.read_pct,"pattern":config.pattern,
        "shards":count,"partitions_per_shard":PARTITIONS,"tenants_per_shard":PARTITIONS/2,
        "seed":config.seed,"batch":config.batch,"queue_per_shard_per_lane":QUEUE,
        "read":reads.report(total(&totals,0),total(&refused,0),total(&expired,0),seconds),
        "write":writes.report(total(&totals,1),total(&refused,1),total(&expired,1),seconds),
        "generator_lag":generator_lag.report(),
        "seconds_with_both_lanes_completing": reads.completions_by_second.keys()
            .filter(|second| writes.completions_by_second.contains_key(second)).count(),
        "shard_results":shards_json,"tenant_counts_shard_lane_tenant_offered_completed":tenant_rates,
        "read_fairness_jain_completion_fraction":fairness(0),"write_fairness_jain_completion_fraction":fairness(1),
        "redb_backend_sync_calls":(sync_calls!=0).then_some(sync_calls),
        "redb_backend_sync_ns":(sync_calls!=0).then_some(disk_sync_ns),
        "redb_backend_write_bytes":(sync_calls!=0).then_some(device_write_bytes),
        "seeded_file_bytes":seeded_bytes,"file_bytes_before_drain":end_bytes,"closed_file_bytes":sizes(root)?,
    }))
}
