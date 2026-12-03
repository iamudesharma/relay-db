//! Open-loop scheduling. Arrivals run on a clock independent of worker progress.
use std::{
    collections::BTreeMap,
    fmt,
    path::Path,
    sync::{
        Mutex,
        mpsc::{self, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    io::Counters,
    native::{PARTITIONS, PHASES, Profile, ROWS, Write},
};

const QUEUE: usize = 32;
const HISTOGRAM: usize = 64 * 16;
const READ_EVENT_LIMIT: usize = 256;
const SLOW_READ: Duration = Duration::from_millis(20);
const SLOW_WRITE: Duration = Duration::from_millis(50);

pub type ReadWorker = Box<dyn FnMut(u64, u64, bool) -> Result<Option<Value>> + Send>;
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

#[derive(Clone, Copy)]
pub struct ReadQueue {
    capacity: usize,
    origin: Option<Instant>,
}

impl Default for ReadQueue {
    fn default() -> Self {
        Self {
            capacity: QUEUE,
            origin: None,
        }
    }
}

impl ReadQueue {
    pub fn new(capacity: usize, origin: Option<Instant>) -> Result<Self> {
        ensure!(
            matches!(capacity, QUEUE | 64),
            "read queue must be 32 or 64"
        );
        Ok(Self { capacity, origin })
    }

    pub fn diagnostic(self) -> bool {
        self.origin.is_some()
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadStage {
    Authentication,
    PointRead,
}

impl fmt::Display for ReadStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Authentication => "read authentication",
            Self::PointRead => "point read",
        })
    }
}

#[derive(Clone, Copy, Default, Serialize)]
struct ReaderActivity {
    active_arrival_key: Option<u64>,
    last_dequeued_ns: Option<u64>,
    last_finished_ns: Option<u64>,
}

struct ReadTrace {
    origin: Instant,
    activity: Mutex<ReaderActivity>,
}

impl ReadTrace {
    fn new(origin: Instant) -> Self {
        Self {
            origin,
            activity: Mutex::new(ReaderActivity::default()),
        }
    }

    fn ns(&self, instant: Instant) -> u64 {
        instant.duration_since(self.origin).as_nanos() as u64
    }

    fn started(&self, arrival: Arrival, at: Instant) {
        let mut activity = self.activity.lock().expect("reader activity");
        activity.active_arrival_key = Some(arrival.key);
        activity.last_dequeued_ns = Some(self.ns(at));
    }

    fn finished(&self, at: Instant) {
        let mut activity = self.activity.lock().expect("reader activity");
        activity.active_arrival_key = None;
        activity.last_finished_ns = Some(self.ns(at));
    }

    fn generator_event(&self, arrival: Arrival, observed: Instant) -> GeneratorReadEvent {
        let activity = self.activity.lock().expect("reader activity");
        GeneratorReadEvent {
            arrival_key: arrival.key,
            due_ns: self.ns(arrival.due),
            attempted_ns: self.ns(arrival.enqueued),
            observed_ns: self.ns(observed),
            reader_sampled_ns: self.ns(Instant::now()),
            reader: *activity,
        }
    }
}

#[derive(Clone, Copy)]
enum WorkerTrace<'a> {
    Read(&'a ReadTrace),
    Write(Instant),
}

impl WorkerTrace<'_> {
    fn slow(self, elapsed: Duration) -> bool {
        elapsed
            >= match self {
                Self::Read(_) => SLOW_READ,
                Self::Write(_) => SLOW_WRITE,
            }
    }

    fn event(self, arrival: Arrival, dequeued: Instant, finished: Instant) -> WorkerEvent {
        let origin = match self {
            Self::Read(trace) => trace.origin,
            Self::Write(origin) => origin,
        };
        let ns = |instant: Instant| instant.duration_since(origin).as_nanos() as u64;
        WorkerEvent {
            arrival_key: arrival.key,
            due_ns: ns(arrival.due),
            enqueued_ns: ns(arrival.enqueued),
            dequeued_ns: ns(dequeued),
            finished_ns: ns(finished),
        }
    }
}

#[derive(Serialize)]
struct GeneratorReadEvent {
    arrival_key: u64,
    due_ns: u64,
    attempted_ns: u64,
    observed_ns: u64,
    reader_sampled_ns: u64,
    reader: ReaderActivity,
}

#[derive(Clone, Copy, Serialize)]
struct WorkerEvent {
    arrival_key: u64,
    due_ns: u64,
    enqueued_ns: u64,
    dequeued_ns: u64,
    finished_ns: u64,
}

#[derive(Serialize)]
struct ReadFailure {
    #[serde(flatten)]
    timing: WorkerEvent,
    stage: Option<ReadStage>,
    reason: &'static str,
}

fn read_failure_reason(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<relay_core::Error>() {
        Some(relay_core::Error::Overloaded) => "runtime_overloaded_origin_unavailable",
        Some(relay_core::Error::ShardUnavailable) => "runtime_shard_unavailable",
        Some(relay_core::Error::WorkerStopped) => "runtime_worker_stopped",
        Some(relay_core::Error::Unauthorized | relay_core::Error::Forbidden) => "access_denied",
        Some(relay_core::Error::Io(_) | relay_core::Error::Storage(_)) => "runtime_storage_error",
        Some(relay_core::Error::StorageFull) => "runtime_storage_full",
        _ => "other_worker_error",
    }
}

#[derive(Default)]
struct GeneratorReadEvents {
    full: Vec<GeneratorReadEvent>,
    expired: Vec<GeneratorReadEvent>,
}

fn retain_event<T>(events: &mut Vec<T>, capture: impl FnOnce() -> T) {
    if events.len() < READ_EVENT_LIMIT {
        events.push(capture());
    }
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
        let bins = self
            .0
            .iter()
            .enumerate()
            .filter_map(|(bucket, &count)| {
                if count == 0 {
                    return None;
                }
                let base = 1_u64 << (bucket / 16);
                let step = (base / 16).max(1);
                let upper = base.saturating_add(((bucket % 16) as u64 + 1) * step - 1);
                Some([upper, count])
            })
            .collect::<Vec<_>>();
        json!({"p50_us":self.percentile(50),"p95_us":self.percentile(95),"p99_us":self.percentile(99),"bins_upper_ns_count":bins})
    }
}

#[derive(Default)]
struct WorkerStats {
    correlated_reads: Vec<(u64, Value)>,
    slow_events: Vec<WorkerEvent>,
    slow_count: u64,
    read_failures: Vec<ReadFailure>,
    read_failure_reasons: BTreeMap<&'static str, u64>,
    complete: u64,
    complete_at_or_above_50ms: u64,
    in_window: u64,
    errors: u64,
    first_error: Option<String>,
    records_in_window: u64,
    payload: u64,
    attributed: [u64; PHASES.len()],
    tenants_in_window: [u64; PARTITIONS / 2],
    completions_by_second: BTreeMap<u64, u64>,
    errors_by_second: BTreeMap<u64, u64>,
    latency: Histogram,
    generator: Histogram,
    queue: Histogram,
    service: Histogram,
}

impl WorkerStats {
    fn keep_sample(&mut self, ns: u64, sample: Value) {
        self.correlated_reads.push((ns, sample));
        self.correlated_reads
            .sort_unstable_by_key(|s| std::cmp::Reverse(s.0));
        self.correlated_reads.truncate(8);
    }

    fn merge(&mut self, other: &Self) {
        for (ns, sample) in &other.correlated_reads {
            self.keep_sample(*ns, sample.clone());
        }
        if !other.slow_events.is_empty() {
            self.slow_events.extend(&other.slow_events);
            self.slow_events
                .sort_unstable_by_key(|event| event.finished_ns);
            self.slow_events.truncate(READ_EVENT_LIMIT);
        }
        self.slow_count += other.slow_count;
        self.complete += other.complete;
        self.complete_at_or_above_50ms += other.complete_at_or_above_50ms;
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
        for (&second, &count) in &other.errors_by_second {
            *self.errors_by_second.entry(second).or_default() += count;
        }
        self.latency.merge(&other.latency);
        self.generator.merge(&other.generator);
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
            "slowest_sampled_reads_ns": self.correlated_reads.iter().map(|(_, sample)| sample).collect::<Vec<_>>(),
            "offered": intended, "queue_refused": refused, "scheduler_expired": expired, "completed": self.complete,
            "completed_at_or_above_50ms": self.complete_at_or_above_50ms,
            "completed_in_window": self.in_window, "completions_by_second": self.completions_by_second, "completed_during_drain": self.complete - self.in_window,
            "worker_errors": self.errors, "first_error": self.first_error,
            "requests_per_second": self.in_window as f64 / seconds,
            "records_per_second": self.records_in_window as f64 / seconds,
            "scheduled_to_completion": self.latency.report(), "generator_lag": self.generator.report(), "queue_wait": self.queue.report(),
            "service": self.service.report(), "phase_ns": phases, "logical_payload_bytes": self.payload,
        })
    }
}

fn consume(
    mut next: impl FnMut() -> Option<Arrival>,
    mut operation: impl FnMut(Arrival) -> Result<(u64, Option<Profile>, Option<Value>)>,
    start: Instant,
    deadline: Instant,
    worker_trace: Option<WorkerTrace<'_>>,
) -> WorkerStats {
    let mut stats = WorkerStats::default();
    while let Some(arrival) = next() {
        let dequeued = Instant::now();
        if let Some(WorkerTrace::Read(trace)) = worker_trace {
            trace.started(arrival, dequeued);
        }
        let outcome = operation(arrival);
        let finished = Instant::now();
        if let Some(WorkerTrace::Read(trace)) = worker_trace {
            trace.finished(finished);
        }
        match outcome {
            Ok((records, profile, sample)) => {
                let elapsed = finished.duration_since(arrival.due);
                let generator = arrival.enqueued.duration_since(arrival.due);
                if let Some(trace) = worker_trace
                    && trace.slow(elapsed)
                {
                    stats.slow_count += 1;
                    retain_event(&mut stats.slow_events, || {
                        trace.event(arrival, dequeued, finished)
                    });
                }
                if let Some(mut sample) = sample {
                    let ns = elapsed.as_nanos() as u64;
                    sample["arrival_key"] = json!(arrival.key);
                    sample["end_to_end"] = json!(ns);
                    sample["generator_lag"] = json!(generator.as_nanos() as u64);
                    sample["harness_queue"] =
                        json!(dequeued.duration_since(arrival.enqueued).as_nanos() as u64);
                    sample["service"] = json!(finished.duration_since(dequeued).as_nanos() as u64);
                    if let Some(trace) = worker_trace {
                        sample["timestamps"] = json!(trace.event(arrival, dequeued, finished));
                    }
                    stats.keep_sample(ns, sample);
                }
                stats.complete += 1;
                stats.complete_at_or_above_50ms += u64::from(elapsed >= SLOW_WRITE);
                if finished < deadline {
                    let second = finished.duration_since(start).as_secs();
                    *stats.completions_by_second.entry(second).or_default() += 1;
                    stats.in_window += 1;
                    stats.records_in_window += records;
                    stats.tenants_in_window[arrival.scope as usize / 2] += 1;
                }
                stats.latency.record(elapsed.as_nanos() as u64);
                stats.generator.record(generator.as_nanos() as u64);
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
                if finished < deadline {
                    *stats
                        .errors_by_second
                        .entry(finished.duration_since(start).as_secs())
                        .or_default() += 1;
                }
                if let Some(trace @ WorkerTrace::Read(_)) = worker_trace {
                    let reason = read_failure_reason(&error);
                    *stats.read_failure_reasons.entry(reason).or_default() += 1;
                    retain_event(&mut stats.read_failures, || ReadFailure {
                        timing: trace.event(arrival, dequeued, finished),
                        stage: error.downcast_ref::<ReadStage>().copied(),
                        reason,
                    });
                }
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
    run_with_read_queue(shards, config, root, ReadQueue::default())
}

pub fn run_with_read_queue(
    shards: Vec<Shard>,
    config: Config,
    root: &Path,
    read_queue: ReadQueue,
) -> Result<Value> {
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
    let mut accepted_by_second = BTreeMap::<u64, [u64; 2]>::new();
    let read_traces = read_queue.origin.map(|origin| {
        (0..count)
            .map(|_| ReadTrace::new(origin))
            .collect::<Vec<_>>()
    });
    let mut generator_read_events = read_queue.origin.map(|_| {
        (0..count)
            .map(|_| GeneratorReadEvents::default())
            .collect::<Vec<_>>()
    });
    let seeded_bytes = sizes(root)?;
    let start = Instant::now() + Duration::from_millis(100);
    let deadline = start + configured;
    let (results, end_bytes) = thread::scope(|group| -> Result<_> {
        let mut targets = Vec::new();
        let mut joins = Vec::new();
        for (
            index,
            Shard {
                mut read,
                write,
                counters,
            },
        ) in shards.into_iter().enumerate()
        {
            let baseline = counters.as_ref().map(|io| io.snapshot());
            let (read_tx, read_rx) = mpsc::sync_channel(read_queue.capacity);
            let (write_tx, write_rx) = mpsc::sync_channel(QUEUE);
            targets.push([read_tx, write_tx]);
            let read_trace = read_traces.as_ref().map(|traces| &traces[index]);
            let reader = group.spawn(move || {
                consume(
                    || read_rx.recv().ok(),
                    |job| {
                        let sample = read(job.scope, job.id, job.key.is_multiple_of(64))?;
                        Ok((1, None, sample))
                    },
                    start,
                    deadline,
                    read_trace.map(WorkerTrace::Read),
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
                                Ok((config.batch, Some(profile), None))
                            },
                            start,
                            deadline,
                            read_queue.origin.map(WorkerTrace::Write),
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
            let arrival = Arrival {
                due,
                enqueued: now,
                scope,
                key: i + 1,
                id,
            };
            if now >= deadline {
                expired[shard][lane] += 1;
                if lane == 0
                    && let Some((events, traces)) =
                        generator_read_events.as_mut().zip(read_traces.as_ref())
                {
                    retain_event(&mut events[shard].expired, || {
                        traces[shard].generator_event(arrival, now)
                    });
                }
                continue;
            }
            match targets[shard][lane].try_send(arrival) {
                Ok(()) => {
                    accepted_by_second
                        .entry(now.duration_since(start).as_secs())
                        .or_default()[lane] += 1
                }
                Err(TrySendError::Full(_)) => {
                    refused[shard][lane] += 1;
                    if lane == 0
                        && let Some((events, traces)) =
                            generator_read_events.as_mut().zip(read_traces.as_ref())
                    {
                        retain_event(&mut events[shard].full, || {
                            traces[shard].generator_event(arrival, Instant::now())
                        });
                    }
                }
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
    let mut read_events = Vec::new();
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
        if let Some(events) = &generator_read_events {
            let events = &events[index];
            read_events.push(json!({
                "shard": index + 1,
                "harness_queue_full": {"count": refused[index][0], "samples": events.full},
                "generator_expired": {"count": expired[index][0], "samples": events.expired},
                "worker_failure": {"count": reader.errors, "reasons": reader.read_failure_reasons, "samples": reader.read_failures},
                "slow_completion": {"count": reader.slow_count, "samples": reader.slow_events},
                "slow_write_completion": {"count": writer.slow_count, "samples": writer.slow_events},
            }));
        }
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
    // Include queued and executing operations. Attribute a successful enqueue to
    // its timestamp immediately before try_send, the same one carried by the job.
    let mut pending = [0u64; 2];
    let mut backlog = Vec::new();
    for second in 0..seconds.ceil() as u64 {
        let accepted = accepted_by_second.get(&second).copied().unwrap_or_default();
        for (lane, stats) in [&reads, &writes].into_iter().enumerate() {
            let finished = stats
                .completions_by_second
                .get(&second)
                .copied()
                .unwrap_or(0)
                + stats.errors_by_second.get(&second).copied().unwrap_or(0);
            pending[lane] = (pending[lane] + accepted[lane])
                .checked_sub(finished)
                .ok_or_else(|| anyhow::anyhow!("more completions than accepted arrivals"))?;
        }
        backlog.push(pending);
    }
    let mut result = json!({
        "seconds": seconds,"rate":config.rate,"read_pct":config.read_pct,"pattern":config.pattern,
        "shards":count,"partitions_per_shard":PARTITIONS,"tenants_per_shard":PARTITIONS/2,
        "seed":config.seed,"batch":config.batch,"queue_per_shard_per_lane":(read_queue.capacity == QUEUE).then_some(QUEUE),
        "read":reads.report(total(&totals,0),total(&refused,0),total(&expired,0),seconds),
        "write":writes.report(total(&totals,1),total(&refused,1),total(&expired,1),seconds),
        "generator_lag":generator_lag.report(),
        "outstanding_reads_writes_at_each_second_end":backlog,
        "seconds_with_both_lanes_completing": reads.completions_by_second.keys()
            .filter(|second| writes.completions_by_second.contains_key(second)).count(),
        "shard_results":shards_json,"tenant_counts_shard_lane_tenant_offered_completed":tenant_rates,
        "read_fairness_jain_completion_fraction":fairness(0),"write_fairness_jain_completion_fraction":fairness(1),
        "redb_backend_sync_calls":(sync_calls!=0).then_some(sync_calls),
        "redb_backend_sync_ns":(sync_calls!=0).then_some(disk_sync_ns),
        "redb_backend_write_bytes":(sync_calls!=0).then_some(device_write_bytes),
        "seeded_file_bytes":seeded_bytes,"file_bytes_before_drain":end_bytes,"closed_file_bytes":sizes(root)?,
    });
    if let Some(origin) = read_queue.origin {
        result["read_diagnostics"] = json!({
            "time_origin": "phase83_observations",
            "queue_window_start_ns": start.duration_since(origin).as_nanos() as u64,
            "read_queue_per_shard": read_queue.capacity,
            "write_queue_per_shard": QUEUE,
            "sample_limit_per_shard_per_event_type": READ_EVENT_LIMIT,
            "slow_completion_threshold_ns": SLOW_READ.as_nanos() as u64,
            "slow_write_completion_threshold_ns": SLOW_WRITE.as_nanos() as u64,
            "shards": read_events,
        });
    } else if read_queue.capacity != QUEUE {
        result["read_queue_per_shard"] = json!(read_queue.capacity);
        result["write_queue_per_shard"] = json!(QUEUE);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arrival(due: Instant, enqueued: Instant, key: u64) -> Arrival {
        Arrival {
            due,
            enqueued,
            scope: 0,
            key,
            id: 0,
        }
    }

    #[test]
    fn read_queue_depth_is_explicitly_bounded() {
        assert_eq!(ReadQueue::default().capacity, 32);
        assert!(ReadQueue::new(32, None).is_ok());
        assert!(ReadQueue::new(64, None).is_ok());
        assert!(ReadQueue::new(0, None).is_err());
        assert!(ReadQueue::new(65, None).is_err());
    }

    #[test]
    fn full_read_queue_trace_records_the_attempt_and_reader_activity() {
        let origin = Instant::now();
        let trace = ReadTrace::new(origin);
        let in_service = arrival(origin, origin, 1);
        trace.started(in_service, origin);
        let (tx, _rx) = mpsc::sync_channel(1);
        assert!(tx.try_send(arrival(origin, origin, 2)).is_ok());
        let refused = arrival(origin, Instant::now(), 3);
        assert!(matches!(tx.try_send(refused), Err(TrySendError::Full(_))));
        let event = trace.generator_event(refused, Instant::now());
        assert_eq!(event.arrival_key, 3);
        assert_eq!(event.due_ns, 0);
        assert!(event.attempted_ns <= event.observed_ns);
        assert!(event.observed_ns <= event.reader_sampled_ns);
        assert_eq!(event.reader.active_arrival_key, Some(1));
        assert_eq!(event.reader.last_finished_ns, None);
    }

    #[test]
    fn read_diagnostics_preserve_typed_worker_outcomes_and_slow_stage_timestamps() {
        let now = Instant::now();
        let due = now - SLOW_READ;
        let trace = ReadTrace::new(due);
        let mut jobs = [arrival(due, now, 1), arrival(now, now, 2)].into_iter();
        let stats = consume(
            || jobs.next(),
            |job| {
                if job.key == 1 {
                    Ok((1, None, None))
                } else {
                    Err(anyhow::Error::new(relay_core::Error::Overloaded)
                        .context(ReadStage::PointRead))
                }
            },
            due,
            now + Duration::from_secs(1),
            Some(WorkerTrace::Read(&trace)),
        );
        assert_eq!(stats.complete, 1);
        assert_eq!(stats.slow_count, 1);
        let event = &stats.slow_events[0];
        assert_eq!(event.arrival_key, 1);
        assert!(event.enqueued_ns >= SLOW_READ.as_nanos() as u64);
        assert!(event.enqueued_ns <= event.dequeued_ns);
        assert!(event.dequeued_ns <= event.finished_ns);
        assert_eq!(stats.errors, 1);
        assert_eq!(
            stats.read_failure_reasons["runtime_overloaded_origin_unavailable"],
            1
        );
        assert!(matches!(
            stats.read_failures[0].stage,
            Some(ReadStage::PointRead)
        ));
    }

    #[test]
    fn write_diagnostics_count_the_same_late_completions_as_the_existing_threshold() {
        let now = Instant::now();
        let due = now - SLOW_WRITE;
        let mut job = Some(arrival(due, now, 1));
        let stats = consume(
            || job.take(),
            |_| Ok((1, None, None)),
            due,
            now + Duration::from_secs(1),
            Some(WorkerTrace::Write(due)),
        );
        assert_eq!(stats.complete_at_or_above_50ms, 1);
        assert_eq!(stats.slow_count, stats.complete_at_or_above_50ms);
        assert_eq!(stats.slow_events[0].arrival_key, 1);
        assert!(stats.slow_events[0].finished_ns >= SLOW_WRITE.as_nanos() as u64);
    }

    #[test]
    fn diagnostic_log_keeps_a_bounded_number_of_samples() {
        let mut events = Vec::new();
        for index in 0..READ_EVENT_LIMIT * 2 {
            retain_event(&mut events, || index);
        }
        assert_eq!(events.len(), READ_EVENT_LIMIT);
        assert_eq!(events[READ_EVENT_LIMIT - 1], READ_EVENT_LIMIT - 1);
    }
}
