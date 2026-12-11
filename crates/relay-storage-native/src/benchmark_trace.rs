//! Bounded, explicitly enabled Native write traces for local benchmark fixtures.

use std::{
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const MAX_RECORDS: usize = 65_536;
pub const WAL_STALL_THRESHOLD: Duration = Duration::from_millis(16);
pub const WAL_SAMPLE_STRIDE: u64 = 64;
pub const COMMIT_STAGE_THRESHOLD: Duration = Duration::from_millis(8);
pub const COMMIT_WALL_THRESHOLD: Duration = Duration::from_millis(32);

static TRACE: OnceLock<Collector> = OnceLock::new();

struct Collector {
    mode: TraceMode,
    trace: Mutex<Trace>,
    filtered_wal: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TraceMode {
    #[default]
    Full,
    WalStalls,
}

/// A process-local trace. Every instant uses the same clock as the caller's
/// `Instant` anchor. Shard numbers are one-based within a shared WAL domain.
#[derive(Debug, Default)]
pub struct Trace {
    pub records: Vec<Record>,
    pub dropped: usize,
    pub mode: TraceMode,
    pub filtered_wal: usize,
}

#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "keep bounded benchmark records inline without per-commit allocation"
)]
pub enum Record {
    Commit(Commit),
    Maintenance(Maintenance),
    Wal(Wal),
    WalSuccessor(WalSuccessor),
}

/// A shard commit group up to the point where its results are released.
#[derive(Debug)]
pub struct Commit {
    pub shard: u32,
    pub transactions: usize,
    pub first_sequence: u64,
    pub first_queued: Instant,
    pub started: Instant,
    pub wal_started: Instant,
    pub wal_finished: Instant,
    pub finished: Instant,
    pub prepare: Duration,
    pub stage: Duration,
    pub serialize: Duration,
    pub checkpoint_wait: Duration,
    pub writeback: Duration,
    pub writeback_detail: Writeback,
    pub publish: Duration,
}

/// Pre-WAL page I/O and dirty cache pressure for one foreground commit group.
#[derive(Debug)]
pub struct Writeback {
    pub started: Instant,
    pub dirty_limit: usize,
    pub dirty_before: usize,
    pub dirty_needed: usize,
    pub flush_limit: usize,
    pub staged_pages: usize,
    pub cache_probe: Duration,
    pub dirty_flush: PageWriteback,
    pub staged_write: PageWriteback,
}

impl Writeback {
    pub(crate) fn new(dirty_limit: usize, staged_pages: usize) -> Self {
        Self {
            started: Instant::now(),
            dirty_limit,
            dirty_before: 0,
            dirty_needed: 0,
            flush_limit: 0,
            staged_pages,
            cache_probe: Duration::ZERO,
            dirty_flush: PageWriteback::default(),
            staged_write: PageWriteback::default(),
        }
    }
}

/// Inclusive wall time, cache-lock intervals and positioned `Vfs` write calls.
#[derive(Clone, Copy, Debug, Default)]
pub struct PageWriteback {
    pub started: Option<Instant>,
    pub elapsed: Duration,
    pub pages: usize,
    pub positioned_writes: usize,
    pub positioned_write: Duration,
    pub max_positioned_write: Duration,
    pub cache_lock_wait: Duration,
    pub cache_lock_held: Duration,
    pub write_turns: usize,
    pub write_turn_wait: Duration,
    pub max_write_turn: Duration,
}

impl PageWriteback {
    pub(crate) fn begin(&mut self) {
        self.started = Some(Instant::now());
    }

    pub(crate) fn finish(&mut self) {
        self.elapsed = self
            .started
            .map_or(Duration::ZERO, |started| started.elapsed());
    }
}

/// Checkpoint intervals include the time until the committer observes the
/// result. Background checkpoints may overlap foreground commit groups.
#[derive(Debug)]
pub struct Maintenance {
    pub shard: u32,
    pub kind: &'static str,
    pub started: Instant,
    pub finished: Instant,
    pub forced: bool,
    pub succeeded: bool,
    pub data_sync: Duration,
    pub metadata_sync: Duration,
    pub wal_reset: Duration,
    pub checkpoint_detail: Option<CheckpointDetail>,
}

/// A checkpoint cut, its physical barriers, and its observation by the committer.
#[derive(Clone, Copy, Debug, Default)]
pub struct CheckpointDetail {
    pub sequence: u64,
    pub preparation_started: Option<Instant>,
    pub preparation_finished: Option<Instant>,
    pub release: Duration,
    pub dirty_flush: PageWriteback,
    pub allocator: Duration,
    pub freelist: Duration,
    pub worker_started: Option<Instant>,
    pub worker_finished: Option<Instant>,
    pub data_sync_started: Option<Instant>,
    pub metadata_write_started: Option<Instant>,
    pub metadata_write: Duration,
    pub metadata_sync_started: Option<Instant>,
    pub completion_started: Option<Instant>,
    pub publication_started: Option<Instant>,
    pub publication_finished: Option<Instant>,
}

#[derive(Debug)]
pub struct WalMember {
    pub shard: u32,
    pub transactions: usize,
    pub queued: Instant,
    pub prepare: Duration,
}

/// Work in the shared coordinator through the durable point, before releasing
/// per-shard acknowledgements. `formed` marks the start of persistence work.
#[derive(Debug)]
pub struct Wal {
    pub barrier_number: u64,
    pub members: Vec<WalMember>,
    pub received: Instant,
    pub formed: Instant,
    pub framing_started: Instant,
    pub append_started: Instant,
    pub sync_started: Instant,
    pub sync_finished: Instant,
    pub finished: Instant,
    pub bytes: u64,
    pub rotation: Duration,
    pub reclaim: Duration,
}

/// Inclusive creation and sync interval for a prepared successor segment.
#[derive(Debug)]
pub struct WalSuccessor {
    pub segment: u64,
    pub started: Instant,
    pub finished: Instant,
    pub succeeded: bool,
}

/// Enable complete write tracing for a short probe.
pub fn enable() {
    enable_mode(TraceMode::Full);
}

/// Keep checkpoints, successor preparations, slow commits and slow WAL
/// barriers, plus a fixed stride of WAL barriers regardless of duration.
pub fn enable_wal_stalls() {
    enable_mode(TraceMode::WalStalls);
}

fn enable_mode(mode: TraceMode) {
    TRACE.get_or_init(|| Collector {
        mode,
        trace: Mutex::new(Trace::default()),
        filtered_wal: AtomicUsize::new(0),
    });
}

/// Drain the bounded trace. Close the benchmark database before calling
/// this to include records from all worker threads.
pub fn take() -> Trace {
    TRACE.get().map_or_else(Trace::default, |collector| {
        let mut trace = std::mem::take(&mut *collector.trace.lock().expect("benchmark trace"));
        trace.mode = collector.mode;
        trace.filtered_wal = collector.filtered_wal.swap(0, Ordering::Relaxed);
        trace
    })
}

pub(crate) fn enabled() -> bool {
    TRACE.get().is_some()
}

pub(crate) fn wal_stalls_enabled() -> bool {
    TRACE
        .get()
        .is_some_and(|trace| trace.mode == TraceMode::WalStalls)
}

pub(crate) fn record_wal(
    barrier_number: u64,
    sync: Duration,
    coordinator_maintenance: bool,
    make_record: impl FnOnce() -> Wal,
) {
    if let Some(collector) = TRACE.get() {
        if collector.mode == TraceMode::WalStalls
            && sync <= WAL_STALL_THRESHOLD
            && !barrier_number.is_multiple_of(WAL_SAMPLE_STRIDE)
            && !coordinator_maintenance
        {
            collector.filtered_wal.fetch_add(1, Ordering::Relaxed);
            return;
        }
        collector.record(|| Record::Wal(make_record()));
    }
}

pub(crate) fn record_commit(commit: Commit) {
    if let Some(collector) = TRACE.get()
        && (collector.mode == TraceMode::Full
            || commit.stage > COMMIT_STAGE_THRESHOLD
            || commit.finished.duration_since(commit.started) > COMMIT_WALL_THRESHOLD)
    {
        collector.record(|| Record::Commit(commit));
    }
}

pub(crate) fn record(make_record: impl FnOnce() -> Record) {
    if let Some(collector) = TRACE.get() {
        collector.record(make_record);
    }
}

impl Collector {
    fn record(&self, make_record: impl FnOnce() -> Record) {
        let mut trace = self.trace.lock().expect("benchmark trace");
        if trace.records.len() < MAX_RECORDS {
            trace.records.push(make_record());
        } else {
            trace.dropped = trace.dropped.saturating_add(1);
        }
    }
}
