use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{
    MemoryBudget, MemoryClass, Result,
    btree::{self, Txn},
    budget::MemoryReservation,
    error::Error,
    page::{Page, PageId},
    pager::{CheckpointWriteback, Pager},
    vfs::{FileIoCounters, FileIoStats, MeteredVfs, Vfs, open_file, open_locked_data},
    wal::{self, CheckpointPosition, Wal, WalCommitStats},
};

#[cfg(feature = "benchmark-trace")]
use crate::benchmark_trace;

const MAX_PRESSURE_WRITEBACK_HEADROOM_PAGES: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Voice,
    Realtime,
    Bulk,
}

/// Opt-in checkpoint scheduling. The default uses immediate checkpoints.
#[derive(Clone, Copy, Debug, Default)]
pub struct CheckpointSchedule {
    /// Maximum pages written during an idle slice. Zero disables idle writeback.
    pub idle_writeback_pages: usize,
    /// Bound how long a ready checkpoint may defer to queued foreground work.
    pub max_deferral: Duration,
    /// Maximum local WAL bytes, including an incoming group. Shared domains
    /// additionally enforce their own physical segment and retention limits.
    pub max_wal_bytes: Option<u64>,
    /// Stagger soft thresholds by up to 25% below the configured values.
    pub shard_seed: Option<u64>,
    /// Allow an ordinary shared-WAL checkpoint to flush its dirty pages and run
    /// both ordered barriers off its committer while newer commits fit in cache.
    pub background_sync: bool,
    /// Keep WAL-backed versions dirty until checkpoint or cache pressure.
    /// Under pressure, write leaf and overflow pages before hot internal pages.
    pub coalesce_dirty: bool,
}

impl CheckpointSchedule {
    pub fn foreground_aware(shard_id: u64) -> Self {
        Self {
            idle_writeback_pages: 32,
            max_deferral: Duration::from_millis(25),
            max_wal_bytes: Some(64 * 1024 * 1024),
            shard_seed: Some(shard_id),
            background_sync: false,
            coalesce_dirty: false,
        }
    }

    pub fn for_shard(mut self, shard_id: u64) -> Self {
        if self.shard_seed.is_some() {
            self.shard_seed = Some(shard_id);
        }
        self
    }

    fn soft_threshold(self, configured: u64) -> u64 {
        let Some(id) = self.shard_seed else {
            return configured;
        };
        // Fold sequential physical IDs onto different fractions of the range.
        let fraction = id.wrapping_mul(0x9e3779b97f4a7c15) >> 56;
        let adjustment = (u128::from(configured) * u128::from(fraction) / 1024) as u64;
        configured - adjustment
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub cache_pages: usize,
    /// Maximum WAL-backed data pages retained until flush. Zero selects write-through.
    pub dirty_cache_pages: usize,
    pub memory_budget: Option<Arc<MemoryBudget>>,
    pub max_pending_bytes: usize,
    pub max_snapshot_retained_pages: usize,
    pub max_group_delay: Duration,
    pub max_group_entries: usize,
    pub max_group_bytes: usize,
    pub max_queue: usize,
    pub per_tenant_queue: usize,
    pub per_tenant_group: usize,
    pub checkpoint_bytes: u64,
    pub checkpoint_transactions: u64,
    pub checkpoint_schedule: CheckpointSchedule,
}

impl Config {
    fn validate(&self) -> Result<()> {
        if self.max_group_delay > Duration::from_millis(2) {
            return Err(Error::Unsupported("group delay exceeds two milliseconds"));
        }
        if self.checkpoint_schedule.idle_writeback_pages > 32
            || self.checkpoint_schedule.max_deferral > Duration::from_secs(1)
            || self.checkpoint_schedule.max_wal_bytes == Some(0)
        {
            return Err(Error::Unsupported("invalid checkpoint scheduling limits"));
        }
        if self.max_pending_bytes == 0
            || self.max_snapshot_retained_pages == 0
            || self.max_group_entries == 0
            || self.max_group_bytes == 0
            || self.max_queue == 0
            || self.per_tenant_queue == 0
            || self.per_tenant_group == 0
        {
            return Err(Error::Unsupported(
                "commit and queue limits must be nonzero",
            ));
        }
        Ok(())
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cache_pages: 4096,
            dirty_cache_pages: 0,
            memory_budget: None,
            max_pending_bytes: 16 * 1024 * 1024,
            max_snapshot_retained_pages: 16_384,
            max_group_delay: Duration::ZERO,
            max_group_entries: 32,
            max_group_bytes: 2 * 1024 * 1024,
            max_queue: 512,
            per_tenant_queue: 128,
            per_tenant_group: 4,
            checkpoint_bytes: 16 * 1024 * 1024,
            checkpoint_transactions: 8192,
            checkpoint_schedule: CheckpointSchedule::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct CommitOptions {
    pub priority: Priority,
    pub tenant: String,
}

impl Default for CommitOptions {
    fn default() -> Self {
        Self {
            priority: Priority::Realtime,
            tenant: "default".into(),
        }
    }
}

impl CommitOptions {
    pub fn new(priority: Priority, tenant: impl Into<String>) -> Self {
        Self {
            priority,
            tenant: tenant.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitOutcome {
    pub sequence: u64,
}

#[derive(Clone, Debug)]
enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    /// Compare-and-swap precondition, evaluated against the transaction's
    /// starting state. It emits no write.
    Expect(Vec<u8>, Option<Vec<u8>>),
}

#[derive(Clone, Debug, Default)]
pub struct WriteBatch {
    ops: Vec<Op>,
    bytes: usize,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        let key = key.into();
        let value = value.into();
        self.bytes = self
            .bytes
            .saturating_add(key.capacity())
            .saturating_add(value.capacity())
            .saturating_add(size_of::<Op>());
        self.ops.push(Op::Put(key, value));
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) {
        let key = key.into();
        self.bytes = self
            .bytes
            .saturating_add(key.capacity())
            .saturating_add(size_of::<Op>());
        self.ops.push(Op::Delete(key));
    }

    /// Require `key` to have exactly `expected` at the start of the
    /// transaction. Conditions are evaluated before any of the batch's writes.
    pub fn expect(&mut self, key: impl Into<Vec<u8>>, expected: Option<Vec<u8>>) {
        let key = key.into();
        self.bytes = self
            .bytes
            .saturating_add(key.capacity())
            .saturating_add(expected.as_ref().map_or(0, Vec::capacity))
            .saturating_add(size_of::<Op>());
        self.ops.push(Op::Expect(key, expected));
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn estimated_bytes(&self) -> usize {
        self.bytes
            .saturating_add((self.ops.capacity() - self.ops.len()).saturating_mul(size_of::<Op>()))
    }
}

/// A read-only view of the committed root plus successful preceding group entries.
pub struct TransactionView<'a> {
    pager: &'a Pager,
    overlay: &'a HashMap<PageId, Arc<Page>>,
    root: Option<PageId>,
}

impl TransactionView<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        btree::get_view(self.pager, self.overlay, self.root, key)
    }
}

type Prepare = Box<dyn FnOnce(&TransactionView<'_>) -> Result<Option<WriteBatch>> + Send>;

/// A bounded logical transaction whose predicates are computed on the committer.
/// The callback runs on the writer and must neither panic nor re-enter the
/// engine. Returning None performs no write.
pub struct PreparedTransaction {
    pub options: CommitOptions,
    pub max_bytes: usize,
    prepare: Prepare,
}

impl PreparedTransaction {
    pub fn new(
        options: CommitOptions,
        max_bytes: usize,
        prepare: impl FnOnce(&TransactionView<'_>) -> Result<Option<WriteBatch>> + Send + 'static,
    ) -> Self {
        Self {
            options,
            max_bytes,
            prepare: Box::new(prepare),
        }
    }
}

type Deferred = (Pending, Result<Option<CommitOutcome>>);

// Only the existing queue mutex advances this cursor. A cursor is shared by
// the admitted members of one submission and disappears with the last member.
struct GroupPosition {
    index: usize,
    next: Arc<AtomicUsize>,
}

struct Pending {
    position: Option<GroupPosition>,
    batch: WriteBatch,
    prepare: Option<Prepare>,
    bytes: usize,
    options: CommitOptions,
    reply: mpsc::Sender<Result<Option<CommitOutcome>>>,
    reservation: Option<MemoryReservation>,
    #[cfg(feature = "benchmark-trace")]
    queued: Option<Instant>,
}

#[derive(Default)]
struct Queue {
    voice: VecDeque<Pending>,
    realtime: VecDeque<Pending>,
    bulk: VecDeque<Pending>,
    tenants: HashMap<String, usize>,
    total: usize,
    bytes: usize,
    closed: bool,
}

impl Queue {
    fn lane(&mut self, priority: Priority) -> &mut VecDeque<Pending> {
        match priority {
            Priority::Voice => &mut self.voice,
            Priority::Realtime => &mut self.realtime,
            Priority::Bulk => &mut self.bulk,
        }
    }

    fn push(&mut self, pending: Pending, config: &Config) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.total >= config.max_queue
            || pending.bytes > config.max_pending_bytes.saturating_sub(self.bytes)
        {
            return Err(Error::Overloaded);
        }
        let tenant = pending.options.tenant.clone();
        let count = self.tenants.get(&tenant).copied().unwrap_or(0);
        if count >= config.per_tenant_queue {
            return Err(Error::Overloaded);
        }
        *self.tenants.entry(tenant).or_default() += 1;
        self.total += 1;
        self.bytes += pending.bytes;
        #[cfg(feature = "benchmark-trace")]
        let pending = Pending {
            queued: benchmark_trace::enabled().then(Instant::now),
            ..pending
        };
        self.lane(pending.options.priority).push_back(pending);
        Ok(())
    }

    fn take_group(&mut self, config: &Config) -> Vec<Pending> {
        let mut selected = Vec::new();
        let mut bytes = 0usize;
        let mut counts: HashMap<String, usize> = HashMap::new();
        while selected.len() < config.max_group_entries {
            let pending = [Priority::Voice, Priority::Realtime, Priority::Bulk]
                .into_iter()
                .find_map(|priority| {
                    let lane = self.lane(priority);
                    let index = lane.iter().position(|pending| {
                        pending.position.as_ref().is_none_or(|position| {
                            position.index == position.next.load(Ordering::Relaxed)
                        }) && counts.get(&pending.options.tenant).copied().unwrap_or(0)
                            < config.per_tenant_group
                    })?;
                    if !selected.is_empty()
                        && lane[index].bytes > config.max_group_bytes.saturating_sub(bytes)
                    {
                        return None;
                    }
                    lane.remove(index)
                });
            let Some(mut pending) = pending else {
                break;
            };
            if let Some(position) = pending.position.take() {
                // One committer executes selected members in this vector's order.
                // Reconsider all lanes now that the next sibling is eligible.
                position.next.store(position.index + 1, Ordering::Relaxed);
            }
            bytes += pending.bytes;
            *counts.entry(pending.options.tenant.clone()).or_default() += 1;
            if let Some(count) = self.tenants.get_mut(&pending.options.tenant) {
                *count -= 1;
                if *count == 0 {
                    self.tenants.remove(&pending.options.tenant);
                }
            }
            self.total -= 1;
            self.bytes -= pending.bytes;
            selected.push(pending);
        }
        selected
    }
}

struct State {
    root: Option<PageId>,
    sequence: u64,
    active: BTreeMap<u64, (usize, Option<Arc<MemoryReservation>>)>,
    generation_charge: Option<Arc<MemoryReservation>>,
}

struct Staged {
    pending: Pending,
    sequence: u64,
    root: Option<PageId>,
    pages: Vec<(PageId, Arc<Page>)>,
    freed: Vec<PageId>,
    tree_writes: crate::TreeWriteStats,
    _staging: Option<MemoryReservation>,
    _wal_staging: Option<MemoryReservation>,
}

/// Cumulative time spent in native preparation and root publication.
#[derive(Clone, Copy, Debug, Default)]
pub struct GroupExecutionStats {
    /// Prepared-transaction callbacks evaluated against the shard view.
    pub prepare_ns: u64,
    /// Conditional checks and B+tree page staging, excluding callback time.
    pub transaction_stage_ns: u64,
    pub wal_serialize_ns: u64,
    pub publish_ns: u64,
    pub ambiguous_groups: u64,
    pub preparation_rejections: u64,
}

/// Work performed after opening the shard, including explicit and automatic
/// checkpoints. Pre-open recovery is included in the physical VFS counters.
#[derive(Clone, Copy, Debug, Default)]
pub struct CheckpointStats {
    pub completed: u64,
    pub failed: u64,
    pub backpressured: u64,
    pub write_refusals: u64,
    pub forced: u64,
    pub idle_writeback_batches: u64,
    pub idle_writeback_pages: u64,
    pub idle_writeback_ns: u64,
    pub pressure_writeback_pages: u64,
    pub pressure_writeback_internal_pages: u64,
    pub pressure_writeback_ns: u64,
    pub checkpoint_dirty_pages: u64,
    pub checkpoint_dirty_internal_pages: u64,
    pub checkpoint_pinned_pages: u64,
    pub freelist_pages: u64,
    /// Per-shard WAL bytes covered by successful checkpoints. Shared physical
    /// segment reclamation is reported separately by the domain.
    pub wal_reclaimed_bytes: u64,
    pub prepare_ns: u64,
    pub allocator_lock_ns: u64,
    pub data_sync_ns: u64,
    pub metadata_sync_ns: u64,
    pub wal_reset_ns: u64,
    pub total_ns: u64,
    pub max_ns: u64,
    pub deferred_ns: u64,
    pub foreground_requests_at_start: u64,
}

/// Approximate live engine allocations at the instant of observation.
/// Counts of pages, queued payloads and reservations may overlap.
#[derive(Clone, Copy, Debug, Default)]
pub struct WorkingSet {
    pub internal_cache_pages: usize,
    pub leaf_cache_pages: usize,
    pub overflow_cache_pages: usize,
    pub other_cache_pages: usize,
    pub dirty_cache_pages: usize,
    /// Cumulative uses of a reusable page-image allocation in this shard.
    pub page_image_reuses: u64,
    pub page_payload_reuses: u64,
    pub read_payload_reuses: u64,
    pub retired_dirty_images: u64,
    pub tree_writes: crate::TreeWriteStats,
    pub retired_pages: usize,
    pub free_pages: usize,
    pub page_id_high_water: PageId,
    pub allocator_reserved_bytes: usize,
    pub checkpoint_scratch_bytes: usize,
    pub queued_requests: usize,
    pub queued_request_bytes: usize,
    pub preparing_request_bytes: usize,
    pub staged_pages: usize,
    pub staged_wal_bytes: u64,
    pub active_snapshots: usize,
    pub local_wal_bytes: u64,
    pub checkpoint_frontier: u64,
    pub published_sequence: u64,
}

#[derive(Default)]
struct LiveGroup {
    request_bytes: AtomicUsize,
    pages: AtomicUsize,
    wal_bytes: AtomicU64,
}

struct ObserveGroup<'a>(&'a LiveGroup);

impl Drop for ObserveGroup<'_> {
    fn drop(&mut self) {
        self.0.wal_bytes.store(0, Ordering::Relaxed);
        self.0.pages.store(0, Ordering::Relaxed);
        self.0.request_bytes.store(0, Ordering::Relaxed);
    }
}

struct BackgroundCheckpoint {
    sequence: u64,
    commits: u64,
    wal_position: CheckpointPosition,
    started: Instant,
    worker: JoinHandle<(Result<()>, CheckpointSample)>,
}

#[derive(Clone, Copy, Default)]
struct CheckpointSample {
    stats: CheckpointStats,
    #[cfg(feature = "benchmark-trace")]
    detail: Option<benchmark_trace::CheckpointDetail>,
}

struct NotifyCheckpoint<'a>(&'a Inner);

impl Drop for NotifyCheckpoint<'_> {
    fn drop(&mut self) {
        let inner = self.0;
        let _queue = inner.queue.lock().expect("queue mutex poisoned");
        inner.checkpoint_ready.store(true, Ordering::Release);
        inner.wake.notify_one();
    }
}

struct Inner {
    pager: Arc<Pager>,
    config: Config,
    state: Mutex<State>,
    queue: Mutex<Queue>,
    wake: Condvar,
    wal: Mutex<Wal>,
    barrier_stats: Mutex<WalCommitStats>,
    poisoned: AtomicBool,
    prepare_ns: AtomicU64,
    transaction_stage_ns: AtomicU64,
    wal_serialize_ns: AtomicU64,
    publish_ns: AtomicU64,
    ambiguous_groups: AtomicU64,
    preparation_rejections: AtomicU64,
    #[cfg(test)]
    crash_before_ack: std::sync::atomic::AtomicU8,
    next_txn: AtomicU64,
    wal_bytes: AtomicU64,
    commits_since_checkpoint: AtomicU64,
    checkpoint_metrics: Mutex<CheckpointStats>,
    checkpoint_urgent: AtomicBool,
    checkpoint_requested: AtomicBool,
    checkpoint_ready: AtomicBool,
    checkpoint_frontier: AtomicU64,
    checkpoint_epoch: AtomicU64,
    publication_epoch: AtomicU64,
    checkpoint_waiters: Mutex<Vec<mpsc::Sender<Result<()>>>>,
    _cache_reservations: [Option<MemoryReservation>; 2],
    data_io: Arc<FileIoCounters>,
    wal_io: Arc<FileIoCounters>,
    live_group: LiveGroup,
    #[cfg(feature = "benchmark-trace")]
    trace_shard: std::sync::atomic::AtomicU32,
}

impl Inner {
    fn publish(&self, staged: &mut [Staged], generation_charge: Option<MemoryReservation>) {
        let mut state = self.state.lock().expect("state mutex poisoned");
        let last = staged.last().expect("publish at least one commit");
        state.root = last.root;
        state.sequence = last.sequence;
        state.generation_charge = generation_charge.map(Arc::new);
        let minimum_active = state.active.keys().next().copied().unwrap_or(u64::MAX);
        for entry in staged {
            self.pager
                .free_after(entry.sequence, std::mem::take(&mut entry.freed));
        }
        self.pager.release(minimum_active);
    }

    fn poison(&self) {
        self.poisoned.store(true, Ordering::SeqCst);
    }

    fn request_checkpoint(&self) {
        {
            // Serialize with the condvar's sleep transition. No WAL or pager
            // lock is needed for a shared coordinator to request progress.
            let queue = self.queue.lock().expect("queue mutex poisoned");
            if queue.closed || self.poisoned.load(Ordering::Acquire) {
                return;
            }
            self.checkpoint_urgent.store(true, Ordering::Release);
        }
        self.wake.notify_one();
    }

    fn checkpoint(&self, forced: bool, deferred: Duration, defer_reclaim: bool) -> Result<()> {
        let started = Instant::now();
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Poisoned);
        }
        let (root, sequence, minimum_active) = self.checkpoint_root();
        let mut sample = self.checkpoint_sample(forced, deferred);
        self.checkpoint_epoch.fetch_add(1, Ordering::AcqRel);
        let result = (|| {
            self.pager.checkpoint(
                root,
                sequence,
                minimum_active,
                &mut sample.stats,
                #[cfg(feature = "benchmark-trace")]
                sample.detail.as_mut(),
            )?;
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = sample.detail.as_mut() {
                let completed = Instant::now();
                detail.completion_started = Some(completed);
                detail.publication_started = Some(completed);
            }
            self.checkpoint_frontier.store(sequence, Ordering::Release);
            let began = Instant::now();
            let reset = self
                .wal
                .lock()
                .expect("WAL mutex poisoned")
                .reset(defer_reclaim);
            sample.stats.wal_reset_ns = began.elapsed().as_nanos() as u64;
            reset?;
            sample.stats.wal_reclaimed_bytes = self.wal_bytes.swap(0, Ordering::SeqCst);
            self.commits_since_checkpoint.store(0, Ordering::SeqCst);
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = sample.detail.as_mut() {
                detail.publication_finished = Some(Instant::now());
            }
            Ok(())
        })();
        #[cfg(feature = "benchmark-trace")]
        self.trace_maintenance("foreground_checkpoint", result.is_ok(), sample, started);
        self.record_checkpoint(&result, sample.stats, started);
        result
    }

    fn checkpoint_root(&self) -> (PageId, u64, u64) {
        let state = self.state.lock().expect("state mutex poisoned");
        (
            state.root.unwrap_or(0),
            state.sequence,
            state.active.keys().next().copied().unwrap_or(u64::MAX),
        )
    }

    fn checkpoint_sample(&self, forced: bool, deferred: Duration) -> CheckpointSample {
        CheckpointSample {
            stats: CheckpointStats {
                forced: u64::from(forced),
                deferred_ns: deferred.as_nanos() as u64,
                foreground_requests_at_start: self.queue.lock().expect("queue mutex poisoned").total
                    as u64,
                ..Default::default()
            },
            #[cfg(feature = "benchmark-trace")]
            detail: benchmark_trace::enabled().then(benchmark_trace::CheckpointDetail::default),
        }
    }

    fn start_background_checkpoint(
        self: &Arc<Self>,
        deferred: Duration,
    ) -> Result<Option<BackgroundCheckpoint>> {
        let Some(wal_position) = self
            .wal
            .lock()
            .expect("WAL mutex poisoned")
            .checkpoint_position()
        else {
            return Ok(None);
        };
        let started = Instant::now();
        let (root, sequence, minimum_active) = self.checkpoint_root();
        let commits = self.commits_since_checkpoint.load(Ordering::Acquire);
        let mut sample = self.checkpoint_sample(false, deferred);
        self.checkpoint_epoch.fetch_add(1, Ordering::AcqRel);
        let prepared = match self.pager.prepare_checkpoint(
            root,
            sequence,
            minimum_active,
            true,
            &mut sample.stats,
            #[cfg(feature = "benchmark-trace")]
            sample.detail.as_mut(),
        ) {
            Ok(prepared) => prepared,
            Err(error) => {
                let result = Err(error);
                #[cfg(feature = "benchmark-trace")]
                self.trace_maintenance("background_checkpoint", false, sample, started);
                self.record_checkpoint(&result, sample.stats, started);
                return result.map(|()| None);
            }
        };
        let inner = self.clone();
        let worker = thread::Builder::new()
            .name("relay-native-checkpoint".into())
            .spawn(move || {
                let _notify = NotifyCheckpoint(&inner);
                #[cfg(feature = "benchmark-trace")]
                if let Some(detail) = sample.detail.as_mut() {
                    detail.worker_started = Some(Instant::now());
                }
                let result = inner.pager.finish_checkpoint(
                    prepared,
                    &mut sample.stats,
                    #[cfg(feature = "benchmark-trace")]
                    sample.detail.as_mut(),
                );
                #[cfg(feature = "benchmark-trace")]
                if let Some(detail) = sample.detail.as_mut() {
                    detail.worker_finished = Some(Instant::now());
                }
                (result, sample)
            })
            .map_err(Error::from);
        let worker = match worker {
            Ok(worker) => worker,
            Err(error) => {
                let result = Err(error);
                #[cfg(feature = "benchmark-trace")]
                self.trace_maintenance("background_checkpoint", false, sample, started);
                self.record_checkpoint(&result, sample.stats, started);
                return result.map(|()| None);
            }
        };
        Ok(Some(BackgroundCheckpoint {
            sequence,
            commits,
            wal_position,
            started,
            worker,
        }))
    }

    fn finish_background_checkpoint(&self, pending: &mut Option<BackgroundCheckpoint>, wait: bool) {
        if pending.is_none() || !wait && !self.checkpoint_ready.load(Ordering::Acquire) {
            return;
        }
        let checkpoint = pending.take().expect("checkpoint pending");
        #[cfg(feature = "benchmark-trace")]
        let completion_started = benchmark_trace::enabled().then(Instant::now);
        let (result, mut sample) = checkpoint
            .worker
            .join()
            .unwrap_or_else(|_| (Err(Error::Poisoned), CheckpointSample::default()));
        #[cfg(feature = "benchmark-trace")]
        if let Some(detail) = sample.detail.as_mut() {
            detail.completion_started = completion_started;
        }
        self.checkpoint_ready.store(false, Ordering::Release);
        let result = result.and_then(|()| {
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = sample.detail.as_mut() {
                detail.publication_started = Some(Instant::now());
            }
            self.checkpoint_frontier
                .store(checkpoint.sequence, Ordering::Release);
            let began = Instant::now();
            let mut wal = self.wal.lock().expect("WAL mutex poisoned");
            let reclaimed = wal.checkpoint_prefix(checkpoint.wal_position);
            sample.stats.wal_reset_ns = began.elapsed().as_nanos() as u64;
            sample.stats.wal_reclaimed_bytes = reclaimed?;
            self.wal_bytes
                .store(wal.committed_bytes(), Ordering::Release);
            self.commits_since_checkpoint
                .fetch_sub(checkpoint.commits, Ordering::Relaxed);
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = sample.detail.as_mut() {
                detail.publication_finished = Some(Instant::now());
            }
            Ok(())
        });
        #[cfg(feature = "benchmark-trace")]
        self.trace_maintenance(
            "background_checkpoint",
            result.is_ok(),
            sample,
            checkpoint.started,
        );
        self.record_checkpoint(&result, sample.stats, checkpoint.started);
    }

    #[cfg(feature = "benchmark-trace")]
    fn trace_maintenance(
        &self,
        kind: &'static str,
        succeeded: bool,
        sample: CheckpointSample,
        started: Instant,
    ) {
        benchmark_trace::record(|| {
            benchmark_trace::Record::Maintenance(benchmark_trace::Maintenance {
                shard: self.trace_shard.load(Ordering::Relaxed),
                kind,
                started,
                finished: Instant::now(),
                forced: sample.stats.forced != 0,
                succeeded,
                data_sync: Duration::from_nanos(sample.stats.data_sync_ns),
                metadata_sync: Duration::from_nanos(sample.stats.metadata_sync_ns),
                wal_reset: Duration::from_nanos(sample.stats.wal_reset_ns),
                checkpoint_detail: sample.detail,
            })
        });
    }

    fn record_checkpoint(&self, result: &Result<()>, sample: CheckpointStats, started: Instant) {
        self.checkpoint_epoch.fetch_add(1, Ordering::Release);
        let mut metrics = self
            .checkpoint_metrics
            .lock()
            .expect("metrics mutex poisoned");
        let elapsed = started.elapsed().as_nanos() as u64;
        metrics.completed += u64::from(result.is_ok());
        metrics.failed += u64::from(result.is_err());
        metrics.backpressured += u64::from(matches!(result, Err(Error::Overloaded)));
        metrics.forced += sample.forced;
        metrics.checkpoint_dirty_pages += sample.checkpoint_dirty_pages;
        metrics.checkpoint_dirty_internal_pages += sample.checkpoint_dirty_internal_pages;
        metrics.checkpoint_pinned_pages += sample.checkpoint_pinned_pages;
        metrics.freelist_pages += sample.freelist_pages;
        metrics.wal_reclaimed_bytes += sample.wal_reclaimed_bytes;
        metrics.prepare_ns += sample.prepare_ns;
        metrics.allocator_lock_ns += sample.allocator_lock_ns;
        metrics.data_sync_ns += sample.data_sync_ns;
        metrics.metadata_sync_ns += sample.metadata_sync_ns;
        metrics.wal_reset_ns += sample.wal_reset_ns;
        metrics.total_ns += elapsed;
        metrics.max_ns = metrics.max_ns.max(elapsed);
        metrics.deferred_ns += sample.deferred_ns;
        metrics.foreground_requests_at_start += sample.foreground_requests_at_start;
        drop(metrics);
        if result
            .as_ref()
            .is_err_and(|e| !matches!(e, Error::Overloaded))
        {
            self.poison();
        }
    }

    fn writeback(
        &self,
        limit: usize,
        idle: bool,
        #[cfg(feature = "benchmark-trace")] trace: Option<&mut benchmark_trace::PageWriteback>,
    ) -> Result<()> {
        let began = Instant::now();
        self.checkpoint_epoch.fetch_add(1, Ordering::AcqRel);
        let prefer_leaf = !idle && self.config.checkpoint_schedule.coalesce_dirty;
        let result = self.pager.flush_dirty_at_most(
            limit,
            prefer_leaf,
            #[cfg(feature = "benchmark-trace")]
            trace,
        );
        self.checkpoint_epoch.fetch_add(1, Ordering::Release);
        #[cfg(feature = "benchmark-trace")]
        if idle {
            self.trace_maintenance(
                "idle_writeback",
                result.is_ok(),
                CheckpointSample::default(),
                began,
            );
        }
        let (written, internal) = result?;
        let elapsed = began.elapsed().as_nanos() as u64;
        let mut metrics = self
            .checkpoint_metrics
            .lock()
            .expect("metrics mutex poisoned");
        if idle {
            metrics.idle_writeback_batches += 1;
            metrics.idle_writeback_pages += written as u64;
            metrics.idle_writeback_ns += elapsed;
        } else {
            metrics.pressure_writeback_pages += written as u64;
            metrics.pressure_writeback_internal_pages += internal as u64;
            metrics.pressure_writeback_ns += elapsed;
        }
        Ok(())
    }

    fn serve_checkpoints(&self) -> Option<Result<()>> {
        if !self.checkpoint_requested.load(Ordering::Acquire) {
            return None;
        }
        let waiters = {
            let mut waiters = self
                .checkpoint_waiters
                .lock()
                .expect("checkpoint waiter mutex poisoned");
            if !self.checkpoint_requested.swap(false, Ordering::SeqCst) {
                return None;
            }
            std::mem::take(&mut *waiters)
        };
        let result = self.checkpoint(false, Duration::ZERO, false);
        for waiter in waiters {
            let _ = waiter.send(match &result {
                Ok(()) => Ok(()),
                Err(error) => Err(clone_error(error)),
            });
        }
        Some(result)
    }
}

struct EngineHandle {
    inner: Arc<Inner>,
    committer: Option<JoinHandle<()>>,
}

/// Correlated timings for one explicitly profiled point lookup.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadProfile {
    pub total: Duration,
    pub snapshot: Duration,
    pub snapshot_release: Duration,
    pub checkpoint_overlap: bool,
    pub publication_overlap: bool,
    pub reservation: Duration,
    pub dirty_hits: u64,
    pub internal_search: Duration,
    pub leaf_search: Duration,
    pub cache_lock_wait: Duration,
    pub cache_lookup: Duration,
    pub file_read_time: Duration,
    pub page_decode: Duration,
    pub key_search: Duration,
    pub materialize: Duration,
    pub pages: u64,
    pub internal_pages: u64,
    pub cache_hits: u64,
    pub internal_cache_hits: u64,
    pub file_reads: u64,
    pub file_bytes: u64,
    pub value_bytes: u64,
}

/// Native durable storage engine. Create one instance per physical shard.
pub struct Engine {
    handle: EngineHandle,
}

impl Engine {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_config(path, Config::default())
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: Config) -> Result<Self> {
        config.validate()?;
        let path = path.as_ref();
        let mut wal_path: PathBuf = path.as_os_str().to_os_string().into();
        let mut suffix = wal_path.as_os_str().to_os_string();
        suffix.push("-wal");
        wal_path = PathBuf::from(suffix);
        let namespace_changed = !path.try_exists()? || !wal_path.try_exists()?;
        let data = open_locked_data(path)?;
        crate::pager::verify_independent_wal(&data)?;
        let wal = open_file(&wal_path)?;
        let engine = Self::open_with_vfs(data, wal, config)?;
        if namespace_changed {
            crate::backup::sync_parent(path)?;
        }
        Ok(engine)
    }

    pub fn open_with_vfs(
        data: Arc<dyn Vfs>,
        wal_vfs: Arc<dyn Vfs>,
        config: Config,
    ) -> Result<Self> {
        Self::open_with_wal_binding(data, wal_vfs, config, None, None)
    }

    pub(crate) fn open_with_wal_binding(
        data: Arc<dyn Vfs>,
        wal_vfs: Arc<dyn Vfs>,
        config: Config,
        wal_binding: Option<[u8; 16]>,
        checkpoint_writeback: Option<Arc<CheckpointWriteback>>,
    ) -> Result<Self> {
        config.validate()?;
        if data.is_empty()? && !wal_vfs.is_empty()? {
            return Err(Error::Corrupt(
                "WAL exists without its initialized data file",
            ));
        }
        let cache_bytes = config
            .cache_pages
            .max(16)
            .checked_mul(crate::PAGE_SIZE + 160)
            .ok_or(Error::Unsupported("page-cache capacity overflow"))?;
        let dirty_bytes = config
            .dirty_cache_pages
            .checked_mul(crate::PAGE_SIZE + 160)
            .and_then(|bytes| {
                bytes.checked_add(config.dirty_cache_pages.min(32) * crate::PAGE_SIZE)
            })
            .ok_or(Error::Unsupported("page-cache capacity overflow"))?;
        let cache_reservations = if let Some(budget) = &config.memory_budget {
            [
                Some(budget.reserve_class(MemoryClass::PagerCache, cache_bytes)?),
                Some(budget.reserve_class(MemoryClass::DirtyPages, dirty_bytes)?),
            ]
        } else {
            [None, None]
        };
        let (data, data_io) = MeteredVfs::wrap(data);
        let (wal_vfs, wal_io) = MeteredVfs::wrap(wal_vfs);
        let pager = Arc::new(Pager::open(
            data,
            config.cache_pages,
            config.memory_budget.clone(),
            wal_binding,
            checkpoint_writeback,
        )?);
        let meta = pager.meta();
        let recovery = wal::inspect(&*wal_vfs)?;
        let mut root = (meta.root != 0).then_some(meta.root);
        let mut sequence = meta.sequence;
        let mut applied = 0usize;
        // Pages written by replayed commits are live even though the last
        // checkpoint's free list may predate their allocation. Pages freed by
        // an earlier replayed commit can be reallocated by a later one, so the
        // delta is resolved in commit order.
        let mut free_delta: std::collections::HashSet<PageId> = std::collections::HashSet::new();
        let mut written: std::collections::HashSet<PageId> = std::collections::HashSet::new();
        wal::replay(
            &*wal_vfs,
            config.memory_budget.as_ref(),
            |commit_sequence, commit_root, freed, images| {
                if commit_sequence <= meta.sequence {
                    return Ok(());
                }
                if sequence.checked_add(1) != Some(commit_sequence) {
                    return Err(Error::Corrupt("WAL commit sequence is not contiguous"));
                }
                // Incomplete group tails can contain full images for transactions
                // with no commit. Only committed images can extend the allocator.
                if let Some(high) = images.iter().map(|&(id, _)| id).max() {
                    pager.set_next_page(
                        high.checked_add(1)
                            .ok_or(Error::Corrupt("page id space exhausted"))?,
                    )?;
                }
                for bytes in freed.chunks_exact(4) {
                    let id = u32::from_le_bytes(bytes.try_into().expect("page id"));
                    if id < 2 || id >= pager.next_page() {
                        return Err(Error::Corrupt("invalid WAL retirement"));
                    }
                    free_delta.insert(id);
                }
                for &(id, offset) in images {
                    let mut image = [0; crate::PAGE_SIZE];
                    wal_vfs.read_at(offset, &mut image)?;
                    let page = Page::from_bytes(image)?;
                    pager.write_page(id, &page)?;
                    written.insert(id);
                    free_delta.remove(&id);
                }
                if commit_root != 0 {
                    pager.read_page(commit_root)?;
                }
                root = (commit_root != 0).then_some(commit_root);
                sequence = commit_sequence;
                applied += 1;
                Ok(())
            },
        )?;
        pager.exclude_free(&written);
        if !free_delta.is_empty() {
            pager.free_after(0, free_delta.into_iter().collect());
            pager.release(u64::MAX);
        }
        let mut wal = Wal::open(wal_vfs.clone(), config.memory_budget.is_some())?;
        if recovery.valid_end < recovery.bytes {
            wal_vfs.truncate(recovery.valid_end)?;
            wal_vfs.sync_all()?;
            wal = Wal::open(wal_vfs.clone(), config.memory_budget.is_some())?;
        }
        if applied > 0 || recovery.valid_end < recovery.bytes || recovery.valid_end > 0 {
            pager.checkpoint(
                root.unwrap_or(0),
                sequence,
                u64::MAX,
                &mut CheckpointStats::default(),
                #[cfg(feature = "benchmark-trace")]
                None,
            )?;
            wal.reset(false)?;
        }
        let wal_bytes = wal.bytes();
        let generation_charge = pager
            .reserve_class(MemoryClass::Snapshot, 192)?
            .map(Arc::new);
        let inner = Arc::new(Inner {
            pager,
            config,
            state: Mutex::new(State {
                root,
                sequence,
                active: BTreeMap::new(),
                generation_charge,
            }),
            queue: Mutex::new(Queue::default()),
            wake: Condvar::new(),
            wal: Mutex::new(wal),
            barrier_stats: Mutex::new(WalCommitStats::default()),
            poisoned: AtomicBool::new(false),
            prepare_ns: AtomicU64::new(0),
            transaction_stage_ns: AtomicU64::new(0),
            wal_serialize_ns: AtomicU64::new(0),
            publish_ns: AtomicU64::new(0),
            ambiguous_groups: AtomicU64::new(0),
            preparation_rejections: AtomicU64::new(0),
            #[cfg(test)]
            crash_before_ack: std::sync::atomic::AtomicU8::new(0),
            next_txn: AtomicU64::new(1),
            wal_bytes: AtomicU64::new(wal_bytes),
            commits_since_checkpoint: AtomicU64::new(0),
            checkpoint_metrics: Mutex::new(CheckpointStats::default()),
            checkpoint_urgent: AtomicBool::new(false),
            checkpoint_requested: AtomicBool::new(false),
            checkpoint_ready: AtomicBool::new(false),
            checkpoint_frontier: AtomicU64::new(sequence),
            checkpoint_epoch: AtomicU64::new(0),
            publication_epoch: AtomicU64::new(0),
            checkpoint_waiters: Mutex::new(Vec::new()),
            _cache_reservations: cache_reservations,
            data_io,
            wal_io,
            live_group: LiveGroup::default(),
            #[cfg(feature = "benchmark-trace")]
            trace_shard: std::sync::atomic::AtomicU32::new(0),
        });
        let committer = {
            let inner = inner.clone();
            thread::Builder::new()
                .name("relay-native-committer".into())
                .spawn(move || committer_loop(inner))
                .map_err(Error::Io)?
        };
        Ok(Self {
            handle: EngineHandle {
                inner,
                committer: Some(committer),
            },
        })
    }

    fn inner(&self) -> &Arc<Inner> {
        &self.handle.inner
    }

    #[cfg(all(feature = "benchmark-trace", feature = "shared-wal-research"))]
    pub(crate) fn set_trace_shard(&self, shard: u32) {
        self.inner().trace_shard.store(shard, Ordering::Relaxed);
    }

    #[cfg(all(test, feature = "shared-wal-research"))]
    pub(crate) fn checkpoint_writeback_waiters(&self) -> u64 {
        self.inner().pager.checkpoint_writeback_waiters()
    }

    /// Hold a share of the database-wide admission budget through an operation.
    pub fn reserve_memory(&self, bytes: usize) -> Result<Option<MemoryReservation>> {
        self.reserve_memory_class(MemoryClass::Unclassified, bytes)
    }

    /// Charge adapter-owned memory to the same budget and report its owner.
    pub fn reserve_memory_class(
        &self,
        class: MemoryClass,
        bytes: usize,
    ) -> Result<Option<MemoryReservation>> {
        self.inner()
            .config
            .memory_budget
            .as_ref()
            .map(|b| b.reserve_class(class, bytes))
            .transpose()
    }

    pub fn snapshot(&self) -> Snapshot {
        let inner = self.inner().clone();
        let (root, sequence) = {
            let mut state = inner.state.lock().expect("state mutex poisoned");
            let sequence = state.sequence;
            let charge = state.generation_charge.clone();
            state.active.entry(sequence).or_insert((0, charge)).0 += 1;
            (state.root, sequence)
        };
        Snapshot {
            inner,
            root,
            sequence,
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.snapshot().get(key)
    }

    pub fn get_profiled(&self, key: &[u8]) -> Result<(Option<Vec<u8>>, ReadProfile)> {
        let start = Instant::now();
        let epoch = self.inner().checkpoint_epoch.load(Ordering::Acquire);
        let publication = self.inner().publication_epoch.load(Ordering::Acquire);
        let snapshot = self.snapshot();
        let mut profile = ReadProfile {
            snapshot: start.elapsed(),
            ..ReadProfile::default()
        };
        let result = btree::get_profiled(&snapshot.inner.pager, snapshot.root, key, &mut profile)?;
        let release = Instant::now();
        drop(snapshot);
        profile.snapshot_release = release.elapsed();
        profile.checkpoint_overlap =
            epoch % 2 == 1 || self.inner().checkpoint_epoch.load(Ordering::Acquire) != epoch;
        profile.publication_overlap = publication % 2 == 1
            || self.inner().publication_epoch.load(Ordering::Acquire) != publication;
        profile.total = start.elapsed();
        Ok((result, profile))
    }

    pub fn range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.snapshot().range(start, end, limit)
    }

    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.snapshot().scan_prefix(prefix, limit)
    }

    pub fn commit(&self, batch: WriteBatch, options: CommitOptions) -> Result<CommitOutcome> {
        let bytes = batch.estimated_bytes();
        let (reply, receive) = mpsc::channel();
        self.enqueue(
            &mut self.inner().queue.lock().expect("queue mutex poisoned"),
            Pending {
                position: None,
                batch,
                prepare: None,
                bytes,
                options,
                reply,
                reservation: None,
                #[cfg(feature = "benchmark-trace")]
                queued: None,
            },
        )?;
        self.inner().wake.notify_one();
        receive
            .recv()
            .map_err(|_| Error::Poisoned)?
            .and_then(|result| result.ok_or(Error::Poisoned))
    }

    /// Admit a runtime scheduler group before waking the existing committer.
    /// Every result corresponds to the request at the same input position.
    /// Admitted members retain this input order across priority lanes and
    /// durability barriers. Independent submissions remain separately schedulable.
    pub fn commit_prepared_group(
        &self,
        requests: Vec<PreparedTransaction>,
    ) -> Vec<Result<Option<CommitOutcome>>> {
        if requests.len() > self.inner().config.max_queue {
            return requests
                .into_iter()
                .map(|_| Err(Error::Overloaded))
                .collect();
        }
        let mut queue = self.inner().queue.lock().expect("queue mutex poisoned");
        let next = (requests.len() > 1).then(|| Arc::new(AtomicUsize::new(0)));
        let mut admitted = 0;
        let replies = requests
            .into_iter()
            .map(|request| {
                let (reply, receive) = mpsc::channel();
                self.enqueue(
                    &mut queue,
                    Pending {
                        position: next.as_ref().map(|next| GroupPosition {
                            index: admitted,
                            next: Arc::clone(next),
                        }),
                        batch: WriteBatch::new(),
                        prepare: Some(request.prepare),
                        bytes: request.max_bytes,
                        options: request.options,
                        reply,
                        reservation: None,
                        #[cfg(feature = "benchmark-trace")]
                        queued: None,
                    },
                )?;
                admitted += 1;
                Ok(receive)
            })
            .collect::<Vec<_>>();
        drop(queue);
        self.inner().wake.notify_one();
        replies
            .into_iter()
            .map(|reply| reply.and_then(|reply| reply.recv().map_err(|_| Error::Poisoned)?))
            .collect()
    }

    fn enqueue(&self, queue: &mut Queue, mut pending: Pending) -> Result<()> {
        if self.inner().poisoned.load(Ordering::SeqCst) {
            return Err(Error::Poisoned);
        }
        let config = &self.inner().config;
        let class = if pending.prepare.is_some() {
            MemoryClass::CommitPreparation
        } else {
            MemoryClass::Request
        };
        pending.reservation = config
            .memory_budget
            .as_ref()
            .map(|budget| {
                budget.reserve_class(
                    class,
                    pending
                        .bytes
                        .saturating_add(3 * size_of::<Pending>())
                        .saturating_add(pending.options.tenant.capacity().saturating_mul(3)),
                )
            })
            .transpose()?;
        queue.push(pending, config)
    }

    /// Fold the WAL into the page file and reset it. The committer performs the
    /// work, so a concurrent commit can never append to a WAL being reset.
    pub fn checkpoint(&self) -> Result<()> {
        let (send, receive) = mpsc::channel();
        {
            let queue = self.inner().queue.lock().expect("queue mutex poisoned");
            if queue.closed {
                return Err(Error::Closed);
            }
            if self.inner().poisoned.load(Ordering::SeqCst) {
                return Err(Error::Poisoned);
            }
            let mut waiters = self
                .inner()
                .checkpoint_waiters
                .lock()
                .expect("checkpoint waiter mutex poisoned");
            if waiters.len() >= self.inner().config.max_queue {
                return Err(Error::Overloaded);
            }
            waiters.push(send);
            self.inner()
                .checkpoint_requested
                .store(true, Ordering::SeqCst);
        }
        self.inner().wake.notify_one();
        receive.recv().map_err(|_| Error::Poisoned)?
    }

    /// Ask the shard to advance its retention frontier without waiting for I/O.
    pub fn request_checkpoint(&self) {
        self.inner().request_checkpoint();
    }

    #[cfg(feature = "shared-wal-research")]
    pub(crate) fn checkpoint_notifier(&self) -> Box<dyn Fn() + Send + Sync> {
        // A durability coordinator must never own the last Engine handle:
        // dropping it would join the committer from the barrier's own thread.
        let inner = Arc::downgrade(self.inner());
        Box::new(move || {
            if let Some(inner) = inner.upgrade() {
                inner.request_checkpoint();
            }
        })
    }

    /// The committer encountered an ambiguous persistence failure and must reopen.
    pub fn requires_recovery(&self) -> bool {
        self.inner().poisoned.load(Ordering::Acquire)
    }

    pub fn sequence(&self) -> u64 {
        self.inner()
            .state
            .lock()
            .expect("state mutex poisoned")
            .sequence
    }

    /// Data file and WAL counters, including initialization, recovery and checkpoints.
    pub fn file_io_stats(&self) -> (FileIoStats, FileIoStats) {
        (
            self.inner().data_io.snapshot(),
            self.inner().wal_io.snapshot(),
        )
    }

    pub fn group_execution_stats(&self) -> GroupExecutionStats {
        let inner = self.inner();
        GroupExecutionStats {
            prepare_ns: inner.prepare_ns.load(Ordering::Relaxed),
            transaction_stage_ns: inner.transaction_stage_ns.load(Ordering::Relaxed),
            wal_serialize_ns: inner.wal_serialize_ns.load(Ordering::Relaxed),
            publish_ns: inner.publish_ns.load(Ordering::Relaxed),
            ambiguous_groups: inner.ambiguous_groups.load(Ordering::Relaxed),
            preparation_rejections: inner.preparation_rejections.load(Ordering::Relaxed),
        }
    }

    pub fn checkpoint_stats(&self) -> CheckpointStats {
        *self
            .inner()
            .checkpoint_metrics
            .lock()
            .expect("metrics mutex poisoned")
    }

    pub fn working_set(&self) -> WorkingSet {
        let inner = self.inner();
        let mut sample = inner.pager.working_set();
        {
            let queue = inner.queue.lock().expect("queue mutex poisoned");
            sample.queued_requests = queue.total;
            sample.queued_request_bytes = queue.bytes;
        }
        {
            let state = inner.state.lock().expect("state mutex poisoned");
            sample.active_snapshots = state.active.values().map(|pins| pins.0).sum();
            sample.published_sequence = state.sequence;
        }
        sample.preparing_request_bytes = inner.live_group.request_bytes.load(Ordering::Relaxed);
        sample.staged_pages = inner.live_group.pages.load(Ordering::Relaxed);
        sample.staged_wal_bytes = inner.live_group.wal_bytes.load(Ordering::Relaxed);
        sample.local_wal_bytes = inner.wal_bytes.load(Ordering::Relaxed);
        sample.checkpoint_frontier = inner.checkpoint_frontier.load(Ordering::Acquire);
        sample
    }

    pub fn wal_commit_stats(&self) -> WalCommitStats {
        *self
            .inner()
            .barrier_stats
            .lock()
            .expect("metrics mutex poisoned")
    }

    pub fn stats(&self) -> EngineStats {
        let state = self.inner().state.lock().expect("state mutex poisoned");
        EngineStats {
            sequence: state.sequence,
            root: state.root,
            free_pages: self.inner().pager.free_count(),
            snapshot_retained_pages: self.inner().pager.retained_pages(),
            next_page: self.inner().pager.next_page(),
            wal_bytes: self.inner().wal_bytes.load(Ordering::SeqCst),
            active_snapshots: state.active.values().map(|pins| pins.0).sum(),
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        {
            let mut queue = self
                .handle
                .inner
                .queue
                .lock()
                .expect("queue mutex poisoned");
            queue.closed = true;
        }
        self.handle.inner.wake.notify_all();
        if let Some(committer) = self.handle.committer.take() {
            let _ = committer.join();
        }
        if !self.handle.inner.poisoned.load(Ordering::SeqCst)
            && self.handle.inner.wal_bytes.load(Ordering::Acquire) != 0
        {
            let _ = self.handle.inner.checkpoint(false, Duration::ZERO, false);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct EngineStats {
    pub sequence: u64,
    pub root: Option<PageId>,
    pub free_pages: usize,
    pub snapshot_retained_pages: usize,
    pub next_page: PageId,
    pub wal_bytes: u64,
    pub active_snapshots: usize,
}

pub type ChargedRows = (Vec<(Vec<u8>, Vec<u8>)>, Option<MemoryReservation>);

/// A stable read view. Dropping it allows pages retired after `sequence` to be
/// reclaimed.
pub struct Snapshot {
    inner: Arc<Inner>,
    root: Option<PageId>,
    sequence: u64,
}

impl Snapshot {
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        btree::get(&self.inner.pager, self.root, key)
    }

    /// Stream an immutable value to a sink without allocating a whole value buffer.
    /// On corruption or sink failure, the sink may already contain a prefix.
    pub fn copy_value_to(
        &self,
        key: &[u8],
        sink: &mut impl std::io::Write,
    ) -> Result<Option<usize>> {
        btree::copy_value_to(&self.inner.pager, self.root, key, sink)
    }

    pub fn range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.range_charged(start, end, limit)
            .map(|(rows, _charge)| rows)
    }

    /// Retain the allocation charge across an adapter's decoding and response handoff.
    pub fn range_charged(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<ChargedRows> {
        let mut rows = Vec::new();
        let mut charge = self
            .inner
            .pager
            .reserve_class(MemoryClass::ValueMaterialization, 0)?;
        btree::range(
            &self.inner.pager,
            self.root,
            start,
            end,
            limit,
            &mut |key, value| {
                if let Some(charge) = &mut charge {
                    charge.grow(key.len() + value.len() + 2 * size_of::<(Vec<u8>, Vec<u8>)>())?;
                }
                rows.push((key.to_vec(), value.to_vec()));
                Ok(())
            },
        )?;
        Ok((rows, charge))
    }

    /// Return at most `limit` records in byte order whose keys start with `prefix`.
    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let end = prefix.iter().rposition(|&byte| byte != u8::MAX).map(|pos| {
            let mut end = prefix[..=pos].to_vec();
            end[pos] += 1;
            end
        });
        self.range(Some(prefix), end.as_deref(), limit)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut state = self.inner.state.lock().expect("state mutex poisoned");
        let was_oldest = state
            .active
            .first_key_value()
            .is_some_and(|(&seq, _)| seq == self.sequence);
        let (count, _) = state
            .active
            .get_mut(&self.sequence)
            .expect("registered snapshot");
        *count -= 1;
        if *count == 0 {
            state.active.remove(&self.sequence);
            if was_oldest {
                let minimum_active = state.active.keys().next().copied().unwrap_or(u64::MAX);
                self.inner.pager.release(minimum_active);
            }
        }
    }
}

fn committer_loop(inner: Arc<Inner>) {
    let mut checkpoint_due_since = None;
    let mut background = None;
    loop {
        inner.finish_background_checkpoint(&mut background, false);
        let group = {
            let mut queue = inner.queue.lock().expect("queue mutex poisoned");
            while queue.total == 0
                && !queue.closed
                && !inner.checkpoint_requested.load(Ordering::SeqCst)
                && !inner.checkpoint_urgent.load(Ordering::Acquire)
                && !inner.checkpoint_ready.load(Ordering::Acquire)
            {
                queue = inner.wake.wait(queue).expect("queue mutex poisoned");
            }
            if queue.closed && queue.total == 0 {
                drop(queue);
                inner.finish_background_checkpoint(&mut background, true);
                return;
            }
            let deadline = Instant::now() + inner.config.max_group_delay;
            if queue.total >= 2 && !inner.config.max_group_delay.is_zero() {
                while !queue.closed
                    && queue.voice.is_empty()
                    && queue.total < inner.config.max_group_entries
                    && queue.bytes < inner.config.max_group_bytes
                    && !inner.checkpoint_requested.load(Ordering::SeqCst)
                    && !inner.checkpoint_urgent.load(Ordering::Acquire)
                {
                    let Some(wait) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    let (next, timeout) = inner
                        .wake
                        .wait_timeout(queue, wait)
                        .expect("queue mutex poisoned");
                    queue = next;
                    if timeout.timed_out() {
                        break;
                    }
                }
            }
            queue.take_group(&inner.config)
        };
        if !group.is_empty()
            && let Err(error) = commit_group(&inner, group, &mut background)
            && matches!(error, Error::Io(_))
        {
            inner.poison();
        }
        maintain_checkpoint(&inner, &mut checkpoint_due_since, &mut background);
    }
}

fn maintain_checkpoint(
    inner: &Arc<Inner>,
    due_since: &mut Option<Instant>,
    background: &mut Option<BackgroundCheckpoint>,
) {
    let urgent = inner.checkpoint_urgent.swap(false, Ordering::AcqRel);
    if background.is_some() {
        if urgent || inner.checkpoint_requested.load(Ordering::Acquire) {
            inner.finish_background_checkpoint(background, true);
        } else {
            return;
        }
    }
    if inner
        .serve_checkpoints()
        .is_some_and(|result| result.is_ok())
    {
        *due_since = None;
        return;
    }
    if inner.poisoned.load(Ordering::Acquire) {
        return;
    }
    let schedule = inner.config.checkpoint_schedule;
    let bytes = inner.wal_bytes.load(Ordering::Acquire);
    let commits = inner.commits_since_checkpoint.load(Ordering::Acquire);
    let hard_pressure = schedule.max_wal_bytes.is_some_and(|limit| bytes >= limit);
    let due = bytes != 0
        && (urgent
            || hard_pressure
            || bytes >= schedule.soft_threshold(inner.config.checkpoint_bytes)
            || commits >= schedule.soft_threshold(inner.config.checkpoint_transactions));
    if !due && schedule.idle_writeback_pages == 0 {
        return;
    }
    let idle = inner.queue.lock().expect("queue mutex poisoned").total == 0;
    if due {
        let elapsed = due_since.get_or_insert_with(Instant::now).elapsed();
        if urgent || hard_pressure || idle || elapsed >= schedule.max_deferral {
            let forced = urgent || hard_pressure;
            if !forced && schedule.background_sync && inner.config.dirty_cache_pages > 0 {
                match inner.start_background_checkpoint(elapsed) {
                    Ok(Some(pending)) => {
                        *background = Some(pending);
                        *due_since = None;
                        return;
                    }
                    Err(_) => return,
                    Ok(None) => (),
                }
            }
            if inner
                .checkpoint(forced, elapsed, !forced && schedule.shard_seed.is_some())
                .is_ok()
            {
                *due_since = None;
            }
            return;
        }
    } else {
        *due_since = None;
    }

    // Yield between bounded writeback slices. Foreground work arriving just
    // after the idle check can be delayed by at most the current slice.
    if idle
        && !schedule.coalesce_dirty
        && schedule.idle_writeback_pages != 0
        && inner.pager.dirty_len() > inner.config.dirty_cache_pages / 2
        && inner
            .writeback(
                schedule.idle_writeback_pages,
                true,
                #[cfg(feature = "benchmark-trace")]
                None,
            )
            .is_err()
    {
        inner.poison();
    }
}

fn commit_group(
    inner: &Arc<Inner>,
    group: Vec<Pending>,
    background: &mut Option<BackgroundCheckpoint>,
) -> Result<()> {
    if inner.poisoned.load(Ordering::SeqCst) {
        for pending in group {
            let _ = pending.reply.send(Err(Error::Poisoned));
        }
        return Ok(());
    }
    inner.live_group.request_bytes.store(
        group.iter().map(|pending| pending.bytes).sum(),
        Ordering::Relaxed,
    );
    let _working_set = ObserveGroup(&inner.live_group);
    let stage_started = Instant::now();
    #[cfg(feature = "benchmark-trace")]
    let trace_enabled = benchmark_trace::enabled();
    let mut callback_time = Duration::ZERO;
    let (mut root, mut sequence) = {
        let state = inner.state.lock().expect("state mutex poisoned");
        (state.root, state.sequence)
    };
    let mut overlay: HashMap<PageId, Arc<Page>> = HashMap::new();
    let mut staged: Vec<Staged> = Vec::new();
    let mut retirements = inner.pager.retained_pages();
    let mut deferred = Vec::new();
    for mut pending in group {
        if let Some(prepare) = pending.prepare.take() {
            let began = Instant::now();
            let prepared = prepare(&TransactionView {
                pager: &inner.pager,
                overlay: &overlay,
                root,
            });
            callback_time += began.elapsed();
            match prepared {
                Ok(Some(batch)) if batch.estimated_bytes() <= pending.bytes => {
                    pending.batch = batch
                }
                Ok(Some(_)) => {
                    inner.preparation_rejections.fetch_add(1, Ordering::Relaxed);
                    let _ = pending.reply.send(Err(Error::Overloaded));
                    continue;
                }
                Ok(None) => {
                    if staged.is_empty() {
                        let _ = pending.reply.send(Ok(None));
                    } else {
                        deferred.push((pending, Ok(None)));
                    }
                    continue;
                }
                Err(error) => {
                    inner.preparation_rejections.fetch_add(1, Ordering::Relaxed);
                    if staged.is_empty() {
                        let _ = pending.reply.send(Err(error));
                    } else {
                        deferred.push((pending, Err(error)));
                    }
                    continue;
                }
            }
        }
        let mut failure = None;
        for operation in &pending.batch.ops {
            if let Op::Expect(key, expected) = operation {
                match btree::get_view(&inner.pager, &overlay, root, key) {
                    Ok(actual) if actual == *expected => {}
                    Ok(_) => {
                        failure = Some(Error::Conflict);
                        break;
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
        }
        let mut txn = Txn::new(
            &inner.pager,
            &overlay,
            root,
            inner.config.memory_budget.as_ref(),
        );
        if failure.is_none() {
            for operation in &pending.batch.ops {
                let result = match operation {
                    Op::Put(key, value) => txn.insert(key, value),
                    Op::Delete(key) => txn.delete(key).map(|_| ()),
                    Op::Expect(..) => Ok(()),
                };
                if let Err(error) = result {
                    failure = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = failure {
            let output = txn.finish();
            inner
                .pager
                .discard_unpublished(output.pages.into_iter().map(|(id, _)| id));
            if staged.is_empty() {
                let _ = pending.reply.send(Err(error));
            } else {
                deferred.push((pending, Err(error)));
            }
            continue;
        }
        let mut output = txn.finish();
        if retirements.saturating_add(output.freed.len()) > inner.config.max_snapshot_retained_pages
        {
            inner
                .pager
                .discard_unpublished(output.pages.into_iter().map(|(id, _)| id));
            let _ = pending.reply.send(Err(Error::Overloaded));
            continue;
        }
        if output.freed.len() > wal::MAX_RETIRED_PAGES {
            inner
                .pager
                .discard_unpublished(output.pages.into_iter().map(|(id, _)| id));
            let _ = pending.reply.send(Err(Error::Unsupported(
                "transaction retires too many pages for one WAL record",
            )));
            continue;
        }
        let wal_staging = output
            .reservation
            .as_mut()
            .map(|pages| {
                let page_charge = output.pages.len() * 2 * crate::PAGE_SIZE;
                let frame_bytes = Wal::group_bytes(output.pages.len(), 1, output.freed.len())?;
                // A commit can also contain only a commit record and retired IDs.
                let excess = frame_bytes.saturating_sub(page_charge);
                pages.grow(excess)?;
                Ok(pages.split_off(MemoryClass::WalStaging, page_charge + excess))
            })
            .transpose();
        let wal_staging = match wal_staging {
            Ok(charge) => charge,
            Err(error) => {
                inner
                    .pager
                    .discard_unpublished(output.pages.into_iter().map(|(id, _)| id));
                let _ = pending.reply.send(Err(error));
                continue;
            }
        };
        retirements += output.freed.len();
        sequence += 1;
        inner
            .live_group
            .pages
            .fetch_add(output.pages.len(), Ordering::Relaxed);
        let pages = output
            .pages
            .into_iter()
            .map(|(id, page)| {
                overlay.insert(id, page.clone());
                (id, page)
            })
            .collect();
        root = output.root;
        staged.push(Staged {
            pending,
            sequence,
            root: output.root,
            pages,
            freed: output.freed,
            tree_writes: output.changes,
            _staging: output.reservation,
            _wal_staging: wal_staging,
        });
    }
    inner
        .prepare_ns
        .fetch_add(callback_time.as_nanos() as u64, Ordering::Relaxed);
    let stage_time = stage_started.elapsed().saturating_sub(callback_time);
    inner
        .transaction_stage_ns
        .fetch_add(stage_time.as_nanos() as u64, Ordering::Relaxed);
    if staged.is_empty() {
        debug_assert!(deferred.is_empty());
        return Ok(());
    }

    let generation_charge = match inner.pager.reserve_class(MemoryClass::Snapshot, 192) {
        Ok(charge) => charge,
        Err(error) => {
            discard_group(inner, &staged);
            fail_group(&staged, deferred, &error);
            return Ok(());
        }
    };
    let txn_base = inner
        .next_txn
        .fetch_add(staged.len() as u64, Ordering::SeqCst);
    let grouped = staged.len() > 1;
    if grouped {
        for id in staged.iter().flat_map(|entry| &entry.freed) {
            overlay.remove(id);
        }
    }
    let pages = overlay.len();
    let dirty_limit = inner.config.dirty_cache_pages;
    let write_back = dirty_limit > 0 && pages <= dirty_limit;
    let local_wal_limit = inner.config.checkpoint_schedule.max_wal_bytes;
    let serialize_time;
    let incoming_bytes = {
        let serialize_started = Instant::now();
        let mut wal = inner.wal.lock().expect("WAL mutex poisoned");
        let start_bytes = wal.bytes();
        if let Err(error) = wal.reserve_group(
            staged.iter().map(|entry| entry.pages.len()).sum(),
            staged.len(),
            staged.iter().map(|entry| entry.freed.len()).sum(),
        ) {
            discard_group(inner, &staged);
            fail_group(&staged, deferred, &error);
            return Ok(());
        }
        for (index, entry) in staged.iter().enumerate() {
            let txn_id = txn_base + index as u64;
            for (id, page) in &entry.pages {
                if let Err(error) = wal.append_page(txn_id, *id, page.as_bytes()) {
                    wal.discard_staged();
                    discard_group(inner, &staged);
                    fail_group(&staged, deferred, &error);
                    return Ok(());
                }
            }
        }
        for (index, entry) in staged.iter().enumerate() {
            let txn_id = txn_base + index as u64;
            if let Err(error) = wal.append_commit(
                txn_id,
                entry.sequence,
                entry.root.unwrap_or(0),
                &entry.freed,
            ) {
                wal.discard_staged();
                discard_group(inner, &staged);
                fail_group(&staged, deferred, &error);
                return Ok(());
            }
        }
        let incoming_bytes = wal.bytes() - start_bytes;
        serialize_time = serialize_started.elapsed();
        inner
            .wal_serialize_ns
            .fetch_add(serialize_time.as_nanos() as u64, Ordering::Relaxed);
        inner
            .live_group
            .wal_bytes
            .store(incoming_bytes, Ordering::Relaxed);
        incoming_bytes
    };
    // While the checkpoint writes and synchronizes its captured data, newer
    // commits may append to the shared log and use the remaining dirty-cache
    // slots. They may not alter the data file until the checkpoint is durable.
    #[cfg(feature = "benchmark-trace")]
    let checkpoint_started = (trace_enabled && background.is_some()).then(Instant::now);
    if background.is_some() {
        let would_exceed_wal = local_wal_limit
            .is_some_and(|limit| inner.wal_bytes.load(Ordering::Acquire) + incoming_bytes > limit);
        let would_write_data =
            !write_back || pages > dirty_limit.saturating_sub(inner.pager.dirty_len());
        inner.finish_background_checkpoint(background, would_exceed_wal || would_write_data);
    }
    #[cfg(feature = "benchmark-trace")]
    let checkpoint_wait = checkpoint_started.map_or(Duration::ZERO, |started| started.elapsed());
    if inner.poisoned.load(Ordering::Acquire) {
        inner
            .wal
            .lock()
            .expect("WAL mutex poisoned")
            .discard_staged();
        discard_group(inner, &staged);
        fail_group(&staged, deferred, &Error::Poisoned);
        return Ok(());
    }
    let covered_wal_bytes = inner.wal_bytes.load(Ordering::Acquire);
    if let Some(limit) = local_wal_limit
        && covered_wal_bytes + incoming_bytes > limit
    {
        inner
            .wal
            .lock()
            .expect("WAL mutex poisoned")
            .discard_staged();
        inner
            .checkpoint_metrics
            .lock()
            .expect("metrics mutex poisoned")
            .write_refusals += staged.len() as u64;
        discard_group(inner, &staged);
        fail_group(&staged, deferred, &Error::Overloaded);
        if covered_wal_bytes != 0 && incoming_bytes <= limit {
            inner.request_checkpoint();
        }
        return Ok(());
    }

    // Write page images before synchronizing the WAL. A torn page is repaired by
    // WAL redo; an unreachable page from a failed commit is harmless.
    // The WAL retains every logical commit for prefix recovery. The live data
    // file only needs the final root, so intermediate versions retired in this
    // group need no positioned data-file write.
    // Flush older WAL-backed images before reusing a dirty slot. Until publication
    // these new page IDs are unreachable from every registered reader root.
    #[cfg(feature = "benchmark-trace")]
    let mut writeback_detail =
        trace_enabled.then(|| benchmark_trace::Writeback::new(dirty_limit, pages));
    let write_result = (|| {
        if dirty_limit > 0 {
            #[cfg(feature = "benchmark-trace")]
            let cache_probe = trace_enabled.then(Instant::now);
            let dirty_pages = inner.pager.dirty_len();
            let needed = pages.saturating_sub(dirty_limit.saturating_sub(dirty_pages));
            #[cfg(feature = "benchmark-trace")]
            if let Some((detail, cache_probe)) = writeback_detail.as_mut().zip(cache_probe) {
                detail.cache_probe = cache_probe.elapsed();
                detail.dirty_before = dirty_pages;
                detail.dirty_needed = needed;
            }
            if needed != 0 {
                let spare = inner.config.checkpoint_schedule.idle_writeback_pages;
                let limit = match (write_back, spare) {
                    // Amortize pressure flushes when idle writeback is off.
                    (true, 0) if cfg!(feature = "bounded-pressure-writeback") => {
                        needed.max((dirty_limit / 8).min(MAX_PRESSURE_WRITEBACK_HEADROOM_PAGES))
                    }
                    (false, _) | (true, 0) => dirty_pages,
                    (true, spare) => needed.max(spare),
                };
                #[cfg(feature = "benchmark-trace")]
                let trace = writeback_detail.as_mut().map(|detail| {
                    detail.flush_limit = limit;
                    detail.dirty_flush.begin();
                    &mut detail.dirty_flush
                });
                inner.writeback(
                    limit,
                    false,
                    #[cfg(feature = "benchmark-trace")]
                    trace,
                )?;
                #[cfg(feature = "benchmark-trace")]
                if let Some(detail) = writeback_detail.as_mut() {
                    detail.dirty_flush.finish();
                }
            }
        }
        if !write_back {
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = writeback_detail.as_mut() {
                detail.staged_write.begin();
            }
            for entry in &staged {
                for (id, page) in &entry.pages {
                    if !grouped || overlay.contains_key(id) {
                        inner.pager.write_shared_page(
                            *id,
                            page.clone(),
                            #[cfg(feature = "benchmark-trace")]
                            writeback_detail
                                .as_mut()
                                .map(|detail| &mut detail.staged_write),
                        )?;
                    }
                }
            }
            #[cfg(feature = "benchmark-trace")]
            if let Some(detail) = writeback_detail.as_mut() {
                detail.staged_write.finish();
            }
        }
        Ok(())
    })();
    #[cfg(feature = "benchmark-trace")]
    let writeback = writeback_detail
        .as_ref()
        .map_or(Duration::ZERO, |detail| detail.started.elapsed());
    if let Err(error) = write_result {
        inner
            .wal
            .lock()
            .expect("WAL mutex poisoned")
            .discard_staged();
        discard_group(inner, &staged);
        fail_group(&staged, deferred, &error);
        return Ok(());
    }

    #[cfg(feature = "benchmark-trace")]
    let wal_started = trace_enabled.then(Instant::now);
    let wal_bytes = {
        let priority = if staged
            .iter()
            .any(|entry| entry.pending.options.priority == Priority::Voice)
        {
            Priority::Voice
        } else if staged
            .iter()
            .any(|entry| entry.pending.options.priority == Priority::Realtime)
        {
            Priority::Realtime
        } else {
            Priority::Bulk
        };
        let mut wal = inner.wal.lock().expect("WAL mutex poisoned");
        match wal.flush_sync(staged.len(), priority) {
            Ok(()) => {
                *inner.barrier_stats.lock().expect("metrics mutex poisoned") = wal.stats();
                wal.bytes()
            }
            Err(error @ (Error::Overloaded | Error::Unsupported(_))) => {
                wal.discard_staged();
                drop(wal);
                discard_group(inner, &staged);
                fail_group(&staged, deferred, &error);
                if matches!(error, Error::Overloaded) {
                    inner
                        .checkpoint_metrics
                        .lock()
                        .expect("metrics mutex poisoned")
                        .write_refusals += staged.len() as u64;
                    inner.request_checkpoint();
                }
                return Ok(());
            }
            Err(error) => {
                inner.poison();
                inner.ambiguous_groups.fetch_add(1, Ordering::Relaxed);
                fail_group(&staged, deferred, &error);
                return Ok(());
            }
        }
    };
    let began = Instant::now();
    inner.publication_epoch.fetch_add(1, Ordering::AcqRel);
    if write_back {
        inner.pager.stage_dirty(overlay);
    }
    #[cfg(test)]
    if inner.crash_before_ack.load(Ordering::Acquire) == 1 {
        std::process::exit(73);
    }
    inner.publish(&mut staged, generation_charge);
    inner.publication_epoch.fetch_add(1, Ordering::Release);
    #[cfg(test)]
    if inner.crash_before_ack.load(Ordering::Acquire) == 2 {
        std::process::exit(73);
    }
    let publish = began.elapsed();
    inner
        .publish_ns
        .fetch_add(publish.as_nanos() as u64, Ordering::Relaxed);
    inner.wal_bytes.store(wal_bytes, Ordering::SeqCst);
    inner
        .commits_since_checkpoint
        .fetch_add(staged.len() as u64, Ordering::SeqCst);
    let mut tree_writes = crate::TreeWriteStats::default();
    for entry in &staged {
        tree_writes.record(entry.tree_writes);
    }
    inner.pager.record_tree_writes(tree_writes);
    #[cfg(feature = "benchmark-trace")]
    let trace = wal_started
        .zip(writeback_detail)
        .map(|(wal_started, writeback_detail)| benchmark_trace::Commit {
            shard: inner.trace_shard.load(Ordering::Relaxed),
            transactions: staged.len(),
            first_sequence: staged[0].sequence,
            first_queued: staged
                .iter()
                .filter_map(|entry| entry.pending.queued)
                .min()
                .unwrap_or(stage_started),
            started: stage_started,
            wal_started,
            wal_finished: began,
            finished: Instant::now(),
            prepare: callback_time,
            stage: stage_time,
            serialize: serialize_time,
            checkpoint_wait,
            writeback,
            writeback_detail,
            publish,
        });
    for mut entry in staged {
        drop(entry.pending.reservation.take());
        let _ = entry.pending.reply.send(Ok(Some(CommitOutcome {
            sequence: entry.sequence,
        })));
    }
    for (pending, result) in deferred {
        let _ = pending.reply.send(result);
    }
    #[cfg(feature = "benchmark-trace")]
    if let Some(trace) = trace {
        benchmark_trace::record_commit(trace);
    }
    Ok(())
}

fn discard_group(inner: &Inner, staged: &[Staged]) {
    inner.pager.discard_unpublished(
        staged
            .iter()
            .flat_map(|entry| entry.pages.iter().map(|(id, _)| *id)),
    );
}

fn fail_group(staged: &[Staged], deferred: Vec<Deferred>, error: &Error) {
    for (pending, _) in deferred {
        let _ = pending.reply.send(Err(clone_error(error)));
    }
    for entry in staged {
        let _ = entry.pending.reply.send(Err(clone_error(error)));
    }
}

fn clone_error(error: &Error) -> Error {
    match error {
        Error::Io(error) => Error::Io(std::io::Error::new(error.kind(), error.to_string())),
        Error::Corrupt(detail) => Error::Corrupt(detail),
        Error::Unsupported(detail) => Error::Unsupported(detail),
        Error::KeyTooLarge => Error::KeyTooLarge,
        Error::ValueTooLarge => Error::ValueTooLarge,
        Error::Overloaded => Error::Overloaded,
        Error::Poisoned => Error::Poisoned,
        Error::Closed => Error::Closed,
        Error::Conflict => Error::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_voice_work_can_pass_an_ordered_bulk_head() {
        let config = Config::default();
        let mut queue = Queue::default();
        let cursor = Arc::new(AtomicUsize::new(0));
        for (priority, tenant, index) in [
            (Priority::Bulk, "head", Some(0)),
            (Priority::Voice, "successor", Some(1)),
            (Priority::Voice, "independent", None),
        ] {
            let (reply, _receive) = mpsc::channel();
            queue
                .push(
                    Pending {
                        position: index.map(|index| GroupPosition {
                            index,
                            next: cursor.clone(),
                        }),
                        batch: WriteBatch::new(),
                        prepare: None,
                        bytes: 1,
                        options: CommitOptions::new(priority, tenant),
                        reply,
                        reservation: None,
                        #[cfg(feature = "benchmark-trace")]
                        queued: None,
                    },
                    &config,
                )
                .unwrap();
        }
        let selected: Vec<_> = queue
            .take_group(&config)
            .into_iter()
            .map(|request| request.options.tenant)
            .collect();
        assert_eq!(selected, ["independent", "head", "successor"]);
        assert_eq!(queue.total, 0);
        assert_eq!(queue.bytes, 0);
        assert!(queue.tenants.is_empty());
    }

    #[test]
    fn lost_ack_at_either_publication_boundary_replays_receipt_once() {
        const PATH: &str = "RELAY_TEST_CRASH_PUBLICATION_FILE";
        const BOUNDARY: &str = "RELAY_TEST_CRASH_PUBLICATION_POINT";
        fn request() -> PreparedTransaction {
            PreparedTransaction::new(CommitOptions::default(), 2048, |view| {
                if view.get(b"receipt")?.is_some() {
                    return Ok(None);
                }
                let mut batch = WriteBatch::new();
                batch.put(b"document", b"version-1");
                batch.put(b"receipt", b"request-1");
                batch.put(b"event/1", b"insert");
                Ok(Some(batch))
            })
        }
        if let Some(path) = std::env::var_os(PATH) {
            let boundary = std::env::var(BOUNDARY).unwrap().parse().unwrap();
            let db = Engine::open_with_config(
                path,
                Config {
                    dirty_cache_pages: 32,
                    ..Default::default()
                },
            )
            .unwrap();
            db.inner()
                .crash_before_ack
                .store(boundary, Ordering::Release);
            let _unacknowledged = db.commit_prepared_group(vec![request()]);
            panic!("committer did not terminate before reply");
        }
        for boundary in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("data");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "engine::tests::lost_ack_at_either_publication_boundary_replays_receipt_once",
                ])
                .env(PATH, &file)
                .env(BOUNDARY, boundary.to_string())
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(73));
            let db = Engine::open(file).unwrap();
            assert!(matches!(
                &db.commit_prepared_group(vec![request()])[..],
                [Ok(None)]
            ));
            assert_eq!(db.sequence(), 1);
            assert_eq!(db.get(b"document").unwrap().unwrap(), b"version-1");
            assert_eq!(db.scan_prefix(b"event/", 10).unwrap().len(), 1);
        }
    }
}
