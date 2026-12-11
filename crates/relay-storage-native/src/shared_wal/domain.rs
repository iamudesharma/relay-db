//! A bounded physical durability domain. Each shard still uses the native transaction
//! coordinator, B+tree, checkpoint metadata and recovery algorithm.
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File},
    hash::{BuildHasher, RandomState},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use super::{
    GROUP_TARGET_BYTES, HEADER, MAX_BYTES, MAX_LOG, PreparedCommit, PreparedPayload, SharedWal,
};
use crate::{
    Config, Engine, Error, FileVfs, MemoryClass, Priority, Result, Vfs, WalIoTiming,
    crc::CRC32C,
    pager::{CheckpointWriteback, verify_wal_binding},
    vfs::open_locked_data,
};

#[cfg(feature = "benchmark-trace")]
use crate::benchmark_trace;

const SEGMENT_HEADER: u64 = 40;
const MAX_RETAINED_BYTES: u64 = 4 * (1 << 30);
const MAX_SEALED_SEGMENTS: u64 = 1024;
const MIN_PREPARED_ROTATION_BYTES: u64 = 16 * 1024 * 1024;
const MAX_GROUP_DELAY: Duration = Duration::from_millis(5);
const ADAPTIVE_GROUP_WINDOW: Duration = Duration::from_millis(500);
const ADAPTIVE_GROUP_EXTENSION: Duration = Duration::from_millis(1);
const ADAPTIVE_COLLECTION_WAIT: Duration = Duration::from_millis(2);
const ADAPTIVE_COLLECTION_WIDTH: usize = 4;
const DWELL_BUCKETS_US: [u64; 8] = [0, 25, 50, 100, 250, 500, 1000, 2000];
/// Inclusive upper bounds for physical WAL commit barrier timing, followed
/// by an overflow bucket in `DomainStats::commit_sync_histogram`.
pub const COMMIT_SYNC_BUCKETS_US: [u64; 16] = [
    250, 500, 1_000, 2_000, 4_000, 8_000, 12_000, 16_000, 24_000, 32_000, 40_000, 50_000, 64_000,
    96_000, 128_000, 256_000,
];
/// Inclusive upper bounds for an eligible arrival after a singleton dispatch.
pub const SINGLETON_ARRIVAL_BUCKETS_US: [u64; 3] = [250, 500, 1_000];

#[derive(Clone, Copy, Debug)]
pub struct DomainConfig {
    pub shards: u32,
    pub segment_bytes: u64,
    pub retained_bytes: u64,
    /// Maximum time to wait for a second eligible shard, from zero to 5 ms.
    pub group_delay: Duration,
    /// Prepare immutable shared-envelope checksums on shard committers.
    pub prepare_wal_envelopes: bool,
    /// Allow compact shared envelopes when the encoded bytes are smaller.
    pub compact_wal: bool,
    /// Allow an extra bounded wait for a second shard under high sync occupancy.
    /// With zero fixed dwell, also consider projected unbatched sync time and
    /// collect up to four shards within 2 ms of coordinator observation.
    pub adaptive_groups: bool,
    /// Notify lagging members before the domain exhausts a multi-segment budget.
    pub proactive_retention: bool,
}

impl Default for DomainConfig {
    fn default() -> Self {
        Self {
            shards: 4,
            segment_bytes: 4 << 20,
            retained_bytes: 64 << 20,
            group_delay: Duration::from_micros(400),
            prepare_wal_envelopes: false,
            compact_wal: false,
            adaptive_groups: false,
            proactive_retention: true,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LogPosition {
    pub segment: u64,
    pub offset: u64,
    pub shard_frame: u64,
}

/// Why the current manifest retains a particular WAL segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetentionReason {
    Active,
    AwaitingMemberCheckpoint,
    CoveredAwaitingReclamation,
}

#[derive(Debug)]
pub struct SegmentRetention {
    pub segment: u64,
    pub bytes: u64,
    pub reason: RetentionReason,
    /// Last envelope per member at this segment boundary.
    pub required: BTreeMap<u32, u64>,
}

/// One coherent coordinator observation. A new page may have advanced since the previous one.
#[derive(Debug)]
pub struct RetentionPage {
    pub first: u64,
    pub active: u64,
    pub retained_bytes: u64,
    pub limit_bytes: u64,
    pub checkpoint_frontiers: BTreeMap<u32, u64>,
    pub segments: Vec<SegmentRetention>,
    pub has_more: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct DomainStats {
    pub barriers: u64,
    pub shard_submissions: u64,
    pub logical_transactions: u64,
    pub shards_per_barrier: [u64; 32],
    pub dwell_histogram: [u64; 9],
    pub dwell_ns: u64,
    pub queue_wait_ns: u64,
    /// Time between producer submission and the start of group dwell.
    pub queue_to_formation_ns: u64,
    /// Producer work, summed across independent shard committers.
    pub envelope_prepare_ns: u64,
    /// Serialized wall time inside coordinator request execution.
    pub coordinator_busy_ns: u64,
    /// Coordinator wall time blocked waiting for its first message.
    pub coordinator_idle_ns: u64,
    /// Time blocked waiting for company after the first eligible submission.
    pub group_wait_ns: u64,
    /// Non-voice singleton dispatches observed through the next commit group.
    pub singleton_dispatches_observed: u64,
    /// Earliest eligible request per observed singleton, excluding arrivals past the last bound.
    pub singleton_arrival_histogram: [u64; SINGLETON_ARRIVAL_BUCKETS_US.len()],
    /// Whether the current window allows extended collection.
    pub adaptive_groups_active: bool,
    pub adaptive_group_activations: u64,
    pub adaptive_group_waits: u64,
    /// Actual receive wait past the original group deadline.
    pub adaptive_group_wait_ns: u64,
    /// Time to release shard committers after executing the request.
    pub coordinator_release_ns: u64,
    /// Manifest write, synchronization, rename and directory synchronization.
    pub manifest_persist_ns: u64,
    /// Pending submissions currently being prepared on shard committers.
    pub preparing_envelopes: u64,
    /// Commit append requests queued or executing in the coordinator.
    pub pending_submissions: u64,
    pub framing_ns: u64,
    pub append_ns: u64,
    pub sync_ns: u64,
    pub commit_sync_histogram: [u64; COMMIT_SYNC_BUCKETS_US.len() + 1],
    pub append_calls: u64,
    pub appended_bytes: u64,
    /// Full-page native WAL payload bytes before shared-envelope encoding.
    pub logical_payload_bytes: u64,
    pub compact_submissions: u64,
    pub envelope_overhead_bytes: u64,
    pub pending_payload_bytes: u64,
    pub peak_pending_payload_bytes: u64,
    pub append_buffer_bytes: u64,
    pub rejected_groups: u64,
    pub failed_groups: u64,
    pub checkpoint_notices: u64,
    pub checkpoint_ns: u64,
    pub data_file_syncs: u64,
    pub segment_file_syncs: u64,
    pub manifest_file_syncs: u64,
    pub directory_syncs: u64,
    pub retained_bytes: u64,
    pub peak_retained_bytes: u64,
    pub active_segment: u64,
    pub segment_rotations: u64,
    pub segment_rotation_ns: u64,
    pub reclaimed_segments: u64,
    pub proactive_checkpoint_notifications: u64,
    pub recovery_required: bool,
}

#[derive(Default)]
struct Counters {
    barriers: AtomicU64,
    segment_syncs: AtomicU64,
    manifest_syncs: AtomicU64,
    directory_syncs: AtomicU64,
    submissions: AtomicU64,
    transactions: AtomicU64,
    group_widths: [AtomicU64; 32],
    dwell_histogram: [AtomicU64; 9],
    dwell_ns: AtomicU64,
    queue_wait_ns: AtomicU64,
    queue_to_formation_ns: AtomicU64,
    envelope_prepare_ns: AtomicU64,
    coordinator_busy_ns: AtomicU64,
    coordinator_idle_ns: AtomicU64,
    group_wait_ns: AtomicU64,
    singleton_dispatches_observed: AtomicU64,
    singleton_arrival_histogram: [AtomicU64; SINGLETON_ARRIVAL_BUCKETS_US.len()],
    adaptive_groups_active: AtomicBool,
    adaptive_group_activations: AtomicU64,
    adaptive_group_waits: AtomicU64,
    adaptive_group_wait_ns: AtomicU64,
    coordinator_release_ns: AtomicU64,
    manifest_persist_ns: AtomicU64,
    preparing_envelopes: AtomicU64,
    pending_submissions: AtomicU64,
    framing_ns: AtomicU64,
    append_ns: AtomicU64,
    sync_ns: AtomicU64,
    commit_sync_histogram: [AtomicU64; COMMIT_SYNC_BUCKETS_US.len() + 1],
    append_calls: AtomicU64,
    appended_bytes: AtomicU64,
    logical_payload_bytes: AtomicU64,
    compact_submissions: AtomicU64,
    pending_payload_bytes: AtomicU64,
    peak_pending_payload_bytes: AtomicU64,
    append_buffer_bytes: AtomicU64,
    rejected: AtomicU64,
    failures: AtomicU64,
    checkpoint_notices: AtomicU64,
    checkpoint_ns: AtomicU64,
    bytes: AtomicU64,
    peak_bytes: AtomicU64,
    active_segment: AtomicU64,
    rotations: AtomicU64,
    rotation_ns: AtomicU64,
    reclaimed: AtomicU64,
    proactive_notifications: AtomicU64,
    failed: AtomicBool,
    positions: Mutex<BTreeMap<u32, LogPosition>>,
    frontiers: Mutex<BTreeMap<u32, u64>>,
    checkpoint_notifiers: Mutex<Vec<CheckpointNotifier>>,
}

type CheckpointNotifier = Box<dyn Fn() + Send + Sync>;

struct Metadata {
    first: u64,
    active: u64,
    // Envelope sequence for each shard at the end of the reclaimed prefix.
    base: BTreeMap<u32, u64>,
    binding: Option<[u8; 16]>,
}

impl Metadata {
    fn load(root: &Path, shards: u32, bound: bool) -> Result<Self> {
        let path = root.join("domain.meta");
        let expected = 8 + 16 + usize::from(bound) * 16 + 8usize * shards as usize + 4;
        if path.metadata()?.len() != expected as u64 {
            return Err(Error::Corrupt("invalid domain inventory"));
        }
        let b = fs::read(path)?;
        let crc = u32::from_le_bytes(b[expected - 4..].try_into().expect("checksum"));
        let magic = if bound { b"RLDOM002" } else { b"RLDOM001" };
        if &b[..8] != magic || crc != CRC32C.checksum(&b[..expected - 4]) {
            return Err(Error::Corrupt("invalid domain metadata"));
        }
        let binding = bound.then(|| b[8..24].try_into().expect("identity"));
        if binding == Some([0; 16]) {
            return Err(Error::Corrupt("invalid domain identity"));
        }
        let mut words = b[8 + usize::from(bound) * 16..expected - 4]
            .chunks_exact(8)
            .map(|w| u64::from_le_bytes(w.try_into().expect("word")));
        let first = words.next().expect("first");
        let active = words.next().expect("active");
        if first > active || active - first > MAX_SEALED_SEGMENTS {
            return Err(Error::Corrupt("invalid segment inventory"));
        }
        Ok(Self {
            first,
            active,
            base: (1..=shards).zip(words).collect(),
            binding,
        })
    }
    fn persist(&self, root: &Path, hook: &Hook, counters: &Counters) -> Result<()> {
        let _timing = Measure::new(&counters.manifest_persist_ns);
        let mut b = if let Some(identity) = self.binding {
            let mut bytes = b"RLDOM002".to_vec();
            bytes.extend_from_slice(&identity);
            bytes
        } else {
            b"RLDOM001".to_vec()
        };
        for word in [self.first, self.active].iter().chain(self.base.values()) {
            b.extend(word.to_le_bytes());
        }
        b.extend(CRC32C.checksum(&b).to_le_bytes());
        let tmp = root.join("domain.meta.tmp");
        let mut out = File::create(&tmp)?;
        out.write_all(&b)?;
        out.sync_all()?;
        counters.manifest_syncs.fetch_add(1, Ordering::Relaxed);
        hook("metadata")?;
        fs::rename(tmp, root.join("domain.meta"))?;
        hook("manifest-renamed")?;
        sync_directory(root, counters)?;
        Ok(())
    }

    fn shard_binding(&self, shard: u32) -> Option<[u8; 16]> {
        self.binding.map(|mut binding| {
            binding[12..].copy_from_slice(&shard.to_le_bytes());
            binding
        })
    }

    fn segment_start(&self) -> u64 {
        if self.binding.is_some() {
            SEGMENT_HEADER
        } else {
            0
        }
    }
}

struct Measure<'a> {
    counter: &'a AtomicU64,
    started: Instant,
}

impl<'a> Measure<'a> {
    fn new(counter: &'a AtomicU64) -> Self {
        Self {
            counter,
            started: Instant::now(),
        }
    }
}

impl Drop for Measure<'_> {
    fn drop(&mut self) {
        self.counter
            .fetch_add(self.started.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

type Hook = Arc<dyn Fn(&str) -> io::Result<()> + Send + Sync>;

fn sync_directory(root: &Path, counters: &Counters) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(root)?.sync_all()?;
        counters.directory_syncs.fetch_add(1, Ordering::Relaxed);
    }
    #[cfg(not(unix))]
    let _ = (root, counters);
    Ok(())
}

fn segment(root: &Path, n: u64) -> PathBuf {
    root.join(format!("segment-{n:016x}"))
}

fn new_binding() -> [u8; 16] {
    let seed = RandomState::new();
    let mut identity = [0; 16];
    identity[..8].copy_from_slice(&seed.hash_one(0u8).to_le_bytes());
    identity[8..].copy_from_slice(&seed.hash_one(1u8).to_le_bytes());
    identity
}

fn segment_header(identity: [u8; 16], number: u64) -> [u8; SEGMENT_HEADER as usize] {
    let mut header = [0; SEGMENT_HEADER as usize];
    header[..8].copy_from_slice(b"RLDSEG01");
    header[8..24].copy_from_slice(&identity);
    header[24..32].copy_from_slice(&number.to_le_bytes());
    let checksum = CRC32C.checksum(&header[..36]);
    header[36..].copy_from_slice(&checksum.to_le_bytes());
    header
}

fn validate_segment(file: &dyn Vfs, binding: Option<[u8; 16]>, number: u64) -> Result<()> {
    if let Some(binding) = binding {
        let mut header = [0; SEGMENT_HEADER as usize];
        if file.len()? < SEGMENT_HEADER {
            return Err(Error::Corrupt("incomplete shared WAL segment header"));
        }
        file.read_at(0, &mut header)?;
        if header != segment_header(binding, number) {
            return Err(Error::Corrupt(
                "shared WAL segment identity or header checksum mismatch",
            ));
        }
    }
    Ok(())
}

fn validate_unreferenced_successor(file: &dyn Vfs, meta: &Metadata, number: u64) -> Result<()> {
    let len = file.len()?;
    let Some(binding) = meta.binding else {
        // Standalone research segments have no header.
        return if len == 0 {
            Ok(())
        } else {
            Err(Error::Corrupt("unreferenced nonempty successor segment"))
        };
    };
    if meta.active.checked_add(1) != Some(number) {
        return Err(Error::Corrupt("unexpected unreferenced successor segment"));
    }
    if len > SEGMENT_HEADER {
        return Err(Error::Corrupt("unreferenced successor contains payload"));
    }
    if len == SEGMENT_HEADER {
        return validate_segment(file, meta.binding, number);
    }
    // A process can exit after create_new and before the complete header
    // reaches storage. This unreferenced segment has never held published redo.
    let len = len as usize;
    let mut observed = [0; SEGMENT_HEADER as usize];
    if len != 0 {
        file.read_at(0, &mut observed[..len])?;
    }
    if observed[..len] != segment_header(binding, number)[..len] {
        return Err(Error::Corrupt("invalid unreferenced successor header"));
    }
    Ok(())
}

fn create_segment(
    root: &Path,
    number: u64,
    binding: Option<[u8; 16]>,
    counters: &Counters,
) -> Result<()> {
    let mut file = File::create_new(segment(root, number))?;
    if let Some(identity) = binding {
        file.write_all(&segment_header(identity, number))?;
    }
    file.sync_all()?;
    counters.segment_syncs.fetch_add(1, Ordering::Relaxed);
    sync_directory(root, counters)?;
    Ok(())
}

fn fail(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

struct SegmentFile {
    vfs: FileVfs,
    counters: Arc<Counters>,
    hook: Hook,
}
impl Vfs for SegmentFile {
    fn read_at(&self, o: u64, b: &mut [u8]) -> io::Result<()> {
        self.vfs.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> io::Result<()> {
        (self.hook)("append")?;
        if let Err(error) = (self.hook)("append-prefix") {
            self.vfs.write_at(o, &b[..b.len() / 2])?;
            return Err(error);
        }
        self.vfs.write_at(o, b)
    }
    fn sync_all(&self) -> io::Result<()> {
        (self.hook)("sync")?;
        self.vfs.sync_all()?;
        self.counters.segment_syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        self.vfs.len()
    }
    fn truncate(&self, n: u64) -> io::Result<()> {
        self.vfs.truncate(n)
    }
}

#[cfg(test)]
struct CheckpointTestFile {
    file: Arc<dyn Vfs>,
    hook: Hook,
}

#[cfg(test)]
impl Vfs for CheckpointTestFile {
    fn read_at(&self, offset: u64, bytes: &mut [u8]) -> io::Result<()> {
        self.file.read_at(offset, bytes)
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset >= 2 * crate::page::PAGE_SIZE as u64
            && thread::current().name() == Some("relay-native-checkpoint")
        {
            (self.hook)("checkpoint-dirty-page-write")?;
        }
        self.file.write_at(offset, bytes)
    }

    fn sync_all(&self) -> io::Result<()> {
        (self.hook)("checkpoint-data-file-sync")?;
        self.file.sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.file.truncate(length)
    }
}

struct Sealed {
    number: u64,
    end: BTreeMap<u32, u64>,
    bytes: u64,
}

struct PreparedSuccessor {
    number: u64,
    worker: thread::JoinHandle<Result<()>>,
}

struct Coordinator {
    root: PathBuf,
    meta: Metadata,
    active: SharedWal,
    sealed: VecDeque<Sealed>,
    checkpointed: BTreeMap<u32, u64>,
    config: DomainConfig,
    counters: Arc<Counters>,
    hook: Hook,
    buffer: Vec<u8>,
    budget: Option<Arc<crate::MemoryBudget>>,
    pressure_requested: Option<Instant>,
    successor: Option<PreparedSuccessor>,
    _lock: Arc<dyn Vfs>,
    _staging: Option<crate::MemoryReservation>,
}

impl Coordinator {
    fn successor_headroom(&self) -> u64 {
        if self.successor.is_some() {
            0
        } else {
            self.meta.segment_start()
        }
    }

    fn prepare_successor(&mut self) {
        let Some(binding) = self.meta.binding else {
            return;
        };
        let target = self.config.segment_bytes;
        if self.successor.is_some()
            || target < MIN_PREPARED_ROTATION_BYTES
            || self.active.offset < target - target / 4
            || self.counters.bytes.load(Ordering::Relaxed) + SEGMENT_HEADER
                > self.config.retained_bytes
            || self.meta.active - self.meta.first >= MAX_SEALED_SEGMENTS
        {
            return;
        }
        let Some(number) = self.meta.active.checked_add(1) else {
            return;
        };
        let root = self.root.clone();
        let counters = self.counters.clone();
        let hook = self.hook.clone();
        let domain_lock = self._lock.clone();
        // The single pending header is already part of retained capacity
        // before the worker can create it. Only rotation can admit payloads.
        self.add_retained(SEGMENT_HEADER);
        let worker = thread::Builder::new()
            .name("relay-wal-successor".into())
            .spawn(move || {
                let _domain_lock = domain_lock;
                #[cfg(feature = "benchmark-trace")]
                let started = benchmark_trace::wal_stalls_enabled().then(Instant::now);
                let created = create_segment(&root, number, Some(binding), &counters);
                #[cfg(feature = "benchmark-trace")]
                if let Some(started) = started {
                    let finished = Instant::now();
                    benchmark_trace::record(|| {
                        benchmark_trace::Record::WalSuccessor(benchmark_trace::WalSuccessor {
                            segment: number,
                            started,
                            finished,
                            succeeded: created.is_ok(),
                        })
                    });
                }
                created?;
                hook("successor-ready")?;
                Ok(())
            });
        match worker {
            Ok(worker) => self.successor = Some(PreparedSuccessor { number, worker }),
            Err(_) => {
                self.counters
                    .bytes
                    .fetch_sub(SEGMENT_HEADER, Ordering::Relaxed);
            }
        }
    }

    fn rotate(&mut self) -> Result<()> {
        let started = Instant::now();
        let needs_headroom = |domain: &Self| {
            domain.counters.bytes.load(Ordering::Relaxed) + domain.successor_headroom()
                > domain.config.retained_bytes
        };
        if needs_headroom(self) {
            self.reclaim()?;
        }
        let mut retired = self.collect_covered_prefix();
        if self.meta.active - self.meta.first >= MAX_SEALED_SEGMENTS || needs_headroom(self) {
            self.publish_reclamation(retired)?;
            return Err(Error::Overloaded);
        }
        let next = self
            .meta
            .active
            .checked_add(1)
            .ok_or(Error::Unsupported("segment position exhausted"))?;
        let path = segment(&self.root, next);
        let prepared = self.successor.take();
        let header_reserved = prepared.is_some();
        if let Some(prepared) = prepared {
            debug_assert_eq!(prepared.number, next);
            prepared
                .worker
                .join()
                .map_err(|_| io::Error::other("shared WAL successor worker failed"))??;
        } else {
            create_segment(&self.root, next, self.meta.binding, &self.counters)?;
        }
        (self.hook)("rotated-segment")?;
        let file = Arc::new(SegmentFile {
            vfs: FileVfs::open(&path)?,
            hook: self.hook.clone(),
            counters: self.counters.clone(),
        });
        let new = SharedWal::recover(
            file,
            self.meta.segment_start(),
            self.active.last.clone(),
            false,
            None,
            |_| Err(Error::Corrupt("new segment is not empty")),
        )?;
        self.sealed.push_back(Sealed {
            number: self.meta.active,
            end: self.active.last.clone(),
            bytes: self.active.offset,
        });
        self.meta.active = next;
        retired.extend(self.collect_covered_prefix());
        // The same durable manifest can publish the new active segment and
        // move the recovery start past all covered segments.
        self.meta.persist(&self.root, &self.hook, &self.counters)?;
        self.active = new;
        if !header_reserved {
            self.add_retained(self.meta.segment_start());
        }
        self.counters.active_segment.store(next, Ordering::Relaxed);
        // The durable manifest excludes this prefix. If a crash restores an
        // unlinked name before the next directory sync, recovery discards it.
        self.unlink_covered(retired)?;
        self.counters.rotations.fetch_add(1, Ordering::Relaxed);
        self.counters
            .rotation_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn add_retained(&self, bytes: u64) {
        let prior = self.counters.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.counters
            .peak_bytes
            .fetch_max(prior + bytes, Ordering::Relaxed);
    }

    fn collect_covered_prefix(&mut self) -> Vec<(u64, u64)> {
        let mut retired = Vec::new();
        while self.sealed.front().is_some_and(|s| {
            s.end
                .iter()
                .all(|(id, seq)| self.checkpointed.get(id) >= Some(seq))
        }) {
            let s = self.sealed.pop_front().expect("eligible");
            self.meta.first = s.number + 1;
            self.meta.base = s.end;
            retired.push((s.number, s.bytes));
        }
        retired
    }

    fn reclaim(&mut self) -> Result<()> {
        let retired = self.collect_covered_prefix();
        self.publish_reclamation(retired)
    }

    fn publish_reclamation(&self, retired: Vec<(u64, u64)>) -> Result<()> {
        if retired.is_empty() {
            return Ok(());
        }
        // Publish the new recovery starting point before unlinking any covered segment.
        self.meta.persist(&self.root, &self.hook, &self.counters)?;
        self.unlink_covered(retired)?;
        sync_directory(&self.root, &self.counters)?;
        Ok(())
    }

    fn unlink_covered(&self, retired: Vec<(u64, u64)>) -> Result<()> {
        for (n, bytes) in retired {
            (self.hook)("reclaim")?;
            fs::remove_file(segment(&self.root, n))?;
            self.counters.bytes.fetch_sub(bytes, Ordering::Relaxed);
            self.counters.reclaimed.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn persist(
        &mut self,
        pending: &mut [Request],
        _received: Instant,
        _formed: Instant,
    ) -> Result<()> {
        let bytes = pending
            .iter()
            .map(|r| r.payload.len() as u64 + HEADER)
            .sum::<u64>();
        // Leave enough capacity for the successor header, even when all
        // retained frames currently reside in the active segment.
        let at_capacity = |domain: &Self| {
            domain.counters.bytes.load(Ordering::Relaxed) + bytes + domain.successor_headroom()
                > domain.config.retained_bytes
        };
        #[cfg(feature = "benchmark-trace")]
        let trace_enabled = benchmark_trace::enabled();
        #[cfg(feature = "benchmark-trace")]
        let mut rotation = Duration::ZERO;
        #[cfg(feature = "benchmark-trace")]
        let mut reclaim = Duration::ZERO;
        if self.active.offset > self.meta.segment_start()
            && (self.active.offset + bytes > self.config.segment_bytes
                || (at_capacity(self)
                    && self
                        .active
                        .last
                        .iter()
                        .all(|(shard, end)| self.checkpointed[shard] >= *end)))
        {
            #[cfg(feature = "benchmark-trace")]
            let started = trace_enabled.then(Instant::now);
            self.rotate()?;
            #[cfg(feature = "benchmark-trace")]
            if let Some(started) = started {
                rotation = started.elapsed();
            }
        }
        if at_capacity(self) {
            #[cfg(feature = "benchmark-trace")]
            let started = trace_enabled.then(Instant::now);
            self.reclaim()?;
            #[cfg(feature = "benchmark-trace")]
            if let Some(started) = started {
                reclaim = started.elapsed();
            }
        }
        if at_capacity(self) {
            return Err(Error::Overloaded);
        }
        let mut entries = Vec::with_capacity(pending.len());
        for request in pending.iter_mut() {
            let sequence = self.active.last[&request.shard]
                .checked_add(1)
                .ok_or(Error::Unsupported("shard frame position exhausted"))?;
            entries.push(PreparedCommit {
                shard: request.shard,
                sequence,
                payload: std::mem::take(&mut request.payload),
            });
        }
        let persisted = if bytes as usize > GROUP_TARGET_BYTES {
            let _charge = self
                .budget
                .as_ref()
                .map(|budget| budget.reserve_class(MemoryClass::SharedWal, bytes as usize))
                .transpose()?;
            self.active
                .append_prepared(&entries, &mut Vec::new(), MAX_BYTES)?
        } else {
            let result =
                self.active
                    .append_prepared(&entries, &mut self.buffer, GROUP_TARGET_BYTES);
            self.counters
                .append_buffer_bytes
                .store(self.buffer.capacity() as u64, Ordering::Relaxed);
            result?
        };
        let mut positions = self.counters.positions.lock().expect("positions");
        for (entry, offset) in entries.iter().zip(persisted.offsets) {
            positions.insert(
                entry.shard,
                LogPosition {
                    segment: self.meta.active,
                    offset,
                    shard_frame: entry.sequence,
                },
            );
        }
        let _prior_barriers = self.counters.barriers.fetch_add(1, Ordering::Relaxed);
        self.counters
            .submissions
            .fetch_add(entries.len() as u64, Ordering::Relaxed);
        self.counters.transactions.fetch_add(
            pending.iter().map(|r| r.transactions as u64).sum(),
            Ordering::Relaxed,
        );
        self.counters.group_widths[entries.len() - 1].fetch_add(1, Ordering::Relaxed);
        self.counters
            .framing_ns
            .fetch_add(persisted.framing.as_nanos() as u64, Ordering::Relaxed);
        self.counters
            .append_ns
            .fetch_add(persisted.append.as_nanos() as u64, Ordering::Relaxed);
        self.counters
            .sync_ns
            .fetch_add(persisted.sync.as_nanos() as u64, Ordering::Relaxed);
        let bucket = COMMIT_SYNC_BUCKETS_US
            .partition_point(|&limit| persisted.sync.as_nanos() > u128::from(limit) * 1000);
        self.counters.commit_sync_histogram[bucket].fetch_add(1, Ordering::Relaxed);
        self.counters.append_calls.fetch_add(1, Ordering::Relaxed);
        self.counters
            .appended_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.counters.logical_payload_bytes.fetch_add(
            entries
                .iter()
                .map(|entry| entry.payload.logical_len() as u64)
                .sum(),
            Ordering::Relaxed,
        );
        self.counters.compact_submissions.fetch_add(
            entries
                .iter()
                .filter(|entry| entry.payload.is_compact())
                .count() as u64,
            Ordering::Relaxed,
        );
        self.add_retained(bytes);
        drop(positions);
        // A cold member can pin the first sealed segment while hot members keep
        // committing. Wake only lagging members while at least one full segment
        // of headroom remains for typical commits. The wakeup is rate limited.
        if self.config.proactive_retention
            && !self.sealed.is_empty()
            && self.config.retained_bytes / self.config.segment_bytes >= 4
            && self.counters.bytes.load(Ordering::Relaxed)
                >= self.config.retained_bytes - self.config.retained_bytes / 4
        {
            let requested = self.request_checkpoints();
            self.counters
                .proactive_notifications
                .fetch_add(requested, Ordering::Relaxed);
        }
        self.prepare_successor();
        #[cfg(feature = "benchmark-trace")]
        benchmark_trace::record_wal(
            _prior_barriers + 1,
            persisted.sync,
            !rotation.is_zero() || !reclaim.is_zero(),
            || benchmark_trace::Wal {
                barrier_number: _prior_barriers + 1,
                members: pending
                    .iter()
                    .map(|request| benchmark_trace::WalMember {
                        shard: request.shard,
                        transactions: request.transactions,
                        queued: request.queued,
                        prepare: request.envelope_prepare,
                    })
                    .collect(),
                received: _received,
                formed: _formed,
                framing_started: persisted.framing_started,
                append_started: persisted.append_started,
                sync_started: persisted.sync_started,
                sync_finished: persisted.sync_started + persisted.sync,
                finished: Instant::now(),
                bytes,
                rotation,
                reclaim,
            },
        );
        Ok(())
    }

    fn retention(&self, after: Option<u64>, limit: usize) -> RetentionPage {
        let mut page = RetentionPage {
            first: self.meta.first,
            active: self.meta.active,
            retained_bytes: self.counters.bytes.load(Ordering::Relaxed),
            limit_bytes: self.config.retained_bytes,
            checkpoint_frontiers: self.checkpointed.clone(),
            segments: Vec::with_capacity(limit),
            has_more: false,
        };
        let skip = after
            .map_or(0, |n| n.saturating_add(1).saturating_sub(self.meta.first))
            .min(self.sealed.len() as u64) as usize;
        for (segment, bytes, end) in self
            .sealed
            .iter()
            .skip(skip)
            .map(|s| (s.number, s.bytes, &s.end))
            .chain(std::iter::once((
                self.meta.active,
                self.active.offset,
                &self.active.last,
            )))
        {
            if after.is_some_and(|n| segment <= n) {
                continue;
            }
            if page.segments.len() == limit {
                page.has_more = true;
                break;
            }
            let reason = if segment == self.meta.active {
                RetentionReason::Active
            } else if end.iter().any(|(k, v)| self.checkpointed[k] < *v) {
                RetentionReason::AwaitingMemberCheckpoint
            } else {
                RetentionReason::CoveredAwaitingReclamation
            };
            page.segments.push(SegmentRetention {
                segment,
                bytes,
                reason,
                required: end.clone(),
            });
        }
        page
    }

    fn request_checkpoints(&mut self) -> u64 {
        if self
            .pressure_requested
            .is_some_and(|last| last.elapsed() < Duration::from_millis(100))
        {
            return 0;
        }
        self.pressure_requested = Some(Instant::now());
        let pinned = self
            .sealed
            .front()
            .map_or(&self.active.last, |segment| &segment.end);
        let notifiers = self
            .counters
            .checkpoint_notifiers
            .lock()
            .expect("checkpoint notifiers");
        let mut requested = 0;
        for (shard, end) in pinned {
            if self.checkpointed[shard] < *end
                && let Some(request) = notifiers.get(*shard as usize - 1)
            {
                request();
                requested += 1;
            }
        }
        requested
    }

    fn execute(&mut self, requests: &mut [Request], received: Instant) {
        let started = Instant::now();
        let result = if self.counters.failed.load(Ordering::Acquire) {
            Err(Error::Poisoned)
        } else if requests[0].payload.is_empty() {
            let shard = requests[0].shard;
            let start = Instant::now();
            let result = (|| {
                (self.hook)("checkpoint")?;
                let last = self.active.last[&shard];
                let checkpoint = requests[0].checkpoint_position.unwrap_or(last);
                if !(self.checkpointed[&shard]..=last).contains(&checkpoint) {
                    return Err(Error::Corrupt("invalid shared checkpoint frontier"));
                }
                self.checkpointed.insert(shard, checkpoint);
                self.counters
                    .frontiers
                    .lock()
                    .expect("frontiers")
                    .insert(shard, checkpoint);
                if requests[0].reply.is_some() {
                    self.reclaim()?;
                }
                Ok(())
            })();
            self.counters
                .checkpoint_notices
                .fetch_add(1, Ordering::Relaxed);
            self.counters
                .checkpoint_ns
                .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
            result
        } else {
            self.persist(requests, received, started)
        };
        if matches!(result, Err(Error::Overloaded)) {
            self.counters.rejected.fetch_add(1, Ordering::Relaxed);
            self.request_checkpoints();
        } else if result.is_err() {
            self.counters.failed.store(true, Ordering::Release);
            self.counters.failures.fetch_add(1, Ordering::Relaxed);
        }
        let _release = Measure::new(&self.counters.coordinator_release_ns);
        for request in requests {
            let Some(sender) = request.reply.take() else {
                continue;
            };
            // Shard publication is independent after the common fsync. A lost
            // reply or interrupted publication leaves recoverable native redo.
            let reply = match &result {
                Ok(()) if !self.counters.failed.load(Ordering::Acquire) => {
                    (self.hook)("publication").map_err(Error::from)
                }
                Ok(()) | Err(Error::Poisoned) => Err(Error::Poisoned),
                Err(Error::Overloaded) => Err(Error::Overloaded),
                Err(error) => Err(fail(error).into()),
            };
            if !matches!(reply, Ok(()) | Err(Error::Overloaded))
                && !self.counters.failed.swap(true, Ordering::AcqRel)
            {
                self.counters.failures.fetch_add(1, Ordering::Relaxed);
            }
            request.payload = PreparedPayload::default();
            request.pending.release();
            let _ = sender.send(reply);
        }
        self.counters
            .coordinator_busy_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    fn run(mut self, rx: mpsc::Receiver<Message>) {
        let mut waiting = None;
        let mut previous_singleton: Option<SingletonDispatch> = None;
        let mut adaptive = self
            .config
            .adaptive_groups
            .then(|| AdaptiveGroups::new(Instant::now(), self.config.group_delay.is_zero()));
        loop {
            let msg = waiting.take().or_else(|| {
                let _idle = Measure::new(&self.counters.coordinator_idle_ns);
                rx.recv().ok()
            });
            let first = match msg {
                Some(Message::Request(first)) => first,
                Some(Message::Inspect {
                    after,
                    limit,
                    reply,
                }) => {
                    let _ = reply.send(self.retention(after, limit));
                    continue;
                }
                Some(Message::Stop) | None => break,
            };
            let bytes = first.payload.len() + HEADER as usize;
            let checkpoint = first.payload.is_empty();
            let first_received = Instant::now();
            let mut voice = first.priority == Priority::Voice;
            let delay = self.config.group_delay;
            let reference_end = first.queued + delay;
            let mut end = reference_end;
            let mut wait_width = 2;
            if let Some(adaptive) = &mut adaptive
                && !checkpoint
            {
                let was_active = adaptive.active();
                adaptive.observe(first_received, &self.counters);
                let active = adaptive.active();
                if was_active != active {
                    self.counters
                        .adaptive_groups_active
                        .store(active, Ordering::Relaxed);
                    if active {
                        self.counters
                            .adaptive_group_activations
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                if !voice {
                    end = adaptive.deadline(reference_end, first_received, delay, bytes);
                    wait_width = adaptive.wait_width(delay, self.config.shards);
                }
            }
            let mut queue_to_formation = first_received.duration_since(first.queued);
            let mut group = vec![first];
            let mut total = bytes;
            while !checkpoint && !voice && group.len() < self.config.shards as usize {
                let available = rx.try_recv().ok().or_else(|| {
                    // Adaptive collection and the fixed singleton wait both
                    // use one deadline for the entire group.
                    if group.len() >= wait_width
                        || (wait_width > 2 && total + HEADER as usize >= GROUP_TARGET_BYTES)
                    {
                        return None;
                    }
                    let waiting_at = Instant::now();
                    let wait = end.saturating_duration_since(waiting_at);
                    if wait.is_zero() {
                        return None;
                    }
                    let dwell = Measure::new(&self.counters.group_wait_ns);
                    let received = rx.recv_timeout(wait).ok();
                    drop(dwell);
                    if end > reference_end {
                        let extension =
                            Instant::now().saturating_duration_since(waiting_at.max(reference_end));
                        if !extension.is_zero() {
                            self.counters
                                .adaptive_group_waits
                                .fetch_add(1, Ordering::Relaxed);
                            self.counters
                                .adaptive_group_wait_ns
                                .fetch_add(extension.as_nanos() as u64, Ordering::Relaxed);
                        }
                    }
                    received
                });
                let Some(msg) = available else {
                    break;
                };
                match msg {
                    Message::Request(r) if r.reply.is_none() => {
                        self.execute(&mut [r], first_received)
                    }
                    Message::Request(r)
                        if !r.payload.is_empty()
                            && total + r.payload.len() + HEADER as usize <= GROUP_TARGET_BYTES =>
                    {
                        total += r.payload.len() + HEADER as usize;
                        voice = r.priority == Priority::Voice;
                        queue_to_formation += r.queued.elapsed();
                        group.push(r);
                    }
                    other => {
                        waiting = Some(other);
                        break;
                    }
                }
            }
            if !checkpoint {
                let start = Instant::now();
                let dwell = start.duration_since(first_received);
                self.counters
                    .dwell_ns
                    .fetch_add(dwell.as_nanos() as u64, Ordering::Relaxed);
                let bucket = DWELL_BUCKETS_US
                    .partition_point(|&limit| dwell.as_nanos() > u128::from(limit) * 1000);
                self.counters.dwell_histogram[bucket].fetch_add(1, Ordering::Relaxed);
                self.counters.queue_wait_ns.fetch_add(
                    group
                        .iter()
                        .map(|r| start.duration_since(r.queued).as_nanos() as u64)
                        .sum(),
                    Ordering::Relaxed,
                );
                self.counters
                    .queue_to_formation_ns
                    .fetch_add(queue_to_formation.as_nanos() as u64, Ordering::Relaxed);
                if let Some(previous) = previous_singleton.take() {
                    self.counters
                        .singleton_dispatches_observed
                        .fetch_add(1, Ordering::Relaxed);
                    let earliest = group
                        .iter()
                        .filter_map(|request| {
                            previous.arrival_bucket(
                                request.shard,
                                request.priority,
                                request.payload.len() + HEADER as usize,
                                request.queued,
                            )
                        })
                        .min();
                    if let Some(bucket) = earliest {
                        self.counters.singleton_arrival_histogram[bucket]
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                if let [request] = group.as_slice()
                    && request.priority != Priority::Voice
                {
                    previous_singleton = Some(SingletonDispatch {
                        dispatched: start,
                        shard: request.shard,
                        bytes: total,
                    });
                }
            }
            self.execute(&mut group, first_received);
        }
        // Keep the domain file lock until the header worker stops touching
        // the directory. Startup can discard the unreferenced successor.
        if let Some(prepared) = self.successor.take() {
            let _ = prepared.worker.join();
        }
    }
}

struct AdaptiveGroups {
    window_start: Instant,
    window_sync_ns: u64,
    actual_pressure: bool,
    projection: Option<UnbatchedSync>,
}

#[derive(Default)]
struct UnbatchedSync {
    barriers: u64,
    submissions: u64,
    active: bool,
}

impl AdaptiveGroups {
    fn new(window_start: Instant, project_unbatched: bool) -> Self {
        Self {
            window_start,
            window_sync_ns: 0,
            actual_pressure: false,
            projection: project_unbatched.then(UnbatchedSync::default),
        }
    }

    fn active(&self) -> bool {
        self.actual_pressure || self.projection.as_ref().is_some_and(|work| work.active)
    }

    fn observe(&mut self, now: Instant, counters: &Counters) {
        let window = now.duration_since(self.window_start);
        if window < ADAPTIVE_GROUP_WINDOW {
            return;
        }
        let sync_ns = counters.sync_ns.load(Ordering::Relaxed);
        let busy = u128::from(sync_ns.saturating_sub(self.window_sync_ns));
        let threshold = if self.actual_pressure { 70 } else { 78 };
        self.actual_pressure = 100 * busy >= threshold * window.as_nanos();
        if let Some(projection) = &mut self.projection {
            // Successful persistence counts one barrier per batch and one
            // submission per shard envelope, independently of transaction count.
            let barriers = counters.barriers.load(Ordering::Relaxed);
            let submissions = counters.submissions.load(Ordering::Relaxed);
            let completed = barriers.saturating_sub(projection.barriers);
            let members = submissions.saturating_sub(projection.submissions);
            projection.barriers = barriers;
            projection.submissions = submissions;
            projection.active = completed != 0 && members >= completed && {
                // Project the total sync time for the completed envelopes if
                // each needed its own barrier. Compare the quotient and
                // remainder separately to avoid overflow in the cross-product.
                let projected = busy * u128::from(members);
                let completed = u128::from(completed);
                let target = window.as_nanos() * if projection.active { 90 } else { 100 };
                let whole = projected / completed;
                whole > target / 100
                    || (whole == target / 100
                        && projected % completed * 100 >= target % 100 * completed)
            };
        }
        self.window_start = now;
        self.window_sync_ns = sync_ns;
    }

    fn deadline(
        &self,
        reference: Instant,
        received: Instant,
        delay: Duration,
        bytes: usize,
    ) -> Instant {
        if !self.active() || bytes + HEADER as usize >= GROUP_TARGET_BYTES {
            return reference;
        }
        if delay.is_zero() {
            // Time queued behind the previous barrier offered no opportunity
            // to form this group. Bound the opportunity after observing it.
            return received + ADAPTIVE_COLLECTION_WAIT;
        }
        reference + ADAPTIVE_GROUP_EXTENSION.min(MAX_GROUP_DELAY - delay)
    }

    fn wait_width(&self, delay: Duration, shards: u32) -> usize {
        if self.active() && delay.is_zero() {
            (shards as usize).min(ADAPTIVE_COLLECTION_WIDTH)
        } else {
            2
        }
    }
}

struct SingletonDispatch {
    dispatched: Instant,
    shard: u32,
    bytes: usize,
}

impl SingletonDispatch {
    fn arrival_bucket(
        &self,
        shard: u32,
        priority: Priority,
        bytes: usize,
        queued: Instant,
    ) -> Option<usize> {
        if shard == self.shard
            || priority == Priority::Voice
            || self.bytes + bytes > GROUP_TARGET_BYTES
        {
            return None;
        }
        let elapsed = queued.checked_duration_since(self.dispatched)?;
        let bucket = SINGLETON_ARRIVAL_BUCKETS_US
            .partition_point(|&limit| elapsed > Duration::from_micros(limit));
        (bucket < SINGLETON_ARRIVAL_BUCKETS_US.len()).then_some(bucket)
    }
}

struct Request {
    shard: u32,
    payload: PreparedPayload,
    transactions: usize,
    priority: Priority,
    queued: Instant,
    #[cfg(feature = "benchmark-trace")]
    envelope_prepare: Duration,
    reply: Option<mpsc::Sender<Result<()>>>,
    checkpoint_position: Option<u64>,
    pending: PendingPayloadBytes,
}

struct PendingPayloadBytes {
    bytes: u64,
    submission: bool,
    counters: Arc<Counters>,
}

impl PendingPayloadBytes {
    fn new(bytes: usize, submission: bool, counters: Arc<Counters>) -> Self {
        let bytes = bytes as u64;
        let prior = counters
            .pending_payload_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        counters
            .peak_pending_payload_bytes
            .fetch_max(prior + bytes, Ordering::Relaxed);
        if submission {
            counters.pending_submissions.fetch_add(1, Ordering::Relaxed);
        }
        Self {
            bytes,
            submission,
            counters,
        }
    }

    fn release(&mut self) {
        self.counters
            .pending_payload_bytes
            .fetch_sub(std::mem::take(&mut self.bytes), Ordering::Relaxed);
        if std::mem::take(&mut self.submission) {
            self.counters
                .pending_submissions
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Drop for PendingPayloadBytes {
    fn drop(&mut self) {
        self.release();
    }
}
enum Message {
    Request(Request),
    Inspect {
        after: Option<u64>,
        limit: usize,
        reply: mpsc::Sender<RetentionPage>,
    },
    Stop,
}

struct WalView {
    shard: u32,
    projection: FileVfs,
    offset: AtomicU64,
    checkpoint: AtomicBool,
    projection_active: AtomicBool,
    max_payload: usize,
    prepare_wal_envelopes: bool,
    compact_wal: bool,
    budget: Option<Arc<crate::MemoryBudget>>,
    tx: mpsc::SyncSender<Message>,
    counters: Arc<Counters>,
}

impl WalView {
    fn submit(&self, payload: Vec<u8>, transactions: usize, priority: Priority) -> Result<()> {
        let (send, receive) = mpsc::channel();
        self.enqueue(payload, transactions, priority, Some(send), None)?;
        receive.recv().map_err(|_| Error::Poisoned)?
    }

    fn enqueue(
        &self,
        payload: Vec<u8>,
        transactions: usize,
        priority: Priority,
        reply: Option<mpsc::Sender<Result<()>>>,
        checkpoint_position: Option<u64>,
    ) -> Result<()> {
        if self.counters.failed.load(Ordering::Acquire) {
            return Err(Error::Poisoned);
        }
        #[cfg(feature = "benchmark-trace")]
        let mut envelope_prepare = Duration::ZERO;
        let payload = if !payload.is_empty() && (self.prepare_wal_envelopes || self.compact_wal) {
            let _time = Measure::new(&self.counters.envelope_prepare_ns);
            self.counters
                .preparing_envelopes
                .fetch_add(1, Ordering::Relaxed);
            let prepared = PreparedPayload::new(
                payload,
                self.compact_wal,
                self.prepare_wal_envelopes,
                self.budget.as_ref(),
            );
            self.counters
                .preparing_envelopes
                .fetch_sub(1, Ordering::Relaxed);
            #[cfg(feature = "benchmark-trace")]
            if benchmark_trace::enabled() {
                envelope_prepare = _time.started.elapsed();
            }
            prepared
        } else {
            PreparedPayload::new(payload, false, false, None)
        };
        let pending = PendingPayloadBytes::new(
            payload.capacity(),
            !payload.is_empty(),
            self.counters.clone(),
        );
        self.tx
            .send(Message::Request(Request {
                shard: self.shard,
                payload,
                transactions,
                priority,
                queued: Instant::now(),
                #[cfg(feature = "benchmark-trace")]
                envelope_prepare,
                reply,
                checkpoint_position,
                pending,
            }))
            .map_err(|_| Error::Poisoned)
    }
}

impl Vfs for WalView {
    fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.projection.read_at(offset, out)
    }
    fn write_at(&self, _offset: u64, _bytes: &[u8]) -> io::Result<()> {
        Err(fail("shared WAL writes require a complete atomic append"))
    }

    fn sync_all(&self) -> io::Result<()> {
        if self.checkpoint.swap(false, Ordering::Relaxed) {
            self.submit(Vec::new(), 0, Priority::Bulk).map_err(fail)?;
        }
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.offset.load(Ordering::Relaxed))
    }

    fn truncate(&self, len: u64) -> io::Result<()> {
        if len != 0 {
            return Err(fail("incomplete native frame inside shared envelope"));
        }
        if self.projection_active.swap(false, Ordering::Relaxed) {
            self.projection.truncate(0)?;
        }
        self.offset.store(0, Ordering::Relaxed);
        self.checkpoint.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn durable_append(
        &self,
        offset: u64,
        staged: &mut Vec<u8>,
        transactions: usize,
        priority: Priority,
    ) -> Result<WalIoTiming> {
        if staged.is_empty() || staged.len() > self.max_payload {
            return Err(Error::Unsupported(
                "shared WAL submission exceeds frame limit",
            ));
        }
        if self.offset.load(Ordering::Relaxed) != offset || self.checkpoint.load(Ordering::Relaxed)
        {
            return Err(Error::Corrupt("shared WAL requires sequential append"));
        }
        let bytes = staged.len() as u64;
        let start = Instant::now();
        self.submit(std::mem::take(staged), transactions, priority)?;
        self.offset.store(offset + bytes, Ordering::Relaxed);
        Ok(WalIoTiming {
            append: Duration::ZERO,
            sync: start.elapsed(),
        })
    }

    fn wal_append_limit(&self) -> Option<usize> {
        Some(self.max_payload)
    }

    fn reset_wal(&self, defer_reclaim: bool) -> io::Result<()> {
        self.truncate(0)?;
        if !defer_reclaim {
            return self.sync_all();
        }
        // A shard's committer sends this after durable data and metadata and
        // before its next append. The coordinator processes the notice in
        // sender order and can reclaim the covered prefix at the next rotation.
        self.enqueue(Vec::new(), 0, Priority::Bulk, None, None)
            .map_err(fail)?;
        self.checkpoint.store(false, Ordering::Relaxed);
        Ok(())
    }

    fn wal_checkpoint_position(&self) -> Option<u64> {
        self.counters
            .positions
            .lock()
            .expect("positions")
            .get(&self.shard)
            .map(|position| position.shard_frame)
    }

    fn publish_wal_checkpoint(&self, position: u64) -> io::Result<()> {
        self.enqueue(Vec::new(), 0, Priority::Bulk, None, Some(position))
            .map_err(fail)
    }
}

/// A dedicated log directory with a fixed one-based physical shard inventory.
pub struct SharedDomain {
    engines: Vec<Arc<Engine>>,
    tx: mpsc::SyncSender<Message>,
    worker: Option<thread::JoinHandle<()>>,
    counters: Arc<Counters>,
}

impl SharedDomain {
    pub fn open(root: &Path, config: DomainConfig, engine: Config) -> Result<Self> {
        Self::open_inner(root, config, engine, Arc::new(|_| Ok(())))
    }

    fn open_inner(root: &Path, config: DomainConfig, engine: Config, hook: Hook) -> Result<Self> {
        Self::open_domain(root, config, engine, None, hook)
    }

    /// Create or recover a domain for the given ordered physical shard files.
    /// A newly initialized domain requires fresh files. Existing checksummed
    /// data-file bindings are validated before rebuilding or replaying the log.
    pub fn open_with_paths(
        root: &Path,
        config: DomainConfig,
        engine: Config,
        paths: &[PathBuf],
    ) -> Result<Self> {
        Self::open_domain(root, config, engine, Some(paths), Arc::new(|_| Ok(())))
    }

    fn open_domain(
        root: &Path,
        config: DomainConfig,
        engine: Config,
        paths: Option<&[PathBuf]>,
        hook: Hook,
    ) -> Result<Self> {
        if paths.is_some() && !cfg!(unix) {
            return Err(Error::Unsupported(
                "integrated shared WAL requires directory synchronization on a Unix target",
            ));
        }
        if !(1..=32).contains(&config.shards)
            || !(4096..=MAX_LOG).contains(&config.segment_bytes)
            || !(config.segment_bytes.max(8192)..=MAX_RETAINED_BYTES)
                .contains(&config.retained_bytes)
            || config.group_delay > MAX_GROUP_DELAY
            || paths.is_some_and(|paths| paths.len() != config.shards as usize)
        {
            return Err(Error::Unsupported(
                "invalid shared durability domain limits",
            ));
        }
        let counters = Arc::new(Counters::default());
        fs::create_dir_all(root)?;
        let lock = open_locked_data(&root.join("domain.lock"))?;
        let initialized = root.join("domain.meta").try_exists()?;
        if !initialized
            && fs::read_dir(root)?.any(|e| e.is_ok_and(|e| e.file_name() != "domain.lock"))
        {
            return Err(Error::Corrupt(
                "domain initialization interrupted or directory is not empty",
            ));
        }
        let mut meta = Metadata {
            first: 0,
            active: 0,
            base: (1..=config.shards).map(|id| (id, 0)).collect(),
            binding: paths.map(|_| new_binding()),
        };
        if initialized {
            meta = Metadata::load(root, config.shards, paths.is_some())?;
        }
        // Envelope ownership moves out of the already charged native WAL
        // buffers. The domain reserves only its append buffer and bounded
        // bookkeeping (three maps per shard, small queue and segment nodes).
        let staging = engine
            .memory_budget
            .as_ref()
            .map(|b| {
                let per_segment = 96 + 64 * config.shards as usize;
                b.reserve_class(
                    MemoryClass::SharedWal,
                    GROUP_TARGET_BYTES + MAX_SEALED_SEGMENTS as usize * per_segment,
                )
            })
            .transpose()?;
        let mut shards = Vec::new();
        for id in 1..=config.shards {
            let path = paths.map_or_else(
                || root.join(format!("shard-{id}.data")),
                |paths| paths[id as usize - 1].clone(),
            );
            if initialized && (!path.is_file() || path.metadata()?.len() == 0) {
                return Err(Error::Corrupt("missing domain shard"));
            }
            let data = open_locked_data(&path)?;
            #[cfg(test)]
            let data: Arc<dyn Vfs> = if engine.checkpoint_schedule.background_sync {
                Arc::new(CheckpointTestFile {
                    file: data,
                    hook: hook.clone(),
                })
            } else {
                data
            };
            let binding = meta.shard_binding(id);
            if let Some(binding) = binding {
                let mut independent = path.as_os_str().to_owned();
                independent.push("-wal");
                match fs::metadata(independent) {
                    Ok(metadata) if metadata.len() != 0 => {
                        return Err(Error::Corrupt("shared WAL shard has an independent log"));
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                if initialized {
                    verify_wal_binding(&data, binding)?;
                } else if !data.is_empty()? {
                    return Err(Error::Corrupt(
                        "new durability domain requires empty shard data",
                    ));
                }
            }
            let view = FileVfs::open(&root.join(format!("shard-{id}.projection")))?;
            view.truncate(0)?;
            shards.push((data, view, 0u64, binding, path));
        }
        if !initialized {
            create_segment(root, 0, meta.binding, &counters)?;
        }
        let mut active = None;
        let mut sealed = VecDeque::new();
        let mut last = meta.base.clone();
        let mut bytes = 0;
        let mut positions = BTreeMap::new();
        for n in meta.first..=meta.active {
            let path = segment(root, n);
            if !path.is_file() {
                return Err(Error::Corrupt("missing shared WAL segment"));
            }
            let file = Arc::new(SegmentFile {
                vfs: FileVfs::open(&path)?,
                hook: hook.clone(),
                counters: counters.clone(),
            });
            let initial = file.len()?;
            validate_segment(&*file, meta.binding, n)?;
            bytes += initial;
            if bytes > config.retained_bytes {
                return Err(Error::Unsupported(
                    "domain retention exceeds configured capacity",
                ));
            }
            let wal = SharedWal::recover(
                file,
                meta.segment_start(),
                last,
                n == meta.active,
                engine.memory_budget.as_ref(),
                |frame| {
                    hook("recover")?;
                    positions.insert(
                        frame.commit.shard,
                        LogPosition {
                            segment: n,
                            offset: frame.offset,
                            shard_frame: frame.commit.sequence,
                        },
                    );
                    let (_, v, offset, _, _) = frame
                        .commit
                        .shard
                        .checked_sub(1)
                        .and_then(|i| shards.get_mut(i as usize))
                        .ok_or(Error::Corrupt("unregistered WAL shard"))?;
                    v.write_at(*offset, &frame.commit.payload)?;
                    *offset += frame.commit.payload.len() as u64;
                    Ok(())
                },
            )?;
            if n < meta.active && wal.offset != initial {
                return Err(Error::Corrupt("incomplete sealed shared WAL"));
            }
            bytes -= initial - wal.offset;
            last = wal.last.clone();
            if n == meta.active {
                active = Some(wal);
            } else {
                sealed.push_back(Sealed {
                    number: n,
                    end: last.clone(),
                    bytes: wal.offset,
                });
            }
        }
        // A crash can leave covered segments, or an empty successor created before
        // its metadata rename. Only metadata identifies authoritative segments.
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if let Some(n) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.strip_prefix("segment-"))
                .filter(|s| s.len() == 16)
                .and_then(|s| u64::from_str_radix(s, 16).ok())
                && (n < meta.first || n > meta.active)
            {
                if n > meta.active {
                    validate_unreferenced_successor(&FileVfs::open(&entry.path())?, &meta, n)?;
                }
                fs::remove_file(entry.path())?;
            }
        }
        sync_directory(root, &counters)?;
        counters.bytes.store(bytes, Ordering::Relaxed);
        counters.peak_bytes.store(bytes, Ordering::Relaxed);
        counters
            .active_segment
            .store(meta.active, Ordering::Relaxed);
        *counters.positions.lock().expect("positions") = positions;
        *counters.frontiers.lock().expect("frontiers") = meta.base.clone();
        let coordinator = Coordinator {
            root: root.into(),
            checkpointed: meta.base.clone(),
            meta: Metadata {
                first: meta.first,
                active: meta.active,
                base: meta.base.clone(),
                binding: meta.binding,
            },
            active: active.expect("active segment"),
            sealed,
            config,
            counters: counters.clone(),
            hook: hook.clone(),
            buffer: Vec::new(),
            budget: engine.memory_budget.clone(),
            pressure_requested: None,
            successor: None,
            _lock: lock,
            _staging: staging,
        };
        // Each shard can have one queued checkpoint notice and one following
        // synchronous commit or explicit checkpoint request outstanding.
        let (tx, rx) = mpsc::sync_channel(config.shards as usize * 2);
        let worker = thread::Builder::new()
            .name("relay-shared-wal".into())
            .spawn(move || coordinator.run(rx))?;
        let mut domain = Self {
            engines: Vec::new(),
            tx,
            worker: Some(worker),
            counters,
        };
        let max_payload = (config.retained_bytes - 2 * meta.segment_start() - HEADER)
            .min(MAX_BYTES as u64 - HEADER) as usize;
        let checkpoint_writeback = (engine.checkpoint_schedule.background_sync
            && config.shards > 1)
            .then(|| Arc::new(CheckpointWriteback::default()));
        for (i, (data, projection, length, binding, path)) in shards.into_iter().enumerate() {
            let mut shard_config = engine.clone();
            let group_seed = root.file_name().map_or(0, |name| {
                name.as_encoded_bytes().iter().fold(0_u64, |state, &byte| {
                    state.wrapping_mul(131).wrapping_add(u64::from(byte))
                })
            });
            shard_config.checkpoint_schedule = shard_config
                .checkpoint_schedule
                .for_shard(group_seed.wrapping_mul(32).wrapping_add(i as u64 + 1));
            let wal = Arc::new(WalView {
                shard: i as u32 + 1,
                projection,
                offset: AtomicU64::new(length),
                checkpoint: AtomicBool::new(false),
                projection_active: AtomicBool::new(length != 0),
                max_payload,
                prepare_wal_envelopes: config.prepare_wal_envelopes,
                compact_wal: config.compact_wal,
                budget: engine.memory_budget.clone(),
                tx: domain.tx.clone(),
                counters: domain.counters.clone(),
            });
            let shard = Arc::new(Engine::open_with_wal_binding(
                data,
                wal,
                shard_config,
                binding,
                checkpoint_writeback.clone(),
            )?);
            #[cfg(feature = "benchmark-trace")]
            shard.set_trace_shard(i as u32 + 1);
            if !initialized && paths.is_some() {
                sync_directory(path.parent().unwrap_or(Path::new(".")), &domain.counters)?;
            }
            domain
                .counters
                .checkpoint_notifiers
                .lock()
                .expect("checkpoint notifiers")
                .push(shard.checkpoint_notifier());
            domain.engines.push(shard);
        }
        if !initialized {
            meta.persist(root, &hook, &domain.counters)?;
            sync_directory(
                root.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
                &domain.counters,
            )?;
        }
        Ok(domain)
    }

    pub fn shard(&self, id: u32) -> Result<&Engine> {
        self.shard_arc(id).map(Arc::as_ref)
    }

    /// The domain must outlive any cloned engine handle.
    pub fn shard_handle(&self, id: u32) -> Result<Arc<Engine>> {
        self.shard_arc(id).cloned()
    }

    fn shard_arc(&self, id: u32) -> Result<&Arc<Engine>> {
        if self.counters.failed.load(Ordering::Acquire) {
            return Err(Error::Poisoned);
        }
        id.checked_sub(1)
            .and_then(|i| self.engines.get(i as usize))
            .ok_or(Error::Unsupported("unknown domain shard"))
    }

    /// Import a logical shard archive before publishing a fresh domain.
    pub fn restore_initial_archive(
        &mut self,
        id: u32,
        archive: &Path,
    ) -> Result<crate::BackupInfo> {
        let shard = id
            .checked_sub(1)
            .and_then(|i| self.engines.get_mut(i as usize))
            .ok_or(Error::Unsupported("unknown domain shard"))?;
        if Arc::strong_count(shard) != 1 {
            return Err(Error::Unsupported(
                "cannot restore a domain shard with live handles",
            ));
        }
        shard.restore_private_archive(archive)
    }

    /// Last retained or newly synchronized global position for each shard.
    pub fn positions(&self) -> BTreeMap<u32, LogPosition> {
        self.counters.positions.lock().expect("positions").clone()
    }
    /// Inspect at most 16 segments and 32 members via the bounded coordinator
    /// queue. A saturated or unresponsive coordinator reports overload.
    pub fn retention(&self, after: Option<u64>, limit: usize) -> Result<RetentionPage> {
        if !(1..=16).contains(&limit) {
            return Err(Error::Unsupported("retention page limit must be 1 to 16"));
        }
        let (reply, result) = mpsc::channel();
        self.tx
            .try_send(Message::Inspect {
                after,
                limit,
                reply,
            })
            .map_err(|e| match e {
                mpsc::TrySendError::Full(_) => Error::Overloaded,
                mpsc::TrySendError::Disconnected(_) => Error::Poisoned,
            })?;
        result
            .recv_timeout(Duration::from_millis(100))
            .map_err(|e| match e {
                mpsc::RecvTimeoutError::Timeout => Error::Overloaded,
                mpsc::RecvTimeoutError::Disconnected => Error::Poisoned,
            })
    }
    pub fn checkpoint_frontiers(&self) -> BTreeMap<u32, u64> {
        self.counters.frontiers.lock().expect("frontiers").clone()
    }
    pub fn stats(&self) -> DomainStats {
        let count = |value: &AtomicU64| value.load(Ordering::Relaxed);
        DomainStats {
            barriers: count(&self.counters.barriers),
            shard_submissions: count(&self.counters.submissions),
            logical_transactions: count(&self.counters.transactions),
            shards_per_barrier: std::array::from_fn(|i| count(&self.counters.group_widths[i])),
            dwell_histogram: std::array::from_fn(|i| count(&self.counters.dwell_histogram[i])),
            dwell_ns: count(&self.counters.dwell_ns),
            queue_wait_ns: count(&self.counters.queue_wait_ns),
            queue_to_formation_ns: count(&self.counters.queue_to_formation_ns),
            envelope_prepare_ns: count(&self.counters.envelope_prepare_ns),
            coordinator_busy_ns: count(&self.counters.coordinator_busy_ns),
            coordinator_idle_ns: count(&self.counters.coordinator_idle_ns),
            group_wait_ns: count(&self.counters.group_wait_ns),
            singleton_dispatches_observed: count(&self.counters.singleton_dispatches_observed),
            singleton_arrival_histogram: std::array::from_fn(|i| {
                count(&self.counters.singleton_arrival_histogram[i])
            }),
            adaptive_groups_active: self.counters.adaptive_groups_active.load(Ordering::Relaxed),
            adaptive_group_activations: count(&self.counters.adaptive_group_activations),
            adaptive_group_waits: count(&self.counters.adaptive_group_waits),
            adaptive_group_wait_ns: count(&self.counters.adaptive_group_wait_ns),
            coordinator_release_ns: count(&self.counters.coordinator_release_ns),
            manifest_persist_ns: count(&self.counters.manifest_persist_ns),
            preparing_envelopes: count(&self.counters.preparing_envelopes),
            pending_submissions: count(&self.counters.pending_submissions),
            framing_ns: count(&self.counters.framing_ns),
            append_ns: count(&self.counters.append_ns),
            sync_ns: count(&self.counters.sync_ns),
            commit_sync_histogram: std::array::from_fn(|i| {
                count(&self.counters.commit_sync_histogram[i])
            }),
            append_calls: count(&self.counters.append_calls),
            appended_bytes: count(&self.counters.appended_bytes),
            logical_payload_bytes: count(&self.counters.logical_payload_bytes),
            compact_submissions: count(&self.counters.compact_submissions),
            envelope_overhead_bytes: count(&self.counters.submissions) * HEADER,
            pending_payload_bytes: count(&self.counters.pending_payload_bytes),
            peak_pending_payload_bytes: count(&self.counters.peak_pending_payload_bytes),
            append_buffer_bytes: count(&self.counters.append_buffer_bytes),
            rejected_groups: count(&self.counters.rejected),
            failed_groups: count(&self.counters.failures),
            checkpoint_notices: count(&self.counters.checkpoint_notices),
            checkpoint_ns: count(&self.counters.checkpoint_ns),
            data_file_syncs: self.engines.iter().map(|e| e.file_io_stats().0.syncs).sum(),
            segment_file_syncs: count(&self.counters.segment_syncs),
            manifest_file_syncs: count(&self.counters.manifest_syncs),
            directory_syncs: count(&self.counters.directory_syncs),
            retained_bytes: count(&self.counters.bytes),
            peak_retained_bytes: count(&self.counters.peak_bytes),
            active_segment: count(&self.counters.active_segment),
            segment_rotations: count(&self.counters.rotations),
            segment_rotation_ns: count(&self.counters.rotation_ns),
            reclaimed_segments: count(&self.counters.reclaimed),
            proactive_checkpoint_notifications: count(&self.counters.proactive_notifications),
            recovery_required: self.counters.failed.load(Ordering::Acquire),
        }
    }
}

impl Drop for SharedDomain {
    fn drop(&mut self) {
        self.engines.clear();
        let _ = self.tx.send(Message::Stop);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CommitOptions, PreparedTransaction, WriteBatch};
    use std::sync::Barrier;

    fn config() -> DomainConfig {
        DomainConfig {
            shards: 2,
            segment_bytes: 8192,
            retained_bytes: 2 << 20,
            group_delay: Duration::from_millis(2),
            ..DomainConfig::default()
        }
    }
    fn put(d: &SharedDomain, shard: u32, i: u64) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(i.to_be_bytes(), [shard as u8]);
        d.shard(shard)?.commit(b, CommitOptions::default())?;
        Ok(())
    }
    fn value(d: &SharedDomain, id: u32, i: u64) -> Option<Vec<u8>> {
        d.shard(id).unwrap().get(&i.to_be_bytes()).unwrap()
    }

    #[test]
    fn adaptive_grouping_applies_hysteresis_to_completed_sync_windows() {
        let start = Instant::now();
        let mut adaptive = AdaptiveGroups::new(start, false);
        let counters = Counters::default();
        let mut observe = |millis, sync_ns| {
            counters.sync_ns.store(sync_ns, Ordering::Relaxed);
            adaptive.observe(start + Duration::from_millis(millis), &counters);
            adaptive.active()
        };
        assert!(!observe(499, 390_000_000));
        assert!(observe(500, 390_000_000));
        assert!(observe(1000, 745_000_000));
        assert!(!observe(1500, 1_094_000_000));
        assert!(!observe(2000, 1_464_000_000));
        assert!(observe(2500, 1_854_000_000));
        assert!(!observe(4000, 2_040_000_000));
    }

    #[test]
    fn adaptive_grouping_holds_projected_pressure_after_batches_reduce_sync_occupancy() {
        let start = Instant::now();
        let mut adaptive = AdaptiveGroups::new(start, true);
        let mut fixed = AdaptiveGroups::new(start, false);
        let counters = Counters::default();
        let mut observe = |millis, sync_ns, barriers, submissions| {
            counters.sync_ns.store(sync_ns, Ordering::Relaxed);
            counters.barriers.store(barriers, Ordering::Relaxed);
            counters.submissions.store(submissions, Ordering::Relaxed);
            let now = start + Duration::from_millis(millis);
            adaptive.observe(now, &counters);
            fixed.observe(now, &counters);
            assert!(!fixed.active());
            assert!(!adaptive.actual_pressure);
            adaptive.active()
        };
        assert!(!observe(499, 250_000_000, 100, 200));
        assert!(observe(500, 250_000_000, 100, 200)); // 100% projected demand.
        assert!(observe(1000, 475_000_000, 150, 305)); // 94.5% projected demand.
        assert!(!observe(1500, 699_500_000, 200, 405)); // 89.8% projected demand.
        assert!(!observe(2000, 937_000_000, 250, 505)); // 95% cannot reactivate.
        assert!(observe(2500, 1_187_000_000, 300, 605));
        assert!(!observe(3000, 1_187_000_000, 300, 605)); // No barriers completed.
    }

    #[test]
    fn adaptive_grouping_respects_the_existing_submission_deadline_cap() {
        let submitted = Instant::now();
        let received = submitted + Duration::from_millis(3);
        let mut adaptive = AdaptiveGroups::new(submitted, true);
        let normal = Duration::from_millis(1);
        let reference = submitted + normal;
        assert!(!DomainConfig::default().adaptive_groups);
        assert_eq!(
            adaptive.deadline(reference, received, normal, 1024),
            reference
        );
        assert_eq!(
            adaptive.deadline(submitted, received, Duration::ZERO, 1024),
            submitted
        );

        adaptive.actual_pressure = true;
        assert_eq!(
            adaptive.deadline(reference, received, normal, 1024),
            reference + ADAPTIVE_GROUP_EXTENSION
        );
        assert_eq!(
            adaptive.deadline(submitted, received, Duration::ZERO, 1024),
            received + Duration::from_millis(2)
        );
        assert_eq!(
            adaptive.deadline(submitted, received, Duration::ZERO, GROUP_TARGET_BYTES),
            submitted
        );
        assert_eq!(
            adaptive.deadline(reference, received, normal, GROUP_TARGET_BYTES),
            reference
        );
        let near_cap = MAX_GROUP_DELAY - Duration::from_micros(100);
        assert_eq!(
            adaptive.deadline(submitted + near_cap, received, near_cap, 1024),
            submitted + MAX_GROUP_DELAY
        );
    }

    #[test]
    fn wider_collection_requires_active_adaptive_grouping_and_zero_fixed_delay() {
        let start = Instant::now();
        let mut adaptive = AdaptiveGroups::new(start, true);
        assert_eq!(adaptive.wait_width(Duration::ZERO, 4), 2);

        adaptive.projection.as_mut().unwrap().active = true;
        assert_eq!(adaptive.wait_width(Duration::from_micros(400), 4), 2);
        for (shards, width) in [(1, 1), (2, 2), (3, 3), (4, 4), (32, 4)] {
            assert_eq!(adaptive.wait_width(Duration::ZERO, shards), width);
        }
    }

    #[test]
    fn singleton_readiness_buckets_require_independent_eligible_arrivals() {
        let dispatched = Instant::now();
        let singleton = SingletonDispatch {
            dispatched,
            shard: 1,
            bytes: GROUP_TARGET_BYTES - 1024,
        };
        let arrival = |after| dispatched + Duration::from_micros(after);
        let realtime = Priority::Realtime;
        for (after, bucket) in [
            (0, Some(0)),
            (250, Some(0)),
            (251, Some(1)),
            (500, Some(1)),
            (501, Some(2)),
            (1_000, Some(2)),
            (1_001, None),
        ] {
            assert_eq!(
                singleton.arrival_bucket(2, realtime, 1024, arrival(after)),
                bucket
            );
        }
        assert_eq!(
            singleton.arrival_bucket(1, realtime, 1024, arrival(100)),
            None
        );
        assert_eq!(
            singleton.arrival_bucket(2, Priority::Voice, 1024, arrival(100)),
            None
        );
        assert_eq!(
            singleton.arrival_bucket(2, realtime, 1025, arrival(100)),
            None
        );
        let before = dispatched - Duration::from_micros(1);
        assert_eq!(singleton.arrival_bucket(2, realtime, 1024, before), None);
    }

    #[test]
    fn ready_shard_envelopes_wait_for_their_own_ordered_barrier() {
        for fail_barrier in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let config = DomainConfig {
                prepare_wal_envelopes: true,
                segment_bytes: 1 << 20,
                group_delay: Duration::ZERO,
                ..config()
            };
            let engine = Config {
                dirty_cache_pages: 64,
                ..Config::default()
            };
            let armed = Arc::new(AtomicBool::new(false));
            let inject = armed.clone();
            let (entered_tx, entered_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let resume = Mutex::new(resume_rx);
            let hook: Hook = Arc::new(move |point| {
                if point == "sync" && inject.swap(false, Ordering::AcqRel) {
                    entered_tx.send(()).map_err(fail)?;
                    resume
                        .lock()
                        .expect("barrier test")
                        .recv_timeout(Duration::from_secs(5))
                        .map_err(fail)?;
                    if fail_barrier {
                        return Err(io::Error::other("injected shared barrier failure"));
                    }
                }
                Ok(())
            });
            let domain =
                SharedDomain::open_inner(dir.path(), config, engine.clone(), hook).unwrap();
            let shard = domain.shard(2).unwrap();
            let key = b"ordered";
            let mut seed = WriteBatch::new();
            seed.put(key, [0]);
            shard.commit(seed, CommitOptions::default()).unwrap();
            let snapshot = shard.snapshot();
            let baseline = domain.stats();

            armed.store(true, Ordering::Release);
            thread::scope(|scope| {
                let first = scope.spawn(|| put(&domain, 1, 1));
                entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                let second = scope.spawn(move || {
                    shard.commit_prepared_group(
                        [0u8, 1]
                            .into_iter()
                            .map(|previous| {
                                PreparedTransaction::new(
                                    CommitOptions::default(),
                                    1024,
                                    move |view| {
                                        if view.get(key)?.as_deref() != Some(&[previous]) {
                                            return Err(Error::Conflict);
                                        }
                                        let mut batch = WriteBatch::new();
                                        batch.expect(key, Some(vec![previous]));
                                        batch.put(key, [previous + 1]);
                                        Ok(Some(batch))
                                    },
                                )
                            })
                            .collect(),
                    )
                });
                let deadline = Instant::now() + Duration::from_secs(3);
                while domain.stats().pending_submissions < 2 && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(1));
                }
                let blocked = domain.stats();
                assert_eq!(blocked.pending_submissions, 2);
                assert_eq!(blocked.preparing_envelopes, 0);
                assert!(blocked.envelope_prepare_ns > baseline.envelope_prepare_ns);
                assert_eq!(blocked.barriers, baseline.barriers);
                assert_eq!(shard.get(key).unwrap(), Some(vec![0]));
                resume_tx.send(()).unwrap();

                let first = first.join().unwrap();
                let second = second.join().unwrap();
                if fail_barrier {
                    assert!(first.is_err());
                    assert!(second.iter().all(|outcome| outcome.is_err()));
                    assert!(domain.stats().recovery_required);
                    assert_eq!(domain.stats().barriers, baseline.barriers);
                } else {
                    assert!(first.is_ok());
                    assert_eq!(second[0].as_ref().unwrap().unwrap().sequence, 2);
                    assert_eq!(second[1].as_ref().unwrap().unwrap().sequence, 3);
                    assert_eq!(domain.stats().barriers, baseline.barriers + 2);
                }
            });
            assert_eq!(snapshot.get(key).unwrap(), Some(vec![0]));
            assert_eq!(domain.stats().pending_submissions, 0);
            assert_eq!(domain.stats().pending_payload_bytes, 0);
            drop(snapshot);
            drop(domain);

            let reopened = SharedDomain::open(dir.path(), config, engine).unwrap();
            assert_eq!(
                reopened.shard(2).unwrap().get(key).unwrap(),
                Some(vec![if fail_barrier { 0 } else { 2 }]),
            );
        }
    }

    #[test]
    fn shared_group_delay_accepts_only_bounded_windows() {
        let root = tempfile::tempdir().unwrap();
        let mut domain = config();
        domain.group_delay = MAX_GROUP_DELAY + Duration::from_micros(1);
        assert!(matches!(
            SharedDomain::open(root.path(), domain, Config::default()),
            Err(Error::Unsupported(_))
        ));
        assert!(!root.path().join("domain.meta").exists());
        domain.group_delay = MAX_GROUP_DELAY;
        SharedDomain::open(root.path(), domain, Config::default()).unwrap();
    }

    #[test]
    fn actual_shard_frames_share_sync_and_reclaim_only_covered_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        let barrier = Barrier::new(2);
        thread::scope(|s| {
            for id in [1, 2] {
                let (d, b) = (&d, &barrier);
                s.spawn(move || {
                    for i in 0..12 {
                        b.wait();
                        put(d, id, i).unwrap();
                    }
                });
            }
        });
        let stats = d.stats();
        assert_eq!(stats.shard_submissions, 24);
        assert_eq!(stats.logical_transactions, 24);
        assert_eq!(stats.append_calls, stats.barriers);
        assert_eq!(stats.shards_per_barrier.iter().sum::<u64>(), stats.barriers);
        assert_eq!(
            stats.commit_sync_histogram.iter().sum::<u64>(),
            stats.barriers
        );
        assert_eq!(
            stats
                .shards_per_barrier
                .iter()
                .enumerate()
                .map(|(i, n)| (i as u64 + 1) * n)
                .sum::<u64>(),
            stats.shard_submissions,
        );
        assert_eq!(stats.envelope_overhead_bytes, 24 * HEADER);
        assert_eq!(stats.pending_payload_bytes, 0);
        assert!(stats.barriers < 24);
        let positions = d.positions();
        assert_eq!(positions[&1].shard_frame, 12);
        assert_ne!(
            (positions[&1].segment, positions[&1].offset),
            (positions[&2].segment, positions[&2].offset)
        );
        d.shard(1).unwrap().checkpoint().unwrap();
        assert_eq!(d.checkpoint_frontiers()[&2], 0);
        assert!(d.stats().retained_bytes >= 12 * 4096);
        d.shard(2).unwrap().checkpoint().unwrap();
        assert!(d.stats().reclaimed_segments > 0);
        drop(d);
        let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        for id in [1, 2] {
            for i in 0..12 {
                assert_eq!(value(&d, id, i), Some(vec![id as u8]));
            }
        }
    }

    #[test]
    fn automatic_checkpoint_reclaims_with_the_next_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let config = DomainConfig {
            shards: 1,
            ..config()
        };
        let engine = Config {
            checkpoint_bytes: 1,
            checkpoint_schedule: crate::CheckpointSchedule::foreground_aware(0),
            ..Config::default()
        };
        let d = SharedDomain::open(dir.path(), config, engine.clone()).unwrap();
        let manifests_before = d.stats().manifest_file_syncs;

        put(&d, 1, 0).unwrap();
        // Let the automatic checkpoint cover the first write before the
        // foreground queue becomes eligible to defer maintenance.
        let until = Instant::now() + Duration::from_secs(5);
        while d.checkpoint_frontiers()[&1] < 1 {
            assert!(
                Instant::now() < until,
                "automatic checkpoint did not complete"
            );
            thread::sleep(Duration::from_millis(1));
        }
        put(&d, 1, 1).unwrap();
        let stats = d.stats();
        // The first durable checkpoint notice preceded the next append from
        // this shard. One manifest advanced both ends of the live inventory.
        assert!(d.checkpoint_frontiers()[&1] >= 1);
        assert_eq!(stats.segment_rotations, 1);
        assert_eq!(stats.reclaimed_segments, 1);
        assert_eq!(stats.manifest_file_syncs - manifests_before, 1);
        drop(d);

        let d = SharedDomain::open(dir.path(), config, engine).unwrap();
        assert_eq!(value(&d, 1, 0), Some(vec![1]));
        assert_eq!(value(&d, 1, 1), Some(vec![1]));
    }

    fn partial_checkpoint_config() -> (DomainConfig, Config) {
        let mut schedule = crate::CheckpointSchedule::foreground_aware(0);
        schedule.background_sync = true;
        schedule.shard_seed = None;
        (
            DomainConfig {
                shards: 1,
                ..config()
            },
            Config {
                checkpoint_bytes: u64::MAX,
                checkpoint_transactions: 2,
                dirty_cache_pages: 32,
                checkpoint_schedule: schedule,
                ..Config::default()
            },
        )
    }

    #[cfg(unix)]
    #[test]
    fn integrated_automatic_checkpoint_defers_physical_reclamation() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("wal");
        let data = [dir.path().join("shard")];
        let (config, mut engine) = partial_checkpoint_config();
        engine.checkpoint_schedule = crate::CheckpointSchedule::foreground_aware(0);
        let d = SharedDomain::open_with_paths(&root, config, engine.clone(), &data).unwrap();
        put(&d, 1, 0).unwrap();
        put(&d, 1, 1).unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while d.checkpoint_frontiers()[&1] < 2
            || d.shard(1).unwrap().checkpoint_stats().completed == 0
        {
            assert!(Instant::now() < until, "checkpoint did not complete");
            thread::yield_now();
        }
        let stats = d.stats();
        assert_eq!(stats.segment_rotations, 1);
        assert_eq!(stats.reclaimed_segments, 0);
        let covered_path = segment(&root, 0);
        let covered = fs::read(&covered_path).unwrap();
        let directory_syncs_before = stats.directory_syncs;
        put(&d, 1, 2).unwrap();
        let stats = d.stats();
        assert_eq!(stats.segment_rotations, 2);
        assert_eq!(stats.reclaimed_segments, 2);
        assert_eq!(stats.directory_syncs - directory_syncs_before, 2);
        assert!(!covered_path.exists());
        drop(d);

        // Model a crash that preserves the manifest but loses a subsequent unlink.
        fs::write(&covered_path, covered).unwrap();
        let d = SharedDomain::open_with_paths(&root, config, engine, &data).unwrap();
        assert!(!covered_path.exists());
        for i in 0..3 {
            assert_eq!(value(&d, 1, i), Some(vec![1]));
        }
    }

    #[test]
    fn background_checkpoint_covers_exact_prefix_while_new_commits_finish() {
        check_background_checkpoint_prefix("checkpoint-data-file-sync");
    }

    #[test]
    fn background_checkpoint_dirty_page_write_allows_later_commit_and_replay() {
        check_background_checkpoint_prefix("checkpoint-dirty-page-write");
    }

    #[test]
    fn background_checkpoint_writeback_serializes_shards_without_blocking_wal() {
        let dir = tempfile::tempdir().unwrap();
        let (config, engine) = partial_checkpoint_config();
        let config = DomainConfig {
            shards: 2,
            ..config
        };
        let first_write = AtomicBool::new(true);
        let (entered, observed) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let resume = Mutex::new(resume);
        let hook: Hook = Arc::new(move |point| {
            if point == "checkpoint-dirty-page-write" {
                entered.send(()).map_err(fail)?;
                if first_write.swap(false, Ordering::AcqRel) {
                    resume
                        .lock()
                        .expect("checkpoint test")
                        .recv_timeout(Duration::from_secs(10))
                        .map_err(fail)?;
                }
            }
            Ok(())
        });
        let d = SharedDomain::open_inner(dir.path(), config, engine.clone(), hook).unwrap();
        let release_first = release;
        put(&d, 1, 0).unwrap();
        put(&d, 1, 1).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();

        put(&d, 2, 0).unwrap();
        put(&d, 2, 1).unwrap();
        let shard = d.shard(2).unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while shard.checkpoint_writeback_waiters() == 0 {
            assert!(Instant::now() < until, "second checkpoint did not queue");
            thread::yield_now();
        }
        put(&d, 2, 2).unwrap();
        assert_eq!(value(&d, 2, 2), Some(vec![2]));
        assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(d.checkpoint_frontiers(), BTreeMap::from([(1, 0), (2, 0)]));
        release_first.send(()).unwrap();

        let until = Instant::now() + Duration::from_secs(5);
        let expected_frontiers = BTreeMap::from([(1, 2), (2, 2)]);
        while d.checkpoint_frontiers() != expected_frontiers {
            assert!(Instant::now() < until, "checkpoints did not complete");
            thread::yield_now();
        }
        assert_eq!(d.positions()[&2].shard_frame, 3);
        drop(d);

        let d = SharedDomain::open(dir.path(), config, engine).unwrap();
        for (shard, records) in [(1, 2), (2, 3)] {
            assert_eq!(d.shard(shard).unwrap().stats().sequence, records);
            for i in 0..records {
                assert_eq!(value(&d, shard, i), Some(vec![shard as u8]));
            }
        }
    }

    fn check_background_checkpoint_prefix(pause_point: &'static str) {
        let dir = tempfile::tempdir().unwrap();
        let (config, engine) = partial_checkpoint_config();
        let paused = Arc::new(AtomicBool::new(false));
        let armed = paused.clone();
        let (enter_tx, enter_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let resume = Mutex::new(resume_rx);
        let hook: Hook = Arc::new(move |point| {
            if point == pause_point && armed.swap(false, Ordering::AcqRel) {
                enter_tx.send(()).map_err(fail)?;
                resume
                    .lock()
                    .expect("checkpoint test")
                    .recv_timeout(Duration::from_secs(10))
                    .map_err(fail)?;
            }
            Ok(())
        });
        let d = SharedDomain::open_inner(dir.path(), config, engine.clone(), hook).unwrap();
        put(&d, 1, 0).unwrap();
        paused.store(true, Ordering::Release);
        put(&d, 1, 1).unwrap();
        enter_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let shard = d.shard(1).unwrap();
        let captured = shard.snapshot();
        let mut later = WriteBatch::new();
        later.put(0_u64.to_be_bytes(), [3]);
        later.put(2_u64.to_be_bytes(), [3]);
        shard.commit(later, CommitOptions::default()).unwrap();
        assert_eq!(value(&d, 1, 0), Some(vec![3]));
        assert_eq!(value(&d, 1, 2), Some(vec![3]));
        assert_eq!(captured.get(&0_u64.to_be_bytes()).unwrap(), Some(vec![1]));
        assert_eq!(captured.get(&2_u64.to_be_bytes()).unwrap(), None);
        assert_eq!(d.checkpoint_frontiers()[&1], 0);
        assert_eq!(shard.checkpoint_stats().completed, 0);
        resume_tx.send(()).unwrap();

        let until = Instant::now() + Duration::from_secs(5);
        while d.checkpoint_frontiers()[&1] == 0 {
            assert!(Instant::now() < until, "checkpoint did not complete");
            thread::yield_now();
        }
        assert_eq!(d.checkpoint_frontiers()[&1], 2);
        assert_eq!(d.positions()[&1].shard_frame, 3);
        let next = shard.working_set();
        assert_eq!(next.checkpoint_frontier, 2);
        assert_eq!(next.published_sequence, 3);
        assert!(next.local_wal_bytes != 0);
        assert_eq!(value(&d, 1, 0), Some(vec![3]));
        assert_eq!(captured.get(&0_u64.to_be_bytes()).unwrap(), Some(vec![1]));
        drop(captured);
        drop(d);

        let d = SharedDomain::open(dir.path(), config, engine).unwrap();
        assert_eq!(d.shard(1).unwrap().stats().sequence, 3);
        assert_eq!(value(&d, 1, 0), Some(vec![3]));
        assert_eq!(value(&d, 1, 1), Some(vec![1]));
        assert_eq!(value(&d, 1, 2), Some(vec![3]));
    }

    #[test]
    fn process_exit_at_each_background_barrier_replays_later_acknowledgments() {
        const ENV: &str = "RELAY_NATIVE_BACKGROUND_CHECKPOINT_CRASH";
        let (config, engine) = partial_checkpoint_config();
        if let Some(path) = std::env::var_os(ENV) {
            let step = Path::new(&path)
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let remaining = Arc::new(AtomicU64::new(0));
            let armed = remaining.clone();
            let (enter_tx, enter_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel::<()>();
            let resume = Mutex::new(resume_rx);
            let hook: Hook = Arc::new(move |point| {
                let count_down = |n: u64| n.checked_sub(1);
                if point == "checkpoint-data-file-sync"
                    && matches!(
                        armed.fetch_update(Ordering::AcqRel, Ordering::Acquire, count_down),
                        Ok(1)
                    )
                {
                    enter_tx.send(()).map_err(fail)?;
                    resume
                        .lock()
                        .expect("checkpoint test")
                        .recv_timeout(Duration::from_secs(10))
                        .map_err(fail)?;
                }
                Ok(())
            });
            let d = SharedDomain::open_inner(Path::new(&path), config, engine, hook).unwrap();
            put(&d, 1, 0).unwrap();
            remaining.store(step, Ordering::Release);
            put(&d, 1, 1).unwrap();
            enter_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            put(&d, 1, 2).unwrap();
            assert_eq!(d.positions()[&1].shard_frame, 3);
            assert_eq!(d.checkpoint_frontiers()[&1], 0);
            let _hold_until_exit = resume_tx;
            std::process::exit(73);
        }
        let dir = tempfile::tempdir().unwrap();
        const TEST: &str = "shared_wal::domain::tests::process_exit_at_each_background_barrier_replays_later_acknowledgments";
        for step in [1, 2] {
            let path = dir.path().join(step.to_string());
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST])
                .env(ENV, &path)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(73));
            let d = SharedDomain::open(&path, config, engine.clone()).unwrap();
            assert_eq!(d.shard(1).unwrap().stats().sequence, 3);
            for i in 0..3 {
                assert_eq!(value(&d, 1, i), Some(vec![1]));
            }
        }
    }

    #[test]
    fn failure_boundaries_poison_and_reopen_preserves_acked_commits() {
        for point in [
            "append",
            "append-prefix",
            "sync",
            "publication",
            "checkpoint",
            "metadata",
            "manifest-renamed",
            "rotated-segment",
            "reclaim",
            "recover",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let enabled = Arc::new(AtomicBool::new(false));
            let inject = enabled.clone();
            let hook: Hook = Arc::new(move |stage| {
                if stage == point && inject.swap(false, Ordering::SeqCst) {
                    return Err(io::Error::other("deterministic injected failure"));
                }
                Ok(())
            });
            let d = SharedDomain::open_inner(dir.path(), config(), Config::default(), hook.clone())
                .unwrap();
            put(&d, 1, 0).unwrap();
            put(&d, 2, 0).unwrap();
            enabled.store(true, Ordering::SeqCst);
            match point {
                "checkpoint" => assert!(d.shard(1).unwrap().checkpoint().is_err()),
                "reclaim" => {
                    d.shard(1).unwrap().checkpoint().unwrap_err();
                }
                "recover" => {
                    drop(d);
                    assert!(
                        SharedDomain::open_inner(dir.path(), config(), Config::default(), hook)
                            .is_err()
                    );
                    let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
                    assert_eq!(value(&d, 1, 0), Some(vec![1]));
                    continue;
                }
                _ => assert!(put(&d, 1, 1).is_err(), "{point}"),
            }
            assert!(d.stats().recovery_required, "{point}");
            assert!(d.shard(2).is_err());
            drop(d);
            let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
            assert_eq!(value(&d, 1, 0), Some(vec![1]), "{point}");
            assert_eq!(value(&d, 2, 0), Some(vec![2]), "{point}");
            if point == "publication" {
                assert_eq!(value(&d, 1, 1), Some(vec![1]));
            }
        }
    }

    #[test]
    fn compact_prepared_transaction_process_exit_replays_only_atomic_states() {
        const ROOT: &str = "RELAY_NATIVE_COMPACT_PREPARED_CRASH_ROOT";
        const CUT: &str = "RELAY_NATIVE_COMPACT_PREPARED_CRASH_CUT";
        const TEST: &str = "shared_wal::domain::tests::compact_prepared_transaction_process_exit_replays_only_atomic_states";
        let config = DomainConfig {
            compact_wal: true,
            ..config()
        };
        if let Some(root) = std::env::var_os(ROOT) {
            let cut = std::env::var(CUT).unwrap();
            let armed = Arc::new(AtomicBool::new(false));
            let crash = Arc::clone(&armed);
            let hook_cut = cut.clone();
            let hook: Hook = Arc::new(move |stage| {
                if stage == hook_cut && crash.load(Ordering::Acquire) {
                    std::process::exit(73);
                }
                Ok(())
            });
            let domain =
                SharedDomain::open_inner(Path::new(&root), config, Config::default(), hook)
                    .unwrap();
            put(&domain, 1, 0).unwrap();
            armed.store(true, Ordering::Release);
            let outcomes =
                domain
                    .shard(1)
                    .unwrap()
                    .commit_prepared_group(vec![PreparedTransaction::new(
                        CommitOptions::default(),
                        4096,
                        move |view| {
                            assert_eq!(view.get(&0_u64.to_be_bytes())?, Some(vec![1]));
                            if cut == "prepare" {
                                std::process::exit(73);
                            }
                            let mut batch = WriteBatch::new();
                            batch.put(1_u64.to_be_bytes(), vec![1; 512]);
                            batch.put(2_u64.to_be_bytes(), vec![2; 512]);
                            Ok(Some(batch))
                        },
                    )]);
            assert!(matches!(&outcomes[..], [Ok(Some(_))]));
            assert_eq!(value(&domain, 1, 2), Some(vec![2; 512]));
            assert_eq!(std::env::var(CUT).as_deref(), Ok("acknowledgement"));
            std::process::exit(73);
        }
        let directory = tempfile::tempdir().unwrap();
        for cut in [
            "prepare",
            "append",
            "sync",
            "publication",
            "acknowledgement",
        ] {
            let root = directory.path().join(cut);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST])
                .env(ROOT, &root)
                .env(CUT, cut)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(73), "{cut}");
            let domain = SharedDomain::open(&root, config, Config::default()).unwrap();
            assert_eq!(value(&domain, 1, 0), Some(vec![1]), "{cut}");
            let pair = (value(&domain, 1, 1), value(&domain, 1, 2));
            let old = (None, None);
            let applied = (Some(vec![1; 512]), Some(vec![2; 512]));
            match cut {
                "prepare" | "append" => assert_eq!(pair, old),
                "sync" => assert!(pair == old || pair == applied),
                _ => assert_eq!(pair, applied),
            }
        }
    }

    #[test]
    fn crash_after_ack_recovers_shared_wal_without_projection_files() {
        const ENV: &str = "RELAY_NATIVE_DOMAIN_CRASH_TEST";
        if let Some(path) = std::env::var_os(ENV) {
            let d = SharedDomain::open(Path::new(&path), config(), Config::default()).unwrap();
            put(&d, 1, 111).unwrap();
            put(&d, 2, 222).unwrap();
            d.shard(1).unwrap().checkpoint().unwrap();
            std::process::exit(73);
        }
        let dir = tempfile::tempdir().unwrap();
        const TEST: &str = "shared_wal::domain::tests::crash_after_ack_recovers_shared_wal_without_projection_files";
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST])
            .env(ENV, dir.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        for id in [1, 2] {
            fs::remove_file(dir.path().join(format!("shard-{id}.projection"))).unwrap();
        }
        let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        assert_eq!(value(&d, 1, 111), Some(vec![1]));
        assert_eq!(value(&d, 2, 222), Some(vec![2]));
    }

    #[cfg(unix)]
    fn successor_fixture() -> (DomainConfig, Config) {
        (
            DomainConfig {
                shards: 1,
                segment_bytes: MIN_PREPARED_ROTATION_BYTES,
                retained_bytes: 2 * MIN_PREPARED_ROTATION_BYTES,
                group_delay: Duration::from_millis(1),
                ..DomainConfig::default()
            },
            Config {
                checkpoint_bytes: u64::MAX,
                checkpoint_transactions: u64::MAX,
                ..Config::default()
            },
        )
    }

    #[cfg(unix)]
    fn write_fixture_pages(d: &SharedDomain, marker: u8) {
        let mut batch = WriteBatch::new();
        for key in 0..12u8 {
            batch.put([key], vec![marker; crate::MAX_VALUE_BYTES]);
        }
        d.shard(1)
            .unwrap()
            .commit(batch, CommitOptions::default())
            .unwrap();
    }

    #[cfg(unix)]
    fn reach_header_preparation(d: &SharedDomain, root: &Path, config: DomainConfig) -> u8 {
        for marker in 1..32 {
            write_fixture_pages(d, marker);
            let current = segment(root, 0).metadata().unwrap().len();
            if current >= config.segment_bytes - config.segment_bytes / 4 {
                return marker;
            }
        }
        panic!("fixture did not reach header preparation");
    }

    #[cfg(unix)]
    #[test]
    fn prepared_header_is_accounted_and_current_segment_keeps_accepting_writes() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("wal");
        let paths = [directory.path().join("shard")];
        let (config, engine) = successor_fixture();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let resume = Mutex::new(resume_rx);
        let hook: Hook = Arc::new(move |point| {
            if point == "successor-ready" {
                ready_tx.send(()).map_err(fail)?;
                resume
                    .lock()
                    .expect("successor test")
                    .recv_timeout(Duration::from_secs(10))
                    .map_err(fail)?;
            }
            Ok(())
        });
        let d = SharedDomain::open_domain(&root, config, engine, Some(&paths), hook).unwrap();
        let before = reach_header_preparation(&d, &root, config);
        ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(Metadata::load(&root, 1, true).unwrap().active, 0);
        assert_eq!(segment(&root, 1).metadata().unwrap().len(), SEGMENT_HEADER);
        assert_eq!(
            d.stats().retained_bytes,
            segment(&root, 0).metadata().unwrap().len() + SEGMENT_HEADER
        );

        put(&d, 1, 777).unwrap();
        assert_eq!(value(&d, 1, 777), Some(vec![1]));
        assert_eq!(Metadata::load(&root, 1, true).unwrap().active, 0);
        resume_tx.send(()).unwrap();

        for marker in before + 1..32 {
            write_fixture_pages(&d, marker);
            if d.stats().segment_rotations != 0 {
                break;
            }
        }
        let stats = d.stats();
        assert_eq!(stats.segment_rotations, 1);
        assert_eq!(Metadata::load(&root, 1, true).unwrap().active, 1);
        assert_eq!(
            stats.retained_bytes,
            segment(&root, 0).metadata().unwrap().len()
                + segment(&root, 1).metadata().unwrap().len()
        );
        assert!(stats.peak_retained_bytes <= config.retained_bytes);
    }

    #[cfg(unix)]
    #[test]
    fn crash_with_prepared_successor_recovers_acknowledged_current_segment() {
        const CHILD_ROOT: &str = "RELAY_NATIVE_PREPARED_SUCCESSOR_CRASH_ROOT";
        let (config, engine) = successor_fixture();
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let directory = PathBuf::from(root);
            let root = directory.join("wal");
            let paths = [directory.join("shard")];
            let (ready_tx, ready_rx) = mpsc::channel();
            let hook: Hook = Arc::new(move |point| {
                if point == "successor-ready" {
                    ready_tx.send(()).map_err(fail)?;
                }
                Ok(())
            });
            let d = SharedDomain::open_domain(&root, config, engine, Some(&paths), hook).unwrap();
            let latest = reach_header_preparation(&d, &root, config);
            ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            fs::write(directory.join("acknowledged"), [latest]).unwrap();
            std::process::exit(73);
        }

        let directory = tempfile::tempdir().unwrap();
        const TEST: &str = "shared_wal::domain::tests::crash_with_prepared_successor_recovers_acknowledged_current_segment";
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST])
            .env(CHILD_ROOT, directory.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let root = directory.path().join("wal");
        let file = segment(&root, 1);
        assert_eq!(file.metadata().unwrap().len(), SEGMENT_HEADER);
        assert_eq!(Metadata::load(&root, 1, true).unwrap().active, 0);
        let marker = fs::read(directory.path().join("acknowledged")).unwrap()[0];
        let paths = [directory.path().join("shard")];
        let d = SharedDomain::open_with_paths(&root, config, engine, &paths).unwrap();
        assert!(!file.exists());
        let shard = d.shard(1).unwrap();
        assert_eq!(shard.stats().sequence, u64::from(marker));
        assert_eq!(
            shard.get(&[0]).unwrap().unwrap(),
            vec![marker; crate::MAX_VALUE_BYTES]
        );
    }

    #[test]
    fn retention_pages_identify_the_cold_member_before_durable_prefix_reclamation() {
        let dir = tempfile::tempdir().unwrap();
        let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        put(&d, 2, 0).unwrap();
        for id in 1..7 {
            put(&d, 1, id).unwrap();
        }
        d.shard(1).unwrap().checkpoint().unwrap();
        let page = d.retention(None, 1).unwrap();
        assert!(page.has_more);
        assert_eq!(page.segments.len(), 1);
        let first = &page.segments[0];
        assert_eq!(first.segment, page.first);
        assert_eq!(first.reason, RetentionReason::AwaitingMemberCheckpoint);
        assert_eq!(first.required[&2], 1);
        assert_eq!(page.checkpoint_frontiers[&2], 0);
        assert!(page.checkpoint_frontiers[&1] >= first.required[&1]);
        assert_eq!(
            d.retention(Some(first.segment), 1).unwrap().segments[0].segment,
            first.segment + 1
        );
        assert!(d.retention(None, 17).is_err());
        d.shard(2).unwrap().checkpoint().unwrap();
        let reclaimed = d.retention(None, 16).unwrap();
        assert!(reclaimed.first > first.segment);
        assert_eq!(
            reclaimed.segments.last().unwrap().reason,
            RetentionReason::Active
        );
        drop(d);
        let reopened = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        assert_eq!(value(&reopened, 2, 0), Some(vec![2]));
        for id in 1..7 {
            assert_eq!(value(&reopened, 1, id), Some(vec![1]));
        }
    }

    #[test]
    fn lagging_shard_cannot_exceed_retained_log_budget() {
        let dir = tempfile::tempdir().unwrap();
        let config = DomainConfig {
            retained_bytes: 24 * 1024,
            ..config()
        };
        let d = SharedDomain::open(dir.path(), config, Config::default()).unwrap();
        put(&d, 2, 0).unwrap();
        let mut blocked = None;
        for i in 1..20 {
            match put(&d, 1, i) {
                Ok(()) => {}
                Err(Error::Overloaded) => {
                    blocked = Some(i);
                    break;
                }
                Err(error) => panic!("expected typed retention refusal: {error}"),
            }
        }
        let index = blocked.expect("retention limit was exercised");
        assert!(!d.stats().recovery_required);
        assert!(d.stats().retained_bytes <= config.retained_bytes);
        assert!(value(&d, 1, index).is_none());
        let retry_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match put(&d, 1, index) {
                Ok(()) => break,
                Err(Error::Overloaded) if Instant::now() < retry_deadline => {
                    thread::sleep(Duration::from_millis(5));
                }
                error => panic!("checkpoint failed to unblock retry: {error:?}"),
            }
        }
        assert!(d.checkpoint_frontiers()[&2] >= 1);
        assert!(d.stats().peak_retained_bytes <= config.retained_bytes);
        drop(d);
        let d = SharedDomain::open(dir.path(), config, Config::default()).unwrap();
        assert_eq!(value(&d, 2, 0), Some(vec![2]));
        assert_eq!(value(&d, 1, index), Some(vec![1]));
    }

    #[cfg(unix)]
    #[test]
    fn retention_headroom_can_rotate_a_checkpointed_active_segment() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("domain");
        let paths = [dir.path().join("first"), dir.path().join("second")];
        let config = DomainConfig {
            segment_bytes: 8470,
            retained_bytes: 8470,
            ..config()
        };
        let d = SharedDomain::open_with_paths(&root, config, Config::default(), &paths).unwrap();
        put(&d, 1, 0).unwrap();
        assert!(matches!(put(&d, 1, 1), Err(Error::Overloaded)));
        assert!(value(&d, 1, 1).is_none());
        d.shard(1).unwrap().checkpoint().unwrap();
        put(&d, 1, 1).unwrap();
        assert_eq!(d.stats().segment_rotations, 1);
        assert!(d.stats().peak_retained_bytes <= config.retained_bytes);
        assert!(!d.stats().recovery_required);
    }

    #[cfg(unix)]
    #[test]
    fn external_data_files_cannot_be_swapped_or_reopened_as_independent() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("domain");
        let paths = [dir.path().join("first"), dir.path().join("second")];
        let d = SharedDomain::open_with_paths(&root, config(), Config::default(), &paths).unwrap();
        put(&d, 1, 7).unwrap();
        put(&d, 2, 7).unwrap();
        drop(d);

        assert!(matches!(Engine::open(&paths[0]), Err(Error::Corrupt(_))));
        assert!(!dir.path().join("first-wal").exists());
        assert!(matches!(
            SharedDomain::open_with_paths(
                &root,
                config(),
                Config::default(),
                &[paths[1].clone(), paths[0].clone()]
            ),
            Err(Error::Corrupt(
                "database belongs to a different WAL layout or shard"
            ))
        ));
        assert!(SharedDomain::open(&root, config(), Config::default()).is_err());

        let copied = tempfile::tempdir().unwrap();
        let copied_root = copied.path().join("domain");
        fs::create_dir(&copied_root).unwrap();
        for item in fs::read_dir(&root).unwrap() {
            let item = item.unwrap();
            fs::copy(item.path(), copied_root.join(item.file_name())).unwrap();
        }
        let copied_paths = [copied.path().join("first"), copied.path().join("second")];
        for (from, to) in paths.iter().zip(&copied_paths) {
            fs::copy(from, to).unwrap();
        }
        let d =
            SharedDomain::open_with_paths(&copied_root, config(), Config::default(), &copied_paths)
                .unwrap();
        assert_eq!(value(&d, 1, 7), Some(vec![1]));
        assert_eq!(value(&d, 2, 7), Some(vec![2]));
        assert!(d.positions()[&2].offset >= SEGMENT_HEADER);
    }

    #[cfg(unix)]
    #[test]
    fn integrated_segments_recover_an_empty_successor_but_reject_its_wrong_binding() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("domain");
        let paths = [dir.path().join("first"), dir.path().join("second")];
        let enabled = Arc::new(AtomicBool::new(false));
        let inject = enabled.clone();
        let hook: Hook = Arc::new(move |event| {
            if event == "rotated-segment" && inject.swap(false, Ordering::SeqCst) {
                Err(io::Error::other("rotation interrupted before manifest"))
            } else {
                Ok(())
            }
        });
        let d = SharedDomain::open_domain(&root, config(), Config::default(), Some(&paths), hook)
            .unwrap();
        put(&d, 1, 0).unwrap();
        enabled.store(true, Ordering::SeqCst);
        assert!(put(&d, 1, 1).is_err());
        drop(d);
        let successor = segment(&root, 1);
        let valid = fs::read(&successor).unwrap();
        assert_eq!(valid.len(), SEGMENT_HEADER as usize);
        let mut wrong = valid.clone();
        wrong[8] ^= 1;
        let checksum = CRC32C.checksum(&wrong[..36]);
        wrong[36..].copy_from_slice(&checksum.to_le_bytes());
        fs::write(&successor, &wrong).unwrap();
        assert!(matches!(
            SharedDomain::open_with_paths(&root, config(), Config::default(), &paths),
            Err(Error::Corrupt(
                "shared WAL segment identity or header checksum mismatch"
            ))
        ));
        assert_eq!(fs::read(&successor).unwrap(), wrong);
        fs::write(&successor, valid).unwrap();
        let d = SharedDomain::open_with_paths(&root, config(), Config::default(), &paths).unwrap();
        assert!(!successor.exists());
        assert_eq!(value(&d, 1, 0), Some(vec![1]));
        assert!(value(&d, 1, 1).is_none());
    }

    #[test]
    fn independent_group_outcomes_survive_interrupted_second_publication() {
        let dir = tempfile::tempdir().unwrap();
        let count = AtomicU64::new(0);
        let hook: Hook = Arc::new(move |stage| {
            if stage == "publication" && count.fetch_add(1, Ordering::Relaxed) == 1 {
                Err(io::Error::other("second publish interrupted"))
            } else {
                Ok(())
            }
        });
        let d = SharedDomain::open_inner(dir.path(), config(), Config::default(), hook).unwrap();
        let go = Barrier::new(2);
        let outcomes = thread::scope(|s| {
            let t = s.spawn(|| {
                go.wait();
                put(&d, 2, 0)
            });
            go.wait();
            [put(&d, 1, 0), t.join().unwrap()]
        });
        assert_eq!(outcomes.iter().filter(|v| v.is_ok()).count(), 1);
        assert!(d.stats().recovery_required);
        drop(d);
        let d = SharedDomain::open(dir.path(), config(), Config::default()).unwrap();
        for id in [1, 2] {
            assert_eq!(value(&d, id, 0), Some(vec![id as u8]));
        }
    }

    #[test]
    fn repeated_abrupt_shutdowns_match_shard_local_reference_model() {
        const ROOT: &str = "RELAY_DOMAIN_REFERENCE_ROOT";
        const ROUND: &str = "RELAY_DOMAIN_REFERENCE_ROUND";
        const ROUNDS: u64 = 8;
        const WRITES: u64 = 24;
        let write_back = || Config {
            dirty_cache_pages: 64,
            ..Default::default()
        };
        let operations = |round: u64| {
            let mut state = 82 + round;
            (0..WRITES).map(move |op| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let shard = 1 + ((state >> 48) % 2) as u32;
                let key = (state >> 26) % 12;
                let v = if state.is_multiple_of(5) {
                    None
                } else {
                    Some(round * WRITES + op)
                };
                (shard, key, v)
            })
        };
        if let Some(path) = std::env::var_os(ROOT) {
            let round = std::env::var(ROUND).unwrap().parse::<u64>().unwrap();
            let d = SharedDomain::open(Path::new(&path), config(), write_back()).unwrap();
            for (i, (id, key, value)) in operations(round).enumerate() {
                let sh = d.shard(id).unwrap();
                let mut b = WriteBatch::new();
                if let Some(value) = value {
                    b.put(key.to_be_bytes(), value.to_be_bytes());
                } else {
                    b.delete(key.to_be_bytes());
                }
                sh.commit(b, CommitOptions::default()).unwrap();
                if i % 7 == 3 {
                    sh.checkpoint().unwrap();
                }
            }
            std::process::exit(73);
        }
        let dir = tempfile::tempdir().unwrap();
        let mut model = BTreeMap::new();
        for round in 0..ROUNDS {
            let child=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","shared_wal::domain::tests::repeated_abrupt_shutdowns_match_shard_local_reference_model"])
                .env(ROOT,dir.path()).env(ROUND,round.to_string()).output().unwrap();
            assert_eq!(
                child.status.code(),
                Some(73),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            for (id, key, value) in operations(round) {
                model.insert((id, key), value);
            }
            let d = SharedDomain::open(dir.path(), config(), write_back()).unwrap();
            for id in [1, 2] {
                for key in 0..12u64 {
                    let expected = model
                        .get(&(id, key))
                        .copied()
                        .flatten()
                        .map(|v| v.to_be_bytes().to_vec());
                    assert_eq!(
                        d.shard(id).unwrap().get(&key.to_be_bytes()).unwrap(),
                        expected,
                        "round {round} shard {id} key {key}"
                    );
                }
            }
        }
    }

    #[test]
    fn damaged_sealed_segment_is_preserved_and_missing_shard_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let fail_checkpoint = Arc::new(AtomicBool::new(false));
        let inject = fail_checkpoint.clone();
        let hook: Hook = Arc::new(move |event| {
            if event == "checkpoint" && inject.load(Ordering::Acquire) {
                Err(io::Error::other("shutdown checkpoint interrupted"))
            } else {
                Ok(())
            }
        });
        let d = SharedDomain::open_inner(dir.path(), config(), Config::default(), hook).unwrap();
        for i in 0..4 {
            put(&d, 1, i).unwrap();
        }
        fail_checkpoint.store(true, Ordering::Release);
        drop(d);
        let path = segment(dir.path(), 0);
        let original = fs::read(&path).unwrap();
        let torn = &original[..original.len() - 1];
        fs::write(&path, torn).unwrap();
        assert!(matches!(
            SharedDomain::open(dir.path(), config(), Config::default()),
            Err(Error::Corrupt("incomplete sealed shared WAL"))
        ));
        assert_eq!(fs::read(&path).unwrap(), torn);
        fs::write(&path, original).unwrap();
        let missing = dir.path().join("shard-2.data");
        fs::remove_file(&missing).unwrap();
        assert!(matches!(
            SharedDomain::open(dir.path(), config(), Config::default()),
            Err(Error::Corrupt("missing domain shard"))
        ));
        assert!(!missing.exists());
    }

    #[cfg(unix)]
    #[test]
    fn recovery_discards_only_empty_or_valid_prefixes_of_the_expected_successor() {
        let dir = tempfile::tempdir().unwrap();
        let paths = [dir.path().join("shard-1"), dir.path().join("shard-2")];
        let root = dir.path().join("domain");
        let reopen = || SharedDomain::open_with_paths(&root, config(), Config::default(), &paths);
        let d = reopen().unwrap();
        put(&d, 1, 5).unwrap();
        put(&d, 2, 7).unwrap();
        drop(d);

        let meta = Metadata::load(&root, 2, true).unwrap();
        let next = meta.active + 1;
        let orphan = segment(&root, next);
        let header = segment_header(meta.binding.unwrap(), next);
        for len in [0, 1, 24, header.len() - 1, header.len()] {
            fs::write(&orphan, &header[..len]).unwrap();
            let d = reopen().unwrap();
            assert_eq!(value(&d, 1, 5), Some(vec![1]));
            assert_eq!(value(&d, 2, 7), Some(vec![2]));
            assert!(!orphan.exists(), "successor header length {len}");
        }

        let malformed = b"wrong prefix";
        fs::write(&orphan, malformed).unwrap();
        assert!(matches!(
            reopen(),
            Err(Error::Corrupt("invalid unreferenced successor header"))
        ));
        assert_eq!(fs::read(&orphan).unwrap(), malformed.as_slice());

        let mut payload = header.to_vec();
        payload.push(1);
        fs::write(&orphan, &payload).unwrap();
        assert!(matches!(
            reopen(),
            Err(Error::Corrupt("unreferenced successor contains payload"))
        ));
        assert_eq!(fs::read(&orphan).unwrap(), payload);
        fs::remove_file(orphan).unwrap();

        let future = segment(&root, next + 1);
        let unexpected = segment_header(meta.binding.unwrap(), next + 1);
        fs::write(&future, unexpected).unwrap();
        assert!(matches!(
            reopen(),
            Err(Error::Corrupt("unexpected unreferenced successor segment"))
        ));
        assert_eq!(fs::read(future).unwrap(), unexpected);
    }
}
