use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{
    MemoryBudget, Result,
    btree::{self, Txn},
    budget::Reservation,
    error::Error,
    page::{Page, PageId},
    pager::Pager,
    vfs::{FileIoCounters, FileIoStats, MeteredVfs, Vfs, open_file, open_locked_data},
    wal::{self, Wal, WalCommitStats},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Voice,
    Realtime,
    Bulk,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub cache_pages: usize,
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
}

impl Config {
    fn validate(&self) -> Result<()> {
        if self.max_group_delay > Duration::from_millis(2) {
            return Err(Error::Unsupported("group delay exceeds two milliseconds"));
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
        self.bytes += key.len() + value.len() + 16;
        self.ops.push(Op::Put(key, value));
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) {
        let key = key.into();
        self.bytes += key.len() + 16;
        self.ops.push(Op::Delete(key));
    }

    /// Require `key` to have exactly `expected` at the start of the
    /// transaction. Conditions are evaluated before any of the batch's writes.
    pub fn expect(&mut self, key: impl Into<Vec<u8>>, expected: Option<Vec<u8>>) {
        let key = key.into();
        self.bytes += key.len() + expected.as_ref().map_or(0, Vec::len) + 16;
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

struct Pending {
    batch: WriteBatch,
    prepare: Option<Prepare>,
    bytes: usize,
    options: CommitOptions,
    reply: mpsc::Sender<Result<Option<CommitOutcome>>>,
    reservation: Option<Reservation>,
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
        self.lane(pending.options.priority).push_back(pending);
        Ok(())
    }

    fn take_group(&mut self, config: &Config) -> Vec<Pending> {
        let mut selected = Vec::new();
        let mut bytes = 0usize;
        let mut counts: HashMap<String, usize> = HashMap::new();
        for priority in [Priority::Voice, Priority::Realtime, Priority::Bulk] {
            while selected.len() < config.max_group_entries {
                let index = {
                    let lane = self.lane(priority);
                    lane.iter().position(|pending| {
                        counts.get(&pending.options.tenant).copied().unwrap_or(0)
                            < config.per_tenant_group
                    })
                };
                let Some(index) = index else {
                    break;
                };
                let pending = {
                    let lane = self.lane(priority);
                    lane.remove(index).expect("selected entry exists")
                };
                if !selected.is_empty() && bytes + pending.bytes > config.max_group_bytes {
                    // Put the entry back at the front; it will lead the next group.
                    self.lane(priority).push_front(pending);
                    break;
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
        }
        selected
    }
}

struct State {
    root: Option<PageId>,
    sequence: u64,
    active: BTreeMap<u64, usize>,
}

struct Staged {
    pending: Pending,
    sequence: u64,
    root: Option<PageId>,
    pages: Vec<(PageId, Arc<Page>)>,
    freed: Vec<PageId>,
}

/// Cumulative time spent in native preparation and root publication.
#[derive(Clone, Copy, Debug, Default)]
pub struct GroupExecutionStats {
    pub prepare_ns: u64,
    pub publish_ns: u64,
    pub ambiguous_groups: u64,
}

struct Inner {
    pager: Arc<Pager>,
    config: Config,
    state: Mutex<State>,
    queue: Mutex<Queue>,
    wake: Condvar,
    wal: Mutex<Wal>,
    poisoned: AtomicBool,
    prepare_ns: AtomicU64,
    publish_ns: AtomicU64,
    ambiguous_groups: AtomicU64,
    next_txn: AtomicU64,
    wal_bytes: AtomicU64,
    commits_since_checkpoint: AtomicU64,
    checkpoint_requested: AtomicBool,
    checkpoint_waiters: Mutex<Vec<mpsc::Sender<Result<()>>>>,
    _cache_reservation: Option<Reservation>,
    data_io: Arc<FileIoCounters>,
    wal_io: Arc<FileIoCounters>,
}

impl Inner {
    fn publish(&self, staged: &[Staged]) {
        let mut state = self.state.lock().expect("state mutex poisoned");
        for entry in staged {
            state.root = entry.root;
            state.sequence = entry.sequence;
        }
        let minimum_active = state.active.keys().next().copied().unwrap_or(u64::MAX);
        for entry in staged {
            self.pager.free_after(entry.sequence, entry.freed.clone());
        }
        self.pager.release(minimum_active);
    }

    fn poison(&self) {
        self.poisoned.store(true, Ordering::SeqCst);
    }

    fn checkpoint(&self) -> Result<()> {
        let (root, sequence, minimum_active) = {
            let state = self.state.lock().expect("state mutex poisoned");
            (
                state.root.unwrap_or(0),
                state.sequence,
                state.active.keys().next().copied().unwrap_or(u64::MAX),
            )
        };
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Poisoned);
        }
        let result = (|| {
            self.pager.sync()?;
            self.pager.checkpoint(root, sequence, minimum_active)?;
            self.wal.lock().expect("WAL mutex poisoned").reset()?;
            self.wal_bytes.store(0, Ordering::SeqCst);
            self.commits_since_checkpoint.store(0, Ordering::SeqCst);
            Ok(())
        })();
        if result.is_err() {
            self.poison();
        }
        result
    }

    fn serve_checkpoints(&self) -> Result<()> {
        if !self.checkpoint_requested.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        let result = self.checkpoint();
        let waiters = std::mem::take(
            &mut *self
                .checkpoint_waiters
                .lock()
                .expect("checkpoint waiter mutex poisoned"),
        );
        for waiter in waiters {
            let _ = waiter.send(match &result {
                Ok(()) => Ok(()),
                Err(error) => Err(clone_error(error)),
            });
        }
        result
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
        let data = open_locked_data(path)?;
        let wal = open_file(&wal_path)?;
        Self::open_with_vfs(data, wal, config)
    }

    pub fn open_with_vfs(
        data: Arc<dyn Vfs>,
        wal_vfs: Arc<dyn Vfs>,
        config: Config,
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
            .checked_mul(crate::PAGE_SIZE)
            .ok_or(Error::Unsupported("page-cache capacity overflow"))?;
        let cache_reservation = config
            .memory_budget
            .as_ref()
            .map(|budget| budget.reserve(cache_bytes))
            .transpose()?;
        let (data, data_io) = MeteredVfs::wrap(data);
        let (wal_vfs, wal_io) = MeteredVfs::wrap(wal_vfs);
        let pager = Arc::new(Pager::open(data, config.cache_pages)?);
        let meta = pager.meta();
        let recovery = wal::recover(&*wal_vfs)?;
        let mut root = (meta.root != 0).then_some(meta.root);
        let mut sequence = meta.sequence;
        let mut applied = 0usize;
        // Pages written by replayed commits are live even though the last
        // checkpoint's free list may predate their allocation. Pages freed by
        // an earlier replayed commit can be reallocated by a later one, so the
        // delta is resolved in commit order.
        let mut free_delta: std::collections::HashSet<PageId> = std::collections::HashSet::new();
        let mut written: std::collections::HashSet<PageId> = std::collections::HashSet::new();
        let mut max_page = meta.next_page.saturating_sub(1).max(recovery.max_page);
        for commit in &recovery.commits {
            max_page = max_page.max(commit.root);
            for (id, _) in &commit.pages {
                max_page = max_page.max(*id);
            }
            if commit.sequence <= sequence {
                continue;
            }
            if commit.sequence != sequence + 1 {
                return Err(Error::Corrupt("WAL commit sequence is not contiguous"));
            }
            for id in &commit.freed {
                free_delta.insert(*id);
            }
            for (id, image) in &commit.pages {
                if *id < 2 {
                    return Err(Error::Corrupt("WAL references a metadata page"));
                }
                let page = Page::from_bytes(*image)?;
                pager.write_page(*id, &page)?;
                written.insert(*id);
                free_delta.remove(id);
            }
            if commit.root != 0 {
                // Validate the recovered root before publishing it.
                pager.read_page(commit.root)?;
            }
            root = (commit.root != 0).then_some(commit.root);
            sequence = commit.sequence;
            applied += 1;
        }
        pager.set_next_page(max_page.saturating_add(1).max(2));
        pager.exclude_free(&written);
        if !free_delta.is_empty() {
            pager.free_after(0, free_delta.into_iter().collect());
            pager.release(u64::MAX);
        }
        let mut wal = Wal::open(wal_vfs.clone())?;
        if recovery.valid_end < recovery.bytes {
            wal_vfs.truncate(recovery.valid_end)?;
            wal_vfs.sync_all()?;
            wal = Wal::open(wal_vfs.clone())?;
        }
        if applied > 0 || recovery.valid_end < recovery.bytes || recovery.valid_end > 0 {
            pager.sync()?;
            pager.checkpoint(root.unwrap_or(0), sequence, u64::MAX)?;
            wal.reset()?;
        }
        let wal_bytes = wal.bytes();
        let inner = Arc::new(Inner {
            pager,
            config,
            state: Mutex::new(State {
                root,
                sequence,
                active: BTreeMap::new(),
            }),
            queue: Mutex::new(Queue::default()),
            wake: Condvar::new(),
            wal: Mutex::new(wal),
            poisoned: AtomicBool::new(false),
            prepare_ns: AtomicU64::new(0),
            publish_ns: AtomicU64::new(0),
            ambiguous_groups: AtomicU64::new(0),
            next_txn: AtomicU64::new(1),
            wal_bytes: AtomicU64::new(wal_bytes),
            commits_since_checkpoint: AtomicU64::new(0),
            checkpoint_requested: AtomicBool::new(false),
            checkpoint_waiters: Mutex::new(Vec::new()),
            _cache_reservation: cache_reservation,
            data_io,
            wal_io,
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

    pub fn snapshot(&self) -> Snapshot {
        let inner = self.inner().clone();
        let (root, sequence) = {
            let mut state = inner.state.lock().expect("state mutex poisoned");
            let sequence = state.sequence;
            *state.active.entry(sequence).or_default() += 1;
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
        let snapshot = self.snapshot();
        let mut profile = ReadProfile {
            snapshot: start.elapsed(),
            ..ReadProfile::default()
        };
        let result = btree::get_profiled(&snapshot.inner.pager, snapshot.root, key, &mut profile)?;
        drop(snapshot);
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
                batch,
                prepare: None,
                bytes,
                options,
                reply,
                reservation: None,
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
    /// The committer applies its usual priority and tenant selection rules.
    pub fn commit_prepared_group(
        &self,
        requests: Vec<PreparedTransaction>,
    ) -> Vec<Result<Option<CommitOutcome>>> {
        if requests.len() > self.inner().config.max_group_entries {
            return requests
                .into_iter()
                .map(|_| Err(Error::Overloaded))
                .collect();
        }
        let mut queue = self.inner().queue.lock().expect("queue mutex poisoned");
        let replies = requests
            .into_iter()
            .map(|request| {
                let (reply, receive) = mpsc::channel();
                self.enqueue(
                    &mut queue,
                    Pending {
                        batch: WriteBatch::new(),
                        prepare: Some(request.prepare),
                        bytes: request.max_bytes,
                        options: request.options,
                        reply,
                        reservation: None,
                    },
                )?;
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
        pending.reservation = config
            .memory_budget
            .as_ref()
            .map(|budget| budget.reserve(pending.bytes))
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
            self.inner()
                .checkpoint_waiters
                .lock()
                .expect("checkpoint waiter mutex poisoned")
                .push(send);
            self.inner()
                .checkpoint_requested
                .store(true, Ordering::SeqCst);
        }
        self.inner().wake.notify_one();
        receive.recv().map_err(|_| Error::Poisoned)?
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
            publish_ns: inner.publish_ns.load(Ordering::Relaxed),
            ambiguous_groups: inner.ambiguous_groups.load(Ordering::Relaxed),
        }
    }

    pub fn wal_commit_stats(&self) -> WalCommitStats {
        self.inner().wal.lock().expect("WAL mutex poisoned").stats()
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
            active_snapshots: state.active.values().sum(),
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
        if !self.handle.inner.poisoned.load(Ordering::SeqCst) {
            let _ = self.handle.inner.checkpoint();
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

    pub fn range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut rows = Vec::new();
        btree::range(
            &self.inner.pager,
            self.root,
            start,
            end,
            limit,
            &mut |key, value| {
                rows.push((key.to_vec(), value.to_vec()));
                true
            },
        )?;
        Ok(rows)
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
        if let Some(count) = state.active.get_mut(&self.sequence) {
            *count -= 1;
            if *count == 0 {
                state.active.remove(&self.sequence);
            }
        }
        let minimum_active = state.active.keys().next().copied().unwrap_or(u64::MAX);
        self.inner.pager.release(minimum_active);
    }
}

fn committer_loop(inner: Arc<Inner>) {
    loop {
        let group = {
            let mut queue = inner.queue.lock().expect("queue mutex poisoned");
            while queue.total == 0
                && !queue.closed
                && !inner.checkpoint_requested.load(Ordering::SeqCst)
            {
                queue = inner.wake.wait(queue).expect("queue mutex poisoned");
            }
            if queue.closed && queue.total == 0 {
                return;
            }
            let deadline = Instant::now() + inner.config.max_group_delay;
            if queue.total >= 2 && !inner.config.max_group_delay.is_zero() {
                while !queue.closed
                    && queue.voice.is_empty()
                    && queue.total < inner.config.max_group_entries
                    && queue.bytes < inner.config.max_group_bytes
                    && !inner.checkpoint_requested.load(Ordering::SeqCst)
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
        if group.is_empty() {
            let _ = inner.serve_checkpoints();
            continue;
        }
        if let Err(error) = commit_group(&inner, group)
            && matches!(error, Error::Io(_))
        {
            inner.poison();
        }
        let _ = inner.serve_checkpoints();
    }
}

fn commit_group(inner: &Arc<Inner>, group: Vec<Pending>) -> Result<()> {
    if inner.poisoned.load(Ordering::SeqCst) {
        for pending in group {
            let _ = pending.reply.send(Err(Error::Poisoned));
        }
        return Ok(());
    }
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
            inner
                .prepare_ns
                .fetch_add(began.elapsed().as_nanos() as u64, Ordering::Relaxed);
            match prepared {
                Ok(Some(batch)) if batch.estimated_bytes() <= pending.bytes => {
                    pending.batch = batch
                }
                Ok(Some(_)) => {
                    let _ = pending.reply.send(Err(Error::Overloaded));
                    continue;
                }
                Ok(None) => {
                    deferred.push(pending);
                    continue;
                }
                Err(error) => {
                    let _ = pending.reply.send(Err(error));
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
        let mut txn = Txn::new(&inner.pager, &overlay, root);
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
            let _ = pending.reply.send(Err(error));
            continue;
        }
        let output = txn.finish();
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
        retirements += output.freed.len();
        sequence += 1;
        let pages = output
            .pages
            .into_iter()
            .map(|(id, page)| {
                let page = Arc::<Page>::from(page);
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
        });
    }
    if staged.is_empty() {
        for pending in deferred {
            let _ = pending.reply.send(Ok(None));
        }
        return Ok(());
    }

    let txn_base = inner
        .next_txn
        .fetch_add(staged.len() as u64, Ordering::SeqCst);
    {
        let mut wal = inner.wal.lock().expect("WAL mutex poisoned");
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
    }

    // Write page images before synchronizing the WAL. A torn page is repaired by
    // WAL redo; an unreachable page from a failed commit is harmless.
    // The WAL retains every logical commit for prefix recovery. The live data
    // file only needs the final root, so intermediate versions retired in this
    // group need no positioned data-file write.
    let grouped = staged.len() > 1;
    if grouped {
        for id in staged.iter().flat_map(|entry| &entry.freed) {
            overlay.remove(id);
        }
    }
    let mut write_failure = None;
    for entry in &staged {
        for (id, page) in &entry.pages {
            if grouped && !overlay.contains_key(id) {
                continue;
            }
            if let Err(error) = inner.pager.write_shared_page(*id, page.clone()) {
                write_failure = Some(error);
                break;
            }
        }
        if write_failure.is_some() {
            break;
        }
    }
    if let Some(error) = write_failure {
        inner
            .wal
            .lock()
            .expect("WAL mutex poisoned")
            .discard_staged();
        discard_group(inner, &staged);
        fail_group(&staged, deferred, &error);
        return Ok(());
    }

    let wal_bytes = {
        let mut wal = inner.wal.lock().expect("WAL mutex poisoned");
        match wal.flush_sync(staged.len()) {
            Ok(()) => wal.bytes(),
            Err(error) => {
                inner.poison();
                inner.ambiguous_groups.fetch_add(1, Ordering::Relaxed);
                fail_group(&staged, deferred, &error);
                return Ok(());
            }
        }
    };
    let began = Instant::now();
    inner.publish(&staged);
    inner
        .publish_ns
        .fetch_add(began.elapsed().as_nanos() as u64, Ordering::Relaxed);
    inner.wal_bytes.store(wal_bytes, Ordering::SeqCst);
    let count = inner
        .commits_since_checkpoint
        .fetch_add(staged.len() as u64, Ordering::SeqCst)
        + staged.len() as u64;
    for mut entry in staged {
        drop(entry.pending.reservation.take());
        let _ = entry.pending.reply.send(Ok(Some(CommitOutcome {
            sequence: entry.sequence,
        })));
    }
    for pending in deferred {
        let _ = pending.reply.send(Ok(None));
    }
    if wal_bytes >= inner.config.checkpoint_bytes || count >= inner.config.checkpoint_transactions {
        let _ = inner.checkpoint();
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

fn fail_group(staged: &[Staged], deferred: Vec<Pending>, error: &Error) {
    for pending in deferred {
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
