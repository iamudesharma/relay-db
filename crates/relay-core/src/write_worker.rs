use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
    time::Instant,
};

use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use crate::{
    CommitReceipt, Error, RequestReadTiming, Result, WriteQueueMetrics,
    request_deadline::RequestDeadline,
    storage::{GroupEntry, ShardWriter},
};

const REALTIME_BURST: usize = 4;
const VOICE_BURST: usize = 4;
/// Upper bound on transactions coalesced into one durable commit. The batch is
/// drained from work that is already queued, never by waiting for fillers.
const GROUP_MAX_ENTRIES: usize = 16;
const GROUP_MAX_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WritePriority {
    /// Voice session transitions outrank other writes under the default policy.
    Voice,
    #[default]
    Realtime,
    Bulk,
}

type GrantLifetime = (Arc<std::sync::atomic::AtomicBool>, Option<u64>);

type Other = Box<dyn FnOnce(&mut dyn ShardWriter) -> bool + Send>;

enum Job {
    Transact(GroupEntry, oneshot::Sender<Result<CommitReceipt>>),
    Other(Other),
}

struct Queued {
    owner: (WritePriority, String),
    size: usize,
    enqueued_at: Instant,
    grant: Option<GrantLifetime>,
    deadline: Option<RequestDeadline>,
    timing: Option<RequestReadTiming>,
    job: Job,
    _bytes: OwnedSemaphorePermit,
    _bulk_bytes: Option<OwnedSemaphorePermit>,
}

#[derive(Default)]
struct Queues {
    voice: VecDeque<Queued>,
    realtime: VecDeque<Queued>,
    bulk: VecDeque<Queued>,
    pending: HashMap<(WritePriority, String), usize>,
    realtime_run: usize,
    bounded_background_progress: bool,
    voice_run: usize,
    closed: bool,
    metrics: WriteQueueMetrics,
}

impl Queues {
    fn lane(&mut self, lane: WritePriority) -> &mut VecDeque<Queued> {
        match lane {
            WritePriority::Voice => &mut self.voice,
            WritePriority::Realtime => &mut self.realtime,
            WritePriority::Bulk => &mut self.bulk,
        }
    }

    fn next_lane(&mut self) -> Option<WritePriority> {
        if !self.voice.is_empty()
            && (!self.bounded_background_progress
                || self.voice_run < VOICE_BURST
                || !self.background_waiting())
        {
            return Some(WritePriority::Voice);
        }
        if self.realtime_run >= REALTIME_BURST && !self.bulk.is_empty() {
            self.realtime_run = 0;
            return Some(WritePriority::Bulk);
        }
        if !self.realtime.is_empty() {
            return Some(WritePriority::Realtime);
        }
        self.realtime_run = 0;
        if self.bulk.is_empty() {
            self.voice_run = 0;
            return None;
        }
        Some(WritePriority::Bulk)
    }

    fn background_waiting(&self) -> bool {
        !self.realtime.is_empty() || !self.bulk.is_empty()
    }

    fn pop(&mut self, lane: WritePriority) -> Option<Queued> {
        let queued = self.lane(lane).pop_front()?;
        let elapsed = queued.enqueued_at.elapsed();
        self.metrics.wait.record(elapsed);
        let lane_wait = match lane {
            WritePriority::Voice => &mut self.metrics.voice_wait,
            WritePriority::Realtime => &mut self.metrics.realtime_wait,
            WritePriority::Bulk => &mut self.metrics.bulk_wait,
        };
        lane_wait.record(elapsed);
        let count = self
            .pending
            .get_mut(&queued.owner)
            .expect("queued tenant exists");
        *count -= 1;
        if *count == 0 {
            self.pending.remove(&queued.owner);
        }
        Some(queued)
    }

    /// Take one unit of work and, when it is a document transaction, drain the
    /// transactions immediately behind it in the same lane up to a bounded size.
    fn take_batch(&mut self) -> Option<Vec<Queued>> {
        let lane = self.next_lane()?;
        // Selection holds the queue mutex. A bulk arrival after selection
        // waits for the already selected group to finish.
        let limit = match lane {
            WritePriority::Voice
                if self.bounded_background_progress && self.background_waiting() =>
            {
                VOICE_BURST - self.voice_run
            }
            WritePriority::Realtime if !self.bulk.is_empty() => REALTIME_BURST - self.realtime_run,
            _ => GROUP_MAX_ENTRIES,
        };
        let first = self.pop(lane)?;
        let mut batch = Vec::with_capacity(limit);
        let group = matches!(first.job, Job::Transact(..));
        let mut bytes = first.size;
        batch.push(first);
        if group {
            while batch.len() < limit {
                let Some(front) = self.lane(lane).front() else {
                    break;
                };
                if !matches!(front.job, Job::Transact(..))
                    || bytes.saturating_add(front.size) > GROUP_MAX_BYTES
                {
                    break;
                }
                let queued = self.pop(lane).expect("front exists");
                bytes += queued.size;
                batch.push(queued);
            }
        }
        if lane == WritePriority::Realtime {
            self.realtime_run = (self.realtime_run + batch.len()).min(REALTIME_BURST);
        }
        if self.bounded_background_progress {
            self.voice_run = if lane == WritePriority::Voice {
                (self.voice_run + batch.len()).min(VOICE_BURST)
            } else {
                0
            };
        }
        Some(batch)
    }
}

pub(crate) struct WriteWorker {
    state: Arc<(Mutex<Queues>, Condvar)>,
    thread: Option<JoinHandle<()>>,
    capacity: usize,
}

impl WriteWorker {
    pub fn start(
        name: String,
        mut storage: Box<dyn ShardWriter>,
        capacity: usize,
        bounded_background_progress: bool,
    ) -> Result<Self> {
        let queues = Queues {
            bounded_background_progress,
            ..Queues::default()
        };
        let state = Arc::new((Mutex::new(queues), Condvar::new()));
        let worker_state = Arc::clone(&state);
        let thread = thread::Builder::new().name(name).spawn(move || {
            let (mutex, changed) = &*worker_state;
            loop {
                let mut state = mutex.lock().expect("writer queue mutex poisoned");
                let batch = loop {
                    if let Some(batch) = state.take_batch() {
                        break batch;
                    }
                    if state.closed {
                        return;
                    }
                    state = changed.wait(state).expect("writer queue mutex poisoned");
                };
                drop(state);
                run_batch(&mut *storage, batch, mutex);
            }
        })?;
        Ok(Self {
            state,
            thread: Some(thread),
            capacity,
        })
    }

    pub fn metrics(&self) -> WriteQueueMetrics {
        let state = self.state.0.lock().expect("writer queue mutex poisoned");
        let mut metrics = state.metrics.clone();
        metrics.realtime_depth = state.realtime.len();
        metrics.bulk_depth = state.bulk.len();
        metrics.voice_depth = state.voice.len();
        metrics
    }

    pub fn reject_byte_budget(&self) -> Error {
        let mut state = self.state.0.lock().expect("writer queue mutex poisoned");
        state.metrics.rejected += 1;
        state.metrics.byte_budget_rejected += 1;
        Error::Overloaded
    }

    pub async fn call<R: Send + 'static>(
        &self,
        tenant: String,
        priority: WritePriority,
        bytes: OwnedSemaphorePermit,
        bulk_bytes: Option<OwnedSemaphorePermit>,
        work: impl FnOnce(&mut dyn ShardWriter) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, receive) = oneshot::channel();
        let deadline = RequestDeadline::current();
        let timing = RequestReadTiming::current().map(|timing| (timing, Instant::now()));
        let job = Job::Other(Box::new(move |storage| {
            let begun = timing.as_ref().map(|_| Instant::now());
            let result = deadline
                .as_ref()
                .map_or(Ok(()), RequestDeadline::begin_write);
            let expired = result.is_err();
            let result = result.and_then(|()| work(storage));
            if let (Some((timing, submitted)), Some(begun)) = (timing, begun) {
                timing.record_write(submitted, begun, begun.elapsed().as_nanos() as u64);
            }
            let _ = send.send(result);
            expired
        }));
        self.enqueue((priority, tenant), |owner| Queued {
            owner,
            size: 0,
            enqueued_at: Instant::now(),
            grant: None,
            deadline: None,
            timing: None,
            job,
            _bytes: bytes,
            _bulk_bytes: bulk_bytes,
        })?;
        receive.await.map_err(|_| Error::WorkerStopped)?
    }

    fn enqueue(
        &self,
        owner: (WritePriority, String),
        queued: impl FnOnce((WritePriority, String)) -> Queued,
    ) -> Result<()> {
        let (mutex, changed) = &*self.state;
        let mut state = mutex.lock().expect("writer queue mutex poisoned");
        if state.closed || self.thread.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(Error::WorkerStopped);
        }
        let shard_tenant_limit = (self.capacity / 2).max(1);
        let (pending, capacity) = match owner.0 {
            WritePriority::Voice => (state.voice.len(), self.capacity),
            WritePriority::Realtime => (state.realtime.len(), self.capacity),
            WritePriority::Bulk => (state.bulk.len(), shard_tenant_limit),
        };
        if pending >= capacity
            || state.pending.get(&owner).copied().unwrap_or(0) >= shard_tenant_limit
        {
            state.metrics.rejected += 1;
            return Err(Error::Overloaded);
        }
        state.metrics.admitted += 1;
        *state.pending.entry(owner.clone()).or_default() += 1;
        state.lane(owner.0).push_back(queued(owner));
        changed.notify_one();
        Ok(())
    }

    /// Submit a document transaction for coalesced durable commit.
    pub async fn transact(
        &self,
        priority: WritePriority,
        bytes: OwnedSemaphorePermit,
        bulk_bytes: Option<OwnedSemaphorePermit>,
        grant: Option<GrantLifetime>,
        entry: GroupEntry,
    ) -> Result<CommitReceipt> {
        let (send, receive) = oneshot::channel();
        self.enqueue((priority, entry.scope.tenant.clone()), |owner| Queued {
            owner,
            size: bytes.num_permits(),
            enqueued_at: Instant::now(),
            grant,
            deadline: RequestDeadline::current(),
            timing: RequestReadTiming::current(),
            job: Job::Transact(entry, send),
            _bytes: bytes,
            _bulk_bytes: bulk_bytes,
        })?;
        receive.await.map_err(|_| Error::WorkerStopped)?
    }

    pub fn shutdown(&mut self) {
        let (mutex, changed) = &*self.state;
        mutex.lock().expect("writer queue mutex poisoned").closed = true;
        changed.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run_batch(storage: &mut dyn ShardWriter, mut batch: Vec<Queued>, metrics_state: &Mutex<Queues>) {
    if batch.len() == 1 && matches!(batch[0].job, Job::Other(_)) {
        let queued = batch.pop().expect("single queued job");
        let Queued {
            job,
            _bytes,
            _bulk_bytes,
            ..
        } = queued;
        let _permits = (_bytes, _bulk_bytes);
        if let Job::Other(job) = job
            && job(storage)
        {
            record_expired(metrics_state);
        }
        return;
    }
    let mut senders = Vec::with_capacity(batch.len());
    let mut entries = Vec::with_capacity(batch.len());
    let mut permits = Vec::with_capacity(batch.len());
    for queued in batch {
        match queued.job {
            Job::Transact(entry, send) => {
                let authorized = queued.grant.map_or(Ok(()), |(live, expires_at)| {
                    crate::credentials::check_live(&live, expires_at)
                });
                let ready = authorized.and_then(|()| {
                    queued
                        .deadline
                        .as_ref()
                        .map_or(Ok(()), RequestDeadline::begin_write)
                });
                if let Err(error) = ready {
                    let mut state = metrics_state.lock().expect("writer queue mutex poisoned");
                    if matches!(error, Error::DeadlineExceeded | Error::WriteOutcomeUnknown) {
                        state.metrics.expired_before_execution += 1;
                    }
                    state
                        .metrics
                        .acknowledgement
                        .record(queued.enqueued_at.elapsed());
                    state.metrics.document_groups.failed_requests += 1;
                    state.metrics.document_groups.scheduler_requests += 1;
                    let _ = send.send(Err(error));
                    continue;
                }
                permits.push((queued._bytes, queued._bulk_bytes));
                entries.push(entry);
                senders.push((queued.enqueued_at, queued.timing, send));
            }
            Job::Other(job) => {
                if job(storage) {
                    record_expired(metrics_state);
                }
            }
        }
    }
    if entries.is_empty() {
        return;
    }
    let before = storage.native_group_counters();
    let began = Instant::now();
    storage.transact_group(&mut entries);
    let wall_ns = began.elapsed().as_nanos() as u64;
    let after = storage.native_group_counters();
    let [
        barriers,
        transactions,
        append,
        sync,
        data_syncs,
        wal_syncs,
        data_ns,
        prepare,
        publish,
        ambiguous,
        prep_rejections,
    ] = std::array::from_fn(|i| after[i].saturating_sub(before[i]));
    let metrics = crate::metrics::DocumentGroupMetrics {
        scheduler_groups: 1,
        scheduler_requests: entries.len() as u64,
        failed_requests: entries
            .iter()
            .filter(|e| !matches!(e.result, Some(Ok(_))))
            .count() as u64,
        wall_ns,
        native_barriers: barriers,
        native_transactions: transactions,
        native_wal_append_ns: append,
        native_wal_sync_ns: sync,
        native_data_syncs: data_syncs,
        native_total_wal_syncs: wal_syncs,
        native_data_sync_ns: data_ns,
        native_prepare_ns: prepare,
        native_publish_ns: publish,
        native_ambiguous_groups: ambiguous,
        native_preparation_rejections: prep_rejections,
    };
    let mut state = metrics_state.lock().expect("writer queue mutex poisoned");
    state.metrics.document_groups.merge(&metrics);
    if metrics.wall_ns > state.metrics.slowest_document_group.wall_ns {
        state.metrics.slowest_document_group = metrics;
    }
    for (entry, (enqueued, timing, send)) in entries.into_iter().zip(senders) {
        if let Some(timing) = timing {
            timing.record_write(enqueued, began, wall_ns);
        }
        state.metrics.acknowledgement.record(enqueued.elapsed());
        let _ = send.send(entry.result.unwrap_or(Err(Error::WorkerStopped)));
    }
    drop(state);
    drop(permits);
}

fn record_expired(metrics_state: &Mutex<Queues>) {
    metrics_state
        .lock()
        .expect("writer queue mutex poisoned")
        .metrics
        .expired_before_execution += 1;
}

impl Drop for WriteWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Semaphore;

    fn job(priority: WritePriority, tenant: &str) -> Queued {
        let budget = Arc::new(Semaphore::new(8));
        Queued {
            owner: (priority, tenant.into()),
            size: 1,
            enqueued_at: Instant::now(),
            grant: None,
            deadline: None,
            timing: None,
            job: Job::Other(Box::new(|_| false)),
            _bytes: budget.clone().try_acquire_owned().unwrap(),
            _bulk_bytes: None,
        }
    }

    fn transaction(priority: WritePriority, tenant: &str, bytes: usize) -> Queued {
        let mut request = job(priority, tenant);
        request.size = bytes;
        request.job = Job::Transact(
            GroupEntry {
                scope: crate::storage::Scope {
                    tenant: tenant.into(),
                    partition: crate::DEFAULT_PARTITION.into(),
                },
                mutations: Vec::new(),
                idempotency: None,
                disk: None,
                #[cfg(feature = "native-storage")]
                priority,
                #[cfg(feature = "native-storage")]
                admitted_bytes: bytes,
                #[cfg(feature = "native-storage")]
                _payload_charge: None,
                #[cfg(feature = "native-storage")]
                encoded: None,
                result: None,
            },
            oneshot::channel().0,
        );
        request
    }

    fn push(queues: &mut Queues, request: Queued) {
        *queues.pending.entry(request.owner.clone()).or_default() += 1;
        queues.lane(request.owner.0).push_back(request);
    }

    #[test]
    fn lane_wait_samples_partition_selected_requests_across_worker_reopen() {
        use WritePriority::{Bulk, Realtime, Voice};
        for bounded in [false, true] {
            let mut lifetime = WriteQueueMetrics::default();
            for arrivals in [[2, 9, 1], [5, 1, 4]] {
                let mut queues = Queues {
                    bounded_background_progress: bounded,
                    ..Queues::default()
                };
                for (lane, count) in [Voice, Realtime, Bulk].into_iter().zip(arrivals) {
                    for _ in 0..count {
                        push(&mut queues, transaction(lane, "tenant", 1));
                    }
                }
                while queues.take_batch().is_some() {}
                queues.metrics.add_previous(&lifetime);
                lifetime = queues.metrics;
            }
            assert_eq!(lifetime.wait.samples(), 22);
            assert_eq!(lifetime.voice_wait.samples(), 7);
            assert_eq!(lifetime.realtime_wait.samples(), 10);
            assert_eq!(lifetime.bulk_wait.samples(), 5);
        }
    }

    #[test]
    fn waiting_bulk_limits_the_group_in_the_historical_nineteen_request_case() {
        use WritePriority::{Bulk, Realtime};
        let mut queues = Queues::default();
        for _ in 0..3 {
            push(&mut queues, job(Realtime, "first"));
        }
        for _ in 0..16 {
            push(&mut queues, transaction(Realtime, "second", 1));
        }
        push(&mut queues, job(Bulk, "background"));
        for _ in 0..4 {
            let selected = queues.take_batch().unwrap();
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].owner.0, Realtime);
        }
        assert_eq!(queues.take_batch().unwrap()[0].owner.0, Bulk);
        assert_eq!(queues.take_batch().unwrap().len(), 15);
        assert!(queues.take_batch().is_none());
        assert!(queues.pending.is_empty());
    }

    #[test]
    fn every_small_lane_configuration_respects_the_request_budget() {
        use WritePriority::{Bulk, Realtime, Voice};
        for initial_run in 0..=REALTIME_BURST {
            for count in 0..=2 * REALTIME_BURST {
                for standalone in 0..1 << count {
                    for bulk_count in 0..=2 {
                        let mut queues = Queues {
                            realtime_run: initial_run,
                            ..Queues::default()
                        };
                        for i in 0..count {
                            let tenant = if i % 2 == 0 { "one" } else { "two" };
                            let request = if standalone & (1 << i) != 0 {
                                job(Realtime, tenant)
                            } else {
                                transaction(Realtime, tenant, 1)
                            };
                            push(&mut queues, request);
                        }
                        for _ in 0..bulk_count {
                            push(&mut queues, job(Bulk, "three"));
                        }
                        push(&mut queues, transaction(Voice, "three", 1));
                        assert_eq!(queues.take_batch().unwrap()[0].owner.0, Voice);
                        let mut selected_realtime = initial_run;
                        let mut remaining_bulk = bulk_count;
                        let mut drained = 0;
                        while let Some(batch) = queues.take_batch() {
                            match batch[0].owner.0 {
                                Realtime => {
                                    selected_realtime += batch.len();
                                    if remaining_bulk != 0 {
                                        assert!(selected_realtime <= REALTIME_BURST);
                                    }
                                }
                                Bulk => {
                                    remaining_bulk -= batch.len();
                                    selected_realtime = 0;
                                }
                                Voice => panic!("voice work was already selected"),
                            }
                            drained += batch.len();
                        }
                        assert_eq!(drained, count + bulk_count);
                        assert_eq!(remaining_bulk, 0);
                        assert!(queues.pending.is_empty());
                    }
                }
            }
        }
    }

    #[test]
    fn optional_progress_bounds_continuous_voice_and_realtime() {
        use WritePriority::{Bulk, Realtime, Voice};
        for voice_run in 0..=VOICE_BURST {
            for realtime_run in 0..=REALTIME_BURST {
                for voice_group in 1..=GROUP_MAX_ENTRIES {
                    for realtime_group in 1..=GROUP_MAX_ENTRIES {
                        let mut queues = Queues {
                            bounded_background_progress: true,
                            voice_run,
                            realtime_run,
                            ..Queues::default()
                        };
                        push(&mut queues, job(Bulk, "bulk"));
                        let mut voice_before_background = 0;
                        let mut realtime_before_bulk = 0;
                        let mut selected_bulk = false;
                        for _ in 0..=(VOICE_BURST + 1) * (REALTIME_BURST + 1) {
                            while queues.voice.len() < voice_group {
                                push(&mut queues, transaction(Voice, "voice", 1));
                            }
                            while queues.realtime.len() < realtime_group {
                                push(&mut queues, transaction(Realtime, "realtime", 1));
                            }
                            let selected = queues.take_batch().unwrap();
                            match selected[0].owner.0 {
                                Voice => {
                                    voice_before_background += selected.len();
                                    assert!(voice_before_background <= VOICE_BURST);
                                }
                                Realtime => {
                                    voice_before_background = 0;
                                    realtime_before_bulk += selected.len();
                                    assert!(realtime_before_bulk <= REALTIME_BURST);
                                }
                                Bulk => {
                                    selected_bulk = true;
                                    break;
                                }
                            }
                        }
                        assert!(selected_bulk);
                    }
                }
            }
        }
    }

    #[test]
    fn bulk_arrival_after_selection_waits_only_for_the_already_selected_group() {
        use WritePriority::{Bulk, Realtime, Voice};
        let worker = WriteWorker {
            state: Arc::new((Mutex::new(Queues::default()), Condvar::new())),
            thread: None,
            capacity: 64,
        };
        for _ in 0..32 {
            worker
                .enqueue((Realtime, "foreground".into()), |_| {
                    transaction(Realtime, "foreground", 1)
                })
                .unwrap();
        }
        let running = worker.state.0.lock().unwrap().take_batch().unwrap();
        assert_eq!(running.len(), GROUP_MAX_ENTRIES);
        thread::scope(|scope| {
            for (priority, tenant) in [(Bulk, "background"), (Voice, "voice")] {
                let worker = &worker;
                scope.spawn(move || {
                    worker
                        .enqueue((priority, tenant.into()), |_| job(priority, tenant))
                        .unwrap();
                });
            }
        });
        let mut queues = worker.state.0.lock().unwrap();
        assert_eq!(queues.take_batch().unwrap()[0].owner.0, Voice);
        assert_eq!(queues.take_batch().unwrap()[0].owner.0, Bulk);
        assert_eq!(queues.take_batch().unwrap().len(), GROUP_MAX_ENTRIES);
        assert!(queues.take_batch().is_none());
    }

    #[test]
    fn bulk_progresses_under_continuous_transaction_arrivals() {
        use WritePriority::{Bulk, Realtime};
        // Deterministic seeds cover burst sizes, transaction sizes, and
        // byte-limit boundaries with a continuously waiting bulk lane.
        for seed in 0u64..64 {
            let mut state = seed;
            let mut queues = Queues::default();
            let mut foreground = 0;
            let mut background = 0;
            push(&mut queues, transaction(Bulk, "background", 1));
            for _ in 0..64 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let arrivals = 1 + (state >> 32) as usize % GROUP_MAX_ENTRIES;
                for i in 0..arrivals {
                    let bytes = 1 + (state.rotate_left(i as u32) >> 32) as usize % GROUP_MAX_BYTES;
                    push(&mut queues, transaction(Realtime, "foreground", bytes));
                }
                let batch = queues.take_batch().unwrap();
                if batch.len() > 1 {
                    assert!(
                        batch.iter().map(|request| request.size).sum::<usize>() <= GROUP_MAX_BYTES
                    );
                }
                if batch[0].owner.0 == Bulk {
                    background += 1;
                    foreground = 0;
                    push(&mut queues, transaction(Bulk, "background", 1));
                } else {
                    foreground += batch.len();
                    assert!(foreground <= REALTIME_BURST);
                }
            }
            assert!(background >= 64 / (REALTIME_BURST + 1));
        }
    }

    #[test]
    fn admissions_preserve_lane_and_owner_limits_until_dequeue() {
        for capacity in 1..=8 {
            for priority in [
                WritePriority::Voice,
                WritePriority::Realtime,
                WritePriority::Bulk,
            ] {
                let worker = WriteWorker {
                    state: Arc::new((Mutex::new(Queues::default()), Condvar::new())),
                    thread: None,
                    capacity,
                };
                let owner_limit = (capacity / 2).max(1);
                let lane_limit = if priority == WritePriority::Bulk {
                    owner_limit
                } else {
                    capacity
                };
                let mut pending = 0;
                let mut rejected = 0;
                for tenant in ["first", "second", "third"] {
                    for position in 0..=owner_limit {
                        let allowed = position < owner_limit && pending < lane_limit;
                        let outcome = worker.enqueue((priority, tenant.into()), |_| {
                            assert!(allowed, "refused jobs must not be constructed");
                            job(priority, tenant)
                        });
                        if allowed {
                            outcome.unwrap();
                            pending += 1;
                        } else {
                            assert!(matches!(outcome, Err(Error::Overloaded)));
                            rejected += 1;
                        }
                    }
                }
                assert_eq!(pending, lane_limit);
                assert_eq!(worker.metrics().admitted, pending as u64);
                assert_eq!(worker.metrics().rejected, rejected);
                {
                    let mut queues = worker.state.0.lock().unwrap();
                    for _ in 0..pending {
                        assert_eq!(queues.take_batch().unwrap().len(), 1);
                    }
                    assert!(queues.pending.is_empty());
                }
                worker
                    .enqueue((priority, "first".into()), |_| job(priority, "first"))
                    .unwrap();
            }
        }
    }

    #[test]
    fn scheduling_reserves_realtime_progress_and_services_bulk() {
        let mut queues = Queues::default();
        queues
            .realtime
            .extend((0..6).map(|_| job(WritePriority::Realtime, "realtime")));
        queues
            .bulk
            .extend((0..2).map(|_| job(WritePriority::Bulk, "bulk")));
        queues.pending.extend([
            ((WritePriority::Realtime, "realtime".into()), 6),
            ((WritePriority::Bulk, "bulk".into()), 2),
        ]);
        let order = std::iter::from_fn(|| queues.take_batch())
            .flatten()
            .map(|queued| queued.owner.1)
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            [
                "realtime", "realtime", "realtime", "realtime", "bulk", "realtime", "realtime",
                "bulk"
            ]
        );
        assert!(queues.pending.is_empty());
    }

    #[test]
    fn voice_work_is_served_before_other_lanes() {
        let mut queues = Queues::default();
        queues
            .realtime
            .extend((0..4).map(|_| job(WritePriority::Realtime, "realtime")));
        queues
            .bulk
            .extend((0..2).map(|_| job(WritePriority::Bulk, "bulk")));
        queues
            .voice
            .extend((0..2).map(|_| job(WritePriority::Voice, "voice")));
        queues.pending.extend([
            ((WritePriority::Realtime, "realtime".into()), 4),
            ((WritePriority::Bulk, "bulk".into()), 2),
            ((WritePriority::Voice, "voice".into()), 2),
        ]);
        for priority in [
            WritePriority::Voice,
            WritePriority::Voice,
            WritePriority::Realtime,
        ] {
            let batch = queues.take_batch().unwrap();
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].owner.0, priority);
        }
    }
}
