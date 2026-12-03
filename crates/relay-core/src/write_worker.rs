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
/// Upper bound on transactions coalesced into one durable commit. The batch is
/// drained from work that is already queued, never by waiting for fillers.
const GROUP_MAX_ENTRIES: usize = 16;
const GROUP_MAX_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WritePriority {
    /// Voice session transitions outrank every other write on the shard.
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
        if !self.voice.is_empty() {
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
        (!self.bulk.is_empty()).then_some(WritePriority::Bulk)
    }

    fn pop(&mut self, lane: WritePriority) -> Option<Queued> {
        let queued = self.lane(lane).pop_front()?;
        self.metrics.wait.record(queued.enqueued_at.elapsed());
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

    #[cfg(test)]
    fn take(&mut self) -> Option<Queued> {
        let lane = self.next_lane()?;
        let queued = self.pop(lane)?;
        if lane == WritePriority::Realtime {
            self.realtime_run = (self.realtime_run + 1).min(REALTIME_BURST);
        }
        Some(queued)
    }

    /// Take one unit of work and, when it is a document transaction, drain the
    /// transactions immediately behind it in the same lane up to a bounded size.
    fn take_batch(&mut self) -> Option<Vec<Queued>> {
        let lane = self.next_lane()?;
        let first = self.pop(lane)?;
        let mut batch = Vec::with_capacity(GROUP_MAX_ENTRIES);
        let group = matches!(first.job, Job::Transact(..));
        let mut bytes = first.size;
        batch.push(first);
        if group {
            while batch.len() < GROUP_MAX_ENTRIES {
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
        Some(batch)
    }
}

pub(crate) struct WriteWorker {
    state: Arc<(Mutex<Queues>, Condvar)>,
    thread: Option<JoinHandle<()>>,
    capacity: usize,
}

impl WriteWorker {
    pub fn start(name: String, mut storage: Box<dyn ShardWriter>, capacity: usize) -> Result<Self> {
        let state = Arc::new((Mutex::new(Queues::default()), Condvar::new()));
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
        self.enqueue_other_job(
            tenant,
            priority,
            bytes,
            bulk_bytes,
            Box::new(move |storage| {
                let begun = timing.as_ref().map(|_| Instant::now());
                let result = deadline
                    .as_ref()
                    .map_or(Ok(()), RequestDeadline::begin_write);
                let expired = result.is_err();
                let result = result.and_then(|()| work(storage));
                if let (Some((timing, submitted)), Some(begun)) = (timing, begun) {
                    timing.record_write(
                        begun.duration_since(submitted),
                        begun.elapsed().as_nanos() as u64,
                    );
                }
                let _ = send.send(result);
                expired
            }),
        )?;
        receive.await.map_err(|_| Error::WorkerStopped)?
    }

    fn enqueue_other_job(
        &self,
        tenant: String,
        priority: WritePriority,
        bytes: OwnedSemaphorePermit,
        bulk_bytes: Option<OwnedSemaphorePermit>,
        work: Other,
    ) -> Result<()> {
        let (mutex, changed) = &*self.state;
        let mut state = mutex.lock().expect("writer queue mutex poisoned");
        if state.closed || self.thread.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(Error::WorkerStopped);
        }
        let shard_tenant_limit = (self.capacity / 2).max(1);
        let (pending, capacity) = match priority {
            WritePriority::Voice => (state.voice.len(), self.capacity),
            WritePriority::Realtime => (state.realtime.len(), self.capacity),
            WritePriority::Bulk => (state.bulk.len(), shard_tenant_limit),
        };
        let owner = (priority, tenant);
        if pending >= capacity
            || state.pending.get(&owner).copied().unwrap_or(0) >= shard_tenant_limit
        {
            state.metrics.rejected += 1;
            return Err(Error::Overloaded);
        }
        state.metrics.admitted += 1;
        *state.pending.entry(owner.clone()).or_default() += 1;
        state.lane(priority).push_back(Queued {
            owner,
            size: 0,
            enqueued_at: Instant::now(),
            grant: None,
            deadline: None,
            timing: None,
            job: Job::Other(work),
            _bytes: bytes,
            _bulk_bytes: bulk_bytes,
        });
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
        self.enqueue_transact(priority, bytes, bulk_bytes, entry, grant, send)?;
        receive.await.map_err(|_| Error::WorkerStopped)?
    }

    fn enqueue_transact(
        &self,
        priority: WritePriority,
        bytes: OwnedSemaphorePermit,
        bulk_bytes: Option<OwnedSemaphorePermit>,
        entry: GroupEntry,
        grant: Option<GrantLifetime>,
        send: oneshot::Sender<Result<CommitReceipt>>,
    ) -> Result<()> {
        let tenant = entry.scope.tenant.clone();
        let size = bytes.num_permits();
        let (mutex, changed) = &*self.state;
        let mut state = mutex.lock().expect("writer queue mutex poisoned");
        if state.closed || self.thread.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(Error::WorkerStopped);
        }
        let shard_tenant_limit = (self.capacity / 2).max(1);
        let (pending, capacity) = match priority {
            WritePriority::Voice => (state.voice.len(), self.capacity),
            WritePriority::Realtime => (state.realtime.len(), self.capacity),
            WritePriority::Bulk => (state.bulk.len(), shard_tenant_limit),
        };
        let owner = (priority, tenant);
        if pending >= capacity
            || state.pending.get(&owner).copied().unwrap_or(0) >= shard_tenant_limit
        {
            state.metrics.rejected += 1;
            return Err(Error::Overloaded);
        }
        state.metrics.admitted += 1;
        *state.pending.entry(owner.clone()).or_default() += 1;
        state.lane(priority).push_back(Queued {
            owner,
            size,
            enqueued_at: Instant::now(),
            grant,
            deadline: RequestDeadline::current(),
            timing: RequestReadTiming::current(),
            job: Job::Transact(entry, send),
            _bytes: bytes,
            _bulk_bytes: bulk_bytes,
        });
        changed.notify_one();
        Ok(())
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
            timing.record_write(began.duration_since(enqueued), wall_ns);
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
        let order =
            std::iter::from_fn(|| queues.take().map(|queued| queued.owner.1)).collect::<Vec<_>>();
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
        assert_eq!(queues.take().unwrap().owner.0, WritePriority::Voice);
        assert_eq!(queues.take().unwrap().owner.0, WritePriority::Voice);
        assert_eq!(queues.take().unwrap().owner.0, WritePriority::Realtime);
    }
}
