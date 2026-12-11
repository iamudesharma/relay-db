use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use tokio::sync::{mpsc, oneshot};

use crate::{
    Error, Result,
    permit_timing::{PermitSpan, PermitStage},
    request_deadline::RequestDeadline,
};

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;

/// How long an operation may wait for a worker slot before the queue reports
/// overload. This absorbs short bursts while keeping admission bounded.
const QUEUE_WAIT: Duration = Duration::from_millis(10);

tokio::task_local! {
    static READ_TIMING: Arc<ReadTimingState>;
    static READER_PERMIT: Option<PermitSpan>;
}

/// Attribute the reader work within this future to the permit it holds.
pub(crate) fn measure_permit_workers<T>(
    span: Option<PermitSpan>,
    work: impl Future<Output = T>,
) -> impl Future<Output = T> {
    let span = span.or_else(|| READER_PERMIT.try_with(Clone::clone).ok().flatten());
    READER_PERMIT.scope(span, work)
}

pub(crate) fn spawn_timed_reader<T: Send + 'static>(
    span: Option<PermitSpan>,
    work: impl Future<Output = T> + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let reader_timing = RequestReadTiming::current();
    let permit_timing = crate::PermitTiming::current();
    if reader_timing.is_none() && permit_timing.is_none() && span.is_none() {
        return tokio::spawn(work);
    }
    if let Some(span) = &span {
        span.mark(PermitStage::SpawnSubmit);
    }
    // Propagate diagnostic scopes only. Operation deadlines and cancellation
    // continue to be carried by the existing graph and retrieval controls.
    tokio::spawn(async move {
        if let Some(span) = &span {
            span.mark(PermitStage::SpawnStart);
        }
        let work = measure_permit_workers(span, work);
        let work = async {
            match reader_timing {
                Some(timing) => timing.measure(work).await,
                None => work.await,
            }
        };
        match permit_timing {
            Some(timing) => timing.measure(work).await,
            None => work.await,
        }
    })
}

#[derive(Default)]
struct WorkerTiming {
    queue_ns: AtomicU64,
    service_ns: AtomicU64,
    calls: AtomicU64,
    refusals: AtomicU64,
}

#[derive(Default)]
struct ReadTimingState {
    reader: WorkerTiming,
    catalog: WorkerTiming,
    write_queue_ns: AtomicU64,
    write_service_ns: AtomicU64,
    writes: AtomicU64,
    #[cfg(feature = "benchmark-write-trace")]
    first_write: std::sync::OnceLock<(Instant, Instant)>,
    #[cfg(feature = "benchmark-fingerprint")]
    fingerprint_ns: AtomicU64,
}

/// Opt-in per-request reader timing. Durations accumulate across reader calls.
#[derive(Clone, Default)]
pub struct RequestReadTiming(Arc<ReadTimingState>);

impl RequestReadTiming {
    pub async fn measure<T>(&self, work: impl Future<Output = T>) -> T {
        READ_TIMING.scope(Arc::clone(&self.0), work).await
    }

    pub fn queue_time(&self) -> Duration {
        Duration::from_nanos(self.0.reader.queue_ns.load(Ordering::Relaxed))
    }

    pub fn service_time(&self) -> Duration {
        Duration::from_nanos(self.0.reader.service_ns.load(Ordering::Relaxed))
    }

    pub fn reads(&self) -> u64 {
        self.0.reader.calls.load(Ordering::Relaxed)
    }

    pub fn refusals(&self) -> u64 {
        self.0.reader.refusals.load(Ordering::Relaxed)
    }

    pub fn catalog_queue_time(&self) -> Duration {
        Duration::from_nanos(self.0.catalog.queue_ns.load(Ordering::Relaxed))
    }

    pub fn catalog_service_time(&self) -> Duration {
        Duration::from_nanos(self.0.catalog.service_ns.load(Ordering::Relaxed))
    }

    pub fn catalog_calls(&self) -> u64 {
        self.0.catalog.calls.load(Ordering::Relaxed)
    }

    pub fn catalog_refusals(&self) -> u64 {
        self.0.catalog.refusals.load(Ordering::Relaxed)
    }

    pub fn write_queue_time(&self) -> Duration {
        Duration::from_nanos(self.0.write_queue_ns.load(Ordering::Relaxed))
    }

    pub fn write_service_time(&self) -> Duration {
        Duration::from_nanos(self.0.write_service_ns.load(Ordering::Relaxed))
    }

    pub fn writes(&self) -> u64 {
        self.0.writes.load(Ordering::Relaxed)
    }

    #[cfg(feature = "benchmark-write-trace")]
    #[doc(hidden)]
    pub fn single_write_span(&self) -> Option<(Instant, Instant)> {
        if self.writes() == 1 {
            self.0.first_write.get().copied()
        } else {
            None
        }
    }

    #[cfg(feature = "benchmark-fingerprint")]
    pub fn fingerprint_time(&self) -> Duration {
        Duration::from_nanos(self.0.fingerprint_ns.load(Ordering::Relaxed))
    }

    #[cfg(feature = "benchmark-fingerprint")]
    pub(crate) fn record_fingerprint(&self, elapsed: Duration) {
        self.0
            .fingerprint_ns
            .fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed);
    }

    pub(crate) fn current() -> Option<Self> {
        READ_TIMING.try_with(|state| Self(Arc::clone(state))).ok()
    }

    pub(crate) fn record_write(&self, enqueued: Instant, began: Instant, service_ns: u64) {
        self.0.write_queue_ns.fetch_add(
            began.duration_since(enqueued).as_nanos() as u64,
            Ordering::Relaxed,
        );
        self.0
            .write_service_ns
            .fetch_add(service_ns, Ordering::Relaxed);
        #[cfg(feature = "benchmark-write-trace")]
        let _ = self.0.first_write.set((enqueued, began));
        self.0.writes.fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) struct Worker<T> {
    sender: Option<mpsc::Sender<Job<T>>>,
    threads: Vec<JoinHandle<()>>,
    kind: WorkerKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkerKind {
    Catalog,
    Reader,
    #[cfg(test)]
    General,
}

impl WorkerKind {
    fn timing(self, state: &ReadTimingState) -> Option<&WorkerTiming> {
        match self {
            Self::Catalog => Some(&state.catalog),
            Self::Reader => Some(&state.reader),
            #[cfg(test)]
            Self::General => None,
        }
    }
}

impl<T: Send + 'static> Worker<T> {
    #[cfg(test)]
    pub fn start(name: String, resource: T, capacity: usize) -> Result<Self> {
        Self::spawn(name, resource, capacity, WorkerKind::General)
    }

    pub fn start_catalog(name: String, resource: T, capacity: usize) -> Result<Self> {
        Self::spawn(name, resource, capacity, WorkerKind::Catalog)
    }

    pub fn start_reader(name: String, resource: T, capacity: usize) -> Result<Self> {
        Self::spawn(name, resource, capacity, WorkerKind::Reader)
    }

    #[cfg(any(feature = "native-storage", test))]
    pub fn start_reader_pool(
        name: String,
        readers: Vec<T>,
        slots_per_reader: usize,
    ) -> Result<Self> {
        use std::sync::Mutex;

        let (sender, receiver) = mpsc::channel::<Job<T>>(slots_per_reader * readers.len());
        let receiver = Arc::new(Mutex::new(receiver));
        let mut pool = Self {
            sender: Some(sender),
            threads: Vec::with_capacity(readers.len()),
            kind: WorkerKind::Reader,
        };
        for (index, mut resource) in readers.into_iter().enumerate() {
            let receiver = Arc::clone(&receiver);
            let thread = thread::Builder::new()
                .name(format!("{name}-{index}"))
                .spawn(move || {
                    loop {
                        // Release the queue lock before executing the job.
                        let job = receiver.lock().expect("reader queue lock").blocking_recv();
                        let Some(job) = job else { break };
                        job(&mut resource);
                    }
                })?;
            pool.threads.push(thread);
        }
        Ok(pool)
    }

    fn spawn(name: String, mut resource: T, capacity: usize, kind: WorkerKind) -> Result<Self> {
        let (sender, mut receiver) = mpsc::channel::<Job<T>>(capacity);
        let thread = thread::Builder::new().name(name).spawn(move || {
            while let Some(job) = receiver.blocking_recv() {
                job(&mut resource);
            }
        })?;

        Ok(Self {
            sender: Some(sender),
            threads: vec![thread],
            kind,
        })
    }

    pub fn capacity(&self) -> usize {
        self.sender().capacity()
    }

    fn sender(&self) -> &mpsc::Sender<Job<T>> {
        self.sender.as_ref().expect("worker is alive")
    }

    pub async fn call<R: Send + 'static>(
        &self,
        work: impl FnOnce(&mut T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.call_with_kind(false, work).await
    }

    pub async fn call_mutation<R: Send + 'static>(
        &self,
        work: impl FnOnce(&mut T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.call_with_kind(true, work).await
    }

    async fn call_with_kind<R: Send + 'static>(
        &self,
        mutation: bool,
        work: impl FnOnce(&mut T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, receive) = oneshot::channel();
        let kind = self.kind;
        let skip_abandoned = kind == WorkerKind::Reader;
        let deadline = RequestDeadline::current();
        let span = if kind == WorkerKind::Reader {
            READER_PERMIT.try_with(Clone::clone).ok().flatten()
        } else {
            None
        };
        if let Some(span) = &span {
            span.mark(PermitStage::WorkerSubmit);
        }
        let timing = READ_TIMING
            .try_with(|state| {
                kind.timing(state)
                    .map(|_| (Arc::clone(state), Instant::now()))
            })
            .ok()
            .flatten();
        let permit = match tokio::time::timeout(QUEUE_WAIT, self.sender().reserve()).await {
            Ok(result) => result.map_err(|_| Error::WorkerStopped)?,
            Err(_) => {
                if let Some(span) = &span {
                    span.mark(PermitStage::WorkerRefused);
                }
                if let Some((state, entered)) = timing
                    && let Some(counters) = kind.timing(&state)
                {
                    counters
                        .queue_ns
                        .fetch_add(entered.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    counters.refusals.fetch_add(1, Ordering::Relaxed);
                }
                return Err(Error::Overloaded);
            }
        };
        let job: Job<T> = Box::new(move |resource| {
            if !skip_abandoned || !send.is_closed() {
                let permitted = deadline.as_ref().map_or(Ok(()), |deadline| {
                    if mutation {
                        deadline.begin_write()
                    } else {
                        deadline.check()
                    }
                });
                if let Err(error) = permitted {
                    let _ = send.send(Err(error));
                    return;
                }
                if let Some(span) = &span {
                    span.mark(PermitStage::WorkerStart);
                }
                let result = if let Some((state, entered)) = timing
                    && let Some(counters) = kind.timing(&state)
                {
                    let started = Instant::now();
                    counters.queue_ns.fetch_add(
                        started.duration_since(entered).as_nanos() as u64,
                        Ordering::Relaxed,
                    );
                    let result = work(resource);
                    counters
                        .service_ns
                        .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    counters.calls.fetch_add(1, Ordering::Relaxed);
                    result
                } else {
                    work(resource)
                };
                if let Some(span) = &span {
                    span.mark(PermitStage::WorkerEnd);
                }
                let _ = send.send(result);
            }
        });
        permit.send(job);
        receive.await.map_err(|_| Error::WorkerStopped)?
    }
}

impl<T> Drop for Worker<T> {
    fn drop(&mut self) {
        drop(self.sender.take());
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn one_pending_native_read_leaves_a_slot_for_another_read() {
        let pool = Worker::start_reader_pool("readers".into(), vec![1, 2], 1).unwrap();
        let first_slot = pool.sender().try_reserve().unwrap();
        let second_slot = pool.sender().try_reserve().unwrap();
        let mut pending = Box::pin(pool.call(|worker| Ok(*worker)));
        std::future::poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;

        let timing = RequestReadTiming::default();
        let saturated = timing.measure(pool.call(|worker| Ok(*worker))).await;
        assert!(matches!(saturated, Err(Error::Overloaded)));
        assert_eq!(timing.refusals(), 1);
        drop((first_slot, second_slot));

        // A paused request holds one grant. A second request can still enter.
        assert_eq!(pool.capacity(), 1);
        assert!(matches!(pool.call(|worker| Ok(*worker)).await, Ok(1 | 2)));
        drop(pending);
        assert_eq!(pool.capacity(), 2);
    }

    #[tokio::test]
    async fn shared_queue_dispatches_while_one_reader_is_busy() {
        let pool = Arc::new(Worker::start_reader_pool("readers".into(), vec![1, 2], 1).unwrap());
        let (started, ready) = oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let first = tokio::spawn({
            let pool = Arc::clone(&pool);
            async move {
                pool.call(move |worker| {
                    started.send(*worker).unwrap();
                    hold.recv().unwrap();
                    Ok(())
                })
                .await
            }
        });
        let active = ready.await.unwrap();
        let second =
            tokio::time::timeout(Duration::from_secs(1), pool.call(|worker| Ok(*worker))).await;
        release.send(()).unwrap();
        first.await.unwrap().unwrap();
        assert_ne!(second.unwrap().unwrap(), active);

        assert_eq!(pool.capacity(), 2);
    }

    #[tokio::test]
    async fn queued_cancelled_reads_release_work_while_catalog_mutations_still_run() {
        for read_only in [false, true] {
            let worker = Arc::new(
                if read_only {
                    Worker::start_reader("cancel-read".into(), 0u32, 1)
                } else {
                    Worker::start("commit-after-disconnect".into(), 0u32, 1)
                }
                .unwrap(),
            );
            let (started, ready) = oneshot::channel();
            let (release, hold) = std::sync::mpsc::channel();
            let first = tokio::spawn({
                let worker = Arc::clone(&worker);
                async move {
                    worker
                        .call(move |_| {
                            started.send(()).unwrap();
                            hold.recv().unwrap();
                            Ok(())
                        })
                        .await
                }
            });
            ready.await.unwrap();
            let abandoned = tokio::spawn({
                let worker = Arc::clone(&worker);
                async move {
                    worker
                        .call(|value| {
                            *value += 1;
                            Ok(())
                        })
                        .await
                }
            });
            tokio::time::timeout(Duration::from_secs(1), async {
                while worker.capacity() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            abandoned.abort();
            assert!(abandoned.await.unwrap_err().is_cancelled());
            release.send(()).unwrap();
            first.await.unwrap().unwrap();
            let value = worker.call(|value| Ok(*value)).await.unwrap();
            assert_eq!(value, u32::from(!read_only));
        }
    }
}
