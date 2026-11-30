use std::{
    fs::File,
    ops::Deref,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::Serialize;
use tokio::sync::{OwnedRwLockReadGuard, Semaphore, watch};

use crate::{Error, Options, Result, ShardId, WriteQueueMetrics, database::Shard};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardState {
    Unloaded,
    Loading,
    Active,
    Draining,
    Closing,
    Failed,
}

struct State {
    status: ShardState,
    workers: Option<Arc<Shard>>,
    in_use: usize,
    last_used: Instant,
    failure: Option<String>,
    previous_metrics: WriteQueueMetrics,
}

pub(crate) struct Slot {
    pub id: ShardId,
    options: Arc<Options>,
    write_bytes: Arc<Semaphore>,
    bulk_bytes: Arc<Semaphore>,
    voice_bytes: Arc<Semaphore>,
    file_lock: Arc<File>,
    state: Mutex<State>,
    wake: watch::Sender<()>,
    pub changes: watch::Sender<()>,
}

impl Slot {
    pub fn new(
        id: ShardId,
        options: Arc<Options>,
        write_bytes: Arc<Semaphore>,
        bulk_bytes: Arc<Semaphore>,
        voice_bytes: Arc<Semaphore>,
        file_lock: Arc<File>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            options,
            write_bytes,
            bulk_bytes,
            voice_bytes,
            file_lock,
            state: Mutex::new(State {
                status: ShardState::Unloaded,
                workers: None,
                in_use: 0,
                last_used: Instant::now(),
                failure: None,
                previous_metrics: WriteQueueMetrics::default(),
            }),
            wake: watch::channel(()).0,
            changes: watch::channel(()).0,
        })
    }

    pub fn status(&self) -> (ShardState, usize) {
        let state = self.state.lock().expect("shard lifecycle mutex poisoned");
        (state.status, state.in_use)
    }

    pub fn metrics(&self) -> WriteQueueMetrics {
        let state = self.state.lock().expect("shard lifecycle mutex poisoned");
        let mut metrics = state
            .workers
            .as_ref()
            .map_or_else(WriteQueueMetrics::default, |runtime| runtime.metrics());
        metrics.add_previous(&state.previous_metrics);
        metrics
    }

    pub async fn lease(self: &Arc<Self>, admission: OwnedRwLockReadGuard<()>) -> Result<Lease> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let start_loading = {
                let mut state = self.state.lock().expect("shard lifecycle mutex poisoned");
                match state.status {
                    ShardState::Active => {
                        let runtime = state
                            .workers
                            .as_ref()
                            .expect("active shard has workers")
                            .clone();
                        state.in_use += 1;
                        state.last_used = Instant::now();
                        return Ok(Lease {
                            runtime: Some(runtime),
                            slot: self.clone(),
                            _admission: admission,
                        });
                    }
                    ShardState::Unloaded => {
                        state.status = ShardState::Loading;
                        true
                    }
                    ShardState::Loading => false,
                    ShardState::Draining | ShardState::Closing => {
                        return Err(Error::ShardUnavailable);
                    }
                    ShardState::Failed => {
                        return Err(Error::Layout(state.failure.clone().unwrap_or_default()));
                    }
                }
            };
            if start_loading {
                let slot = self.clone();
                tokio::task::spawn_blocking(move || {
                    let result = Shard::open(
                        &slot.options,
                        slot.id,
                        slot.write_bytes.clone(),
                        slot.bulk_bytes.clone(),
                        slot.voice_bytes.clone(),
                        slot.file_lock.clone(),
                    );
                    let mut state = slot.state.lock().expect("shard lifecycle mutex poisoned");
                    match result {
                        Ok(runtime) => {
                            state.workers = Some(Arc::new(runtime));
                            state.status = ShardState::Active;
                            state.last_used = Instant::now();
                        }
                        Err(error) => {
                            state.status = ShardState::Failed;
                            state.failure = Some(error.to_string());
                        }
                    }
                    slot.wake.send_replace(());
                });
            }
            let mut changes = self.wake.subscribe();
            // Close the window between publishing the load request and
            // subscribing to the wake channel.
            {
                let mut state = self.state.lock().expect("shard lifecycle mutex poisoned");
                if state.status == ShardState::Active {
                    let runtime = state
                        .workers
                        .as_ref()
                        .expect("active shard has workers")
                        .clone();
                    state.in_use += 1;
                    state.last_used = Instant::now();
                    return Ok(Lease {
                        runtime: Some(runtime),
                        slot: self.clone(),
                        _admission: admission,
                    });
                }
            }
            tokio::time::timeout_at(deadline, changes.changed())
                .await
                .map_err(|_| Error::ShardUnavailable)?
                .map_err(|_| Error::WorkerStopped)?;
        }
    }

    pub async fn unload(
        self: &Arc<Self>,
        idle: Option<Duration>,
        timeout: Duration,
    ) -> Result<bool> {
        let slot = self.clone();
        // The operation continues to a terminal state if its caller is cancelled.
        let task = tokio::spawn(async move { slot.unload_task(idle, timeout).await });
        tokio::time::timeout(timeout + Duration::from_millis(100), task)
            .await
            .map_err(|_| Error::DrainTimeout)?
            .map_err(|_| Error::WorkerStopped)?
    }

    async fn unload_task(
        self: Arc<Self>,
        idle: Option<Duration>,
        timeout: Duration,
    ) -> Result<bool> {
        let mut changes = self.wake.subscribe();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let mut state = self.state.lock().expect("shard lifecycle mutex poisoned");
                match state.status {
                    ShardState::Unloaded => return Ok(false),
                    ShardState::Failed if idle.is_none() => {
                        state.status = ShardState::Unloaded;
                        state.failure = None;
                        return Ok(false);
                    }
                    ShardState::Active => {
                        if idle
                            .is_some_and(|ttl| state.in_use != 0 || state.last_used.elapsed() < ttl)
                        {
                            return Ok(false);
                        }
                        state.status = ShardState::Draining;
                        break;
                    }
                    ShardState::Loading | ShardState::Closing | ShardState::Draining
                        if idle.is_none() => {}
                    _ => return Ok(false),
                }
            }
            tokio::time::timeout_at(deadline, changes.changed())
                .await
                .map_err(|_| Error::DrainTimeout)?
                .map_err(|_| Error::WorkerStopped)?;
        }
        let runtime = loop {
            {
                let mut state = self.state.lock().expect("shard lifecycle mutex poisoned");
                if state.in_use == 0 {
                    state.status = ShardState::Closing;
                    break state.workers.take();
                }
            }
            if tokio::time::timeout_at(deadline, changes.changed())
                .await
                .is_err()
            {
                self.state
                    .lock()
                    .expect("shard lifecycle mutex poisoned")
                    .status = ShardState::Active;
                self.wake.send_replace(());
                return Err(Error::DrainTimeout);
            }
        };
        let slot = self.clone();
        tokio::task::spawn_blocking(move || {
            let runtime = runtime.expect("an active shard owns workers");
            let workers = Arc::into_inner(runtime).expect("all shard leases drained");
            let metrics = workers.shutdown();
            let mut state = slot.state.lock().expect("shard lifecycle mutex poisoned");
            state.previous_metrics.add_previous(&metrics);
            state.status = ShardState::Unloaded;
            state.last_used = Instant::now();
            slot.wake.send_replace(());
        })
        .await
        .map_err(|_| Error::WorkerStopped)?;
        Ok(true)
    }
}

pub(crate) struct Lease {
    runtime: Option<Arc<Shard>>,
    slot: Arc<Slot>,
    _admission: OwnedRwLockReadGuard<()>,
}

impl Deref for Lease {
    type Target = Shard;
    fn deref(&self) -> &Shard {
        self.runtime.as_ref().expect("lease has a runtime")
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        drop(self.runtime.take());
        let mut state = self
            .slot
            .state
            .lock()
            .expect("shard lifecycle mutex poisoned");
        state.in_use -= 1;
        state.last_used = Instant::now();
        // Only a drain waiter needs a wake-up; the steady-state path does not
        // broadcast to every lease at the end of each request.
        let draining = state.status != ShardState::Active;
        drop(state);
        if draining {
            self.slot.wake.send_replace(());
        }
    }
}
