use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;

use crate::{Error, Result};

const CANCELLED: u8 = 1;
const WRITE_STARTED: u8 = 2;

tokio::task_local! {
    static REQUEST: RequestDeadline;
}

#[derive(Clone)]
pub(crate) struct RequestDeadline {
    expires_at: Instant,
    state: Arc<AtomicU8>,
}

struct CancelOnDrop(RequestDeadline);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Run a request with a deadline shared by its storage workers. Queued work can
/// expire before execution. A write already admitted to storage may finish after
/// the response deadline, so its outcome is reported separately.
pub async fn with_request_deadline<T>(
    time: Duration,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let expires_at = Instant::now()
        .checked_add(time)
        .ok_or(Error::Invalid("request deadline is too large"))?;
    let state = RequestDeadline {
        expires_at,
        state: Arc::new(AtomicU8::new(0)),
    };
    let _cancel = CancelOnDrop(state.clone());
    state.check()?;
    match tokio::time::timeout_at(expires_at, REQUEST.scope(state.clone(), work)).await {
        Ok(result) => result,
        Err(_) => Err(state.cancel()),
    }
}

impl RequestDeadline {
    pub(crate) fn current() -> Option<Self> {
        REQUEST.try_with(Clone::clone).ok()
    }

    #[cfg(feature = "sqlite-backend")]
    pub(crate) fn remaining(&self) -> Duration {
        self.expires_at.saturating_duration_since(Instant::now())
    }

    fn expired(&self) -> bool {
        self.state.load(Ordering::Acquire) & CANCELLED != 0 || Instant::now() >= self.expires_at
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.expired() {
            Err(self.cancel())
        } else {
            Ok(())
        }
    }

    pub(crate) fn begin_write(&self) -> Result<()> {
        self.state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & CANCELLED == 0 && Instant::now() < self.expires_at)
                    .then_some(state | WRITE_STARTED)
            })
            .map(|_| ())
            .map_err(|_| self.cancel())
    }

    fn cancel(&self) -> Error {
        Self::timeout(self.state.fetch_or(CANCELLED, Ordering::AcqRel))
    }

    fn timeout(state: u8) -> Error {
        if state & WRITE_STARTED == 0 {
            Error::DeadlineExceeded
        } else {
            Error::WriteOutcomeUnknown
        }
    }
}
