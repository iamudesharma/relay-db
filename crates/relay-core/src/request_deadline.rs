use std::{
    future::Future,
    sync::{Arc, atomic::AtomicU8},
    time::Duration,
};

use tokio::time::Instant;

use crate::{Error, Result};

mod gate;

impl From<gate::Timeout> for Error {
    fn from(timeout: gate::Timeout) -> Self {
        match timeout {
            gate::Timeout::BeforeWrite => Self::DeadlineExceeded,
            gate::Timeout::AfterWrite => Self::WriteOutcomeUnknown,
        }
    }
}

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

/// Narrow the current clock while preserving the request's write-admission state.
#[cfg(feature = "agent-context-checkpoints")]
pub(crate) async fn with_shorter_request_deadline<T>(
    expires_at: Instant,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let Some(mut state) = RequestDeadline::current() else {
        return with_request_deadline(expires_at.saturating_duration_since(Instant::now()), work)
            .await;
    };
    state.expires_at = state.expires_at.min(expires_at);
    state.check()?;
    match tokio::time::timeout_at(state.expires_at, REQUEST.scope(state.clone(), work)).await {
        Ok(result) => result,
        Err(_) => Err(state.cancel()),
    }
}

#[cfg(all(test, feature = "agent-context-checkpoints"))]
#[tokio::test]
async fn narrowed_deadline_keeps_admission_classification_and_parent_alive_on_success() {
    let result = with_request_deadline(Duration::from_secs(5), async {
        let parent = RequestDeadline::current().unwrap();
        let expires_at = parent.expires_at - Duration::from_secs(1);
        with_shorter_request_deadline(expires_at, async {
            let nested = RequestDeadline::current().unwrap();
            assert_eq!(nested.expires_at, expires_at);
            assert!(Arc::ptr_eq(&parent.state, &nested.state));
            nested.begin_write()
        })
        .await?;
        parent.check()?;
        with_shorter_request_deadline(Instant::now(), std::future::pending::<Result<()>>()).await
    })
    .await;
    assert!(matches!(result, Err(Error::WriteOutcomeUnknown)));
}

impl RequestDeadline {
    pub(crate) fn current() -> Option<Self> {
        REQUEST.try_with(Clone::clone).ok()
    }

    #[cfg(feature = "sqlite-backend")]
    pub(crate) fn remaining(&self) -> Duration {
        self.expires_at.saturating_duration_since(Instant::now())
    }

    pub(crate) fn check(&self) -> Result<()> {
        gate::check(&*self.state, || Instant::now() < self.expires_at).map_err(Error::from)
    }

    pub(crate) fn begin_write(&self) -> Result<()> {
        gate::begin_write(&*self.state, || Instant::now() < self.expires_at).map_err(Error::from)
    }

    fn cancel(&self) -> Error {
        gate::cancel(&*self.state).into()
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use super::*;

    fn deadline(expired: bool) -> RequestDeadline {
        let now = Instant::now();
        RequestDeadline {
            expires_at: if expired {
                now
            } else {
                now + Duration::from_secs(60)
            },
            state: Arc::new(AtomicU8::new(0)),
        }
    }

    #[test]
    fn admission_and_cancellation_agree_on_whether_any_worker_entered() {
        for workers in 1..=4 {
            for expired in [false, true] {
                for _ in 0..8 {
                    let deadline = deadline(expired);
                    let start = Barrier::new(workers + 1);
                    let (cancel, admitted) = thread::scope(|scope| {
                        let joins: Vec<_> = (0..workers)
                            .map(|_| {
                                scope.spawn(|| {
                                    start.wait();
                                    deadline.begin_write()
                                })
                            })
                            .collect();
                        start.wait();
                        let cancel = deadline.cancel();
                        let admitted = joins
                            .into_iter()
                            .map(|worker| worker.join().unwrap())
                            .filter(Result::is_ok)
                            .count();
                        (cancel, admitted)
                    });
                    assert_eq!(admitted > 0, matches!(cancel, Error::WriteOutcomeUnknown));
                    if expired {
                        assert_eq!(admitted, 0);
                    }
                    let refused = deadline.begin_write().unwrap_err();
                    assert_eq!(
                        std::mem::discriminant(&refused),
                        std::mem::discriminant(&cancel)
                    );
                }
            }
        }
    }
}
