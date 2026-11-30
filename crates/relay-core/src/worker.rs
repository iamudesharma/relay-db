use std::{
    thread::{self, JoinHandle},
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};

use crate::{Error, Result};

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;

/// How long an operation may wait for a worker slot before the queue reports
/// overload. This absorbs short bursts while keeping admission bounded.
const QUEUE_WAIT: Duration = Duration::from_millis(10);

pub(crate) struct Worker<T> {
    sender: Option<mpsc::Sender<Job<T>>>,
    thread: Option<JoinHandle<()>>,
}

impl<T: Send + 'static> Worker<T> {
    pub fn start(name: String, mut resource: T, capacity: usize) -> Result<Self> {
        let (sender, mut receiver) = mpsc::channel::<Job<T>>(capacity);
        let thread = thread::Builder::new().name(name).spawn(move || {
            while let Some(job) = receiver.blocking_recv() {
                job(&mut resource);
            }
        })?;

        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    pub fn capacity(&self) -> usize {
        self.sender.as_ref().expect("worker is alive").capacity()
    }

    pub async fn call<R: Send + 'static>(
        &self,
        work: impl FnOnce(&mut T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, receive) = oneshot::channel();
        let job: Job<T> = Box::new(move |resource| {
            let _ = send.send(work(resource));
        });
        let sender = self.sender.as_ref().expect("worker is alive");
        let permit = tokio::time::timeout(QUEUE_WAIT, sender.reserve())
            .await
            .map_err(|_| Error::Overloaded)?
            .map_err(|_| Error::WorkerStopped)?;
        permit.send(job);
        receive.await.map_err(|_| Error::WorkerStopped)?
    }
}

impl<T> Drop for Worker<T> {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
