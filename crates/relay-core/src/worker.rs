use std::thread::{self, JoinHandle};

use tokio::sync::{mpsc, oneshot};

use crate::{Error, Result};

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;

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
        self.sender
            .as_ref()
            .expect("worker is alive")
            .try_send(job)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Overloaded,
                mpsc::error::TrySendError::Closed(_) => Error::WorkerStopped,
            })?;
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
