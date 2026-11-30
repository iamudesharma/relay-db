use std::{
    fs::OpenOptions,
    ops::Bound,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

use anyhow::Result;
use redb::{BackendError, StorageBackend, backends::FileBackend};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default)]
pub struct Counters {
    pub fail_writes: AtomicBool,
    pub sync_calls: AtomicU64,
    pub sync_ns: AtomicU64,
    pub bytes_written: AtomicU64,
    pub bytes_read: AtomicU64,
    pub resizes: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct Io {
    pub sync_calls: u64,
    pub sync_ns: u64,
    pub bytes_written: u64,
    pub bytes_read: u64,
    pub resizes: u64,
}

impl Counters {
    pub fn snapshot(&self) -> Io {
        Io {
            sync_calls: self.sync_calls.load(Relaxed),
            sync_ns: self.sync_ns.load(Relaxed),
            bytes_written: self.bytes_written.load(Relaxed),
            bytes_read: self.bytes_read.load(Relaxed),
            resizes: self.resizes.load(Relaxed),
        }
    }
}

impl Io {
    pub fn since(self, baseline: Io) -> Io {
        Io {
            sync_calls: self.sync_calls - baseline.sync_calls,
            sync_ns: self.sync_ns - baseline.sync_ns,
            bytes_written: self.bytes_written - baseline.bytes_written,
            bytes_read: self.bytes_read - baseline.bytes_read,
            resizes: self.resizes - baseline.resizes,
        }
    }
}

#[derive(Debug)]
pub struct MeasuredFile {
    file: FileBackend,
    counters: Arc<Counters>,
}

impl MeasuredFile {
    pub fn create(path: &Path) -> Result<(Self, Arc<Counters>)> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        let counters = Arc::new(Counters::default());
        Ok((
            Self {
                file: FileBackend::new(file),
                counters: counters.clone(),
            },
            counters,
        ))
    }
}

impl StorageBackend for MeasuredFile {
    fn len(&self) -> Result<u64, BackendError> {
        self.file.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.file.read(offset, out)?;
        self.counters
            .bytes_read
            .fetch_add(out.len() as u64, Relaxed);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.file.set_len(len)?;
        self.counters.resizes.fetch_add(1, Relaxed);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        let began = Instant::now();
        let result = self.file.sync_data();
        self.counters.sync_calls.fetch_add(1, Relaxed);
        self.counters
            .sync_ns
            .fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
        result
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        if self.counters.fail_writes.load(Relaxed) {
            return Err(BackendError::Io(std::io::Error::from(
                std::io::ErrorKind::StorageFull,
            )));
        }
        self.file.write(offset, data)?;
        self.counters
            .bytes_written
            .fetch_add(data.len() as u64, Relaxed);
        Ok(())
    }

    fn close(&self) -> Result<(), BackendError> {
        self.file.close()
    }
    fn try_lock_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<bool, BackendError> {
        self.file.try_lock_range(a, b)
    }
    fn try_lock_shared_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<bool, BackendError> {
        self.file.try_lock_shared_range(a, b)
    }
    fn lock_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_range(a, b)
    }
    fn lock_shared_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_shared_range(a, b)
    }
    fn unlock_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<(), BackendError> {
        self.file.unlock_range(a, b)
    }
    fn query_lock_range(&self, a: Bound<u64>, b: Bound<u64>) -> Result<bool, BackendError> {
        self.file.query_lock_range(a, b)
    }
}
