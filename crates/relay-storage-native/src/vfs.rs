use std::{
    fs::{File, OpenOptions, TryLockError},
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use crate::Result;

/// Platform-aware positioned file interface. Implementations must not reorder
/// a write that has been followed by `sync_all` on the same handle.
pub trait Vfs: Send + Sync {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()>;
    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()>;
    fn sync_all(&self) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
    fn truncate(&self, length: u64) -> io::Result<()>;

    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
}

pub struct FileVfs {
    file: File,
}

impl FileVfs {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        Ok(Self { file })
    }
}

fn positioned_read(
    mut offset: u64,
    mut buffer: &mut [u8],
    mut read: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
) -> io::Result<()> {
    offset
        .checked_add(buffer.len() as u64)
        .ok_or(io::ErrorKind::InvalidInput)?;
    while !buffer.is_empty() {
        let count = match read(buffer, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        offset += count as u64;
        buffer = &mut buffer[count..];
    }
    Ok(())
}

fn positioned_write(
    mut offset: u64,
    mut buffer: &[u8],
    mut write: impl FnMut(&[u8], u64) -> io::Result<usize>,
) -> io::Result<()> {
    offset
        .checked_add(buffer.len() as u64)
        .ok_or(io::ErrorKind::InvalidInput)?;
    while !buffer.is_empty() {
        let count = match write(buffer, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        offset += count as u64;
        buffer = &buffer[count..];
    }
    Ok(())
}

impl Vfs for FileVfs {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        #[cfg(unix)]
        let read = |buffer: &mut [u8], offset| {
            std::os::unix::fs::FileExt::read_at(&self.file, buffer, offset)
        };
        #[cfg(windows)]
        let read = |buffer: &mut [u8], offset| {
            std::os::windows::fs::FileExt::seek_read(&self.file, buffer, offset)
        };
        positioned_read(offset, buffer, read)
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        #[cfg(unix)]
        let write = |buffer: &[u8], offset| {
            std::os::unix::fs::FileExt::write_at(&self.file, buffer, offset)
        };
        #[cfg(windows)]
        let write = |buffer: &[u8], offset| {
            std::os::windows::fs::FileExt::seek_write(&self.file, buffer, offset)
        };
        positioned_write(offset, buffer, write)
    }

    fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.file.set_len(length)
    }
}

/// Test and fault-injection wrapper. It never simulates a successful sync that
/// the underlying backend did not perform; failures are explicit errors or
/// short writes that leave a torn tail.
pub struct FaultVfs {
    inner: Arc<dyn Vfs>,
    writes: AtomicU64,
    syncs: AtomicU64,
    fail_write_after: AtomicU64,
    fail_sync_after: AtomicU64,
    tear_next_write: AtomicBool,
}

impl FaultVfs {
    pub fn new(inner: Arc<dyn Vfs>) -> Self {
        Self {
            inner,
            writes: AtomicU64::new(0),
            syncs: AtomicU64::new(0),
            fail_write_after: AtomicU64::new(u64::MAX),
            fail_sync_after: AtomicU64::new(u64::MAX),
            tear_next_write: AtomicBool::new(false),
        }
    }

    pub fn fail_writes_after(&self, count: u64) {
        self.fail_write_after.store(count, Ordering::SeqCst);
    }

    pub fn fail_syncs_after(&self, count: u64) {
        self.fail_sync_after.store(count, Ordering::SeqCst);
    }

    pub fn tear_next_write(&self) {
        self.tear_next_write.store(true, Ordering::SeqCst);
    }

    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }

    pub fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::SeqCst)
    }
}

impl Vfs for FaultVfs {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.inner.read_at(offset, buffer)
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        let count = self.writes.fetch_add(1, Ordering::SeqCst);
        if count >= self.fail_write_after.load(Ordering::SeqCst) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "injected write failure",
            ));
        }
        if self.tear_next_write.swap(false, Ordering::SeqCst) && !buffer.is_empty() {
            let half = buffer.len() / 2;
            self.inner.write_at(offset, &buffer[..half])?;
            return Ok(());
        }
        self.inner.write_at(offset, buffer)
    }

    fn sync_all(&self) -> io::Result<()> {
        let count = self.syncs.fetch_add(1, Ordering::SeqCst);
        if count >= self.fail_sync_after.load(Ordering::SeqCst) {
            return Err(io::Error::other("injected sync failure"));
        }
        self.inner.sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.inner.truncate(length)
    }
}

impl Vfs for Arc<dyn Vfs> {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        (**self).read_at(offset, buffer)
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        (**self).write_at(offset, buffer)
    }

    fn sync_all(&self) -> io::Result<()> {
        (**self).sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        (**self).len()
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        (**self).truncate(length)
    }
}

pub(crate) fn open_file(path: &Path) -> Result<Arc<dyn Vfs>> {
    Ok(Arc::new(FileVfs::open(path)?))
}

pub(crate) fn open_locked_data(path: &Path) -> Result<Arc<dyn Vfs>> {
    let vfs = FileVfs::open(path)?;
    match vfs.file.try_lock() {
        Ok(()) => Ok(Arc::new(vfs)),
        Err(TryLockError::WouldBlock) => Err(io::Error::from(io::ErrorKind::WouldBlock).into()),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positioned_io_retries_interrupts_and_short_transfers() {
        let mut bytes = [0; 3];
        let mut interrupted = false;
        positioned_read(10, &mut bytes, |out, offset| {
            if !std::mem::replace(&mut interrupted, true) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            out[0] = offset as u8;
            Ok(1)
        })
        .unwrap();
        assert_eq!(bytes, [10, 11, 12]);
        let mut used = Vec::new();
        interrupted = false;
        positioned_write(10, &bytes, |input, offset| {
            if !std::mem::replace(&mut interrupted, true) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            used.push((offset, input[0]));
            Ok(1)
        })
        .unwrap();
        assert_eq!(used, [(10, 10), (11, 11), (12, 12)]);
        assert_eq!(
            positioned_read(0, &mut bytes, |_, _| Ok(0))
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            positioned_write(0, &bytes, |_, _| Ok(0))
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
        assert_eq!(
            positioned_write(u64::MAX, &bytes, |_, _| unreachable!())
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

/// Successful file operations observed at the VFS boundary.
#[derive(Clone, Copy, Debug, Default)]
pub struct FileIoStats {
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub syncs: u64,
    pub sync_ns: u64,
}

#[derive(Default)]
pub(crate) struct FileIoCounters {
    read_bytes: AtomicU64,
    write_bytes: AtomicU64,
    syncs: AtomicU64,
    sync_ns: AtomicU64,
}

impl FileIoCounters {
    pub fn snapshot(&self) -> FileIoStats {
        let order = Ordering::Relaxed;
        FileIoStats {
            read_bytes: self.read_bytes.load(order),
            write_bytes: self.write_bytes.load(order),
            syncs: self.syncs.load(order),
            sync_ns: self.sync_ns.load(order),
        }
    }
}

pub(crate) struct MeteredVfs {
    inner: Arc<dyn Vfs>,
    counters: Arc<FileIoCounters>,
}

impl MeteredVfs {
    pub fn wrap(inner: Arc<dyn Vfs>) -> (Arc<dyn Vfs>, Arc<FileIoCounters>) {
        let counters = Arc::new(FileIoCounters::default());
        (
            Arc::new(Self {
                inner,
                counters: counters.clone(),
            }),
            counters,
        )
    }
}

impl Vfs for MeteredVfs {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.inner.read_at(offset, buffer)?;
        self.counters
            .read_bytes
            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        self.inner.write_at(offset, buffer)?;
        self.counters
            .write_bytes
            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        let started = std::time::Instant::now();
        self.inner.sync_all()?;
        self.counters.syncs.fetch_add(1, Ordering::Relaxed);
        self.counters
            .sync_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.inner.truncate(length)
    }
}
