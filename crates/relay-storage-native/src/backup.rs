//! Portable, snapshot-consistent logical archives for one native shard.
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

use crate::{
    CommitOptions, Config, Engine, Error, MAX_VALUE_BYTES, MemoryClass, PAGE_SIZE, Result,
    Snapshot, WriteBatch, crc::CRC32C,
};

const MAGIC: &[u8; 8] = b"RLDBBK01";
const END: u32 = u32::MAX;
const BATCH_ROWS: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackupInfo {
    pub source_sequence: u64,
    pub records: u64,
    pub checksum: u32,
}

impl Engine {
    /// Archive one committed snapshot in sorted key order. The destination must be new.
    pub fn backup_to(&self, path: impl AsRef<Path>) -> Result<BackupInfo> {
        let path = path.as_ref();
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let info = write_archive(&self.snapshot(), file)?;
        if verify_backup(path)? != info {
            return Err(Error::Corrupt("archive verification changed"));
        }
        sync_parent(path)?;
        Ok(info)
    }

    /// Restore a verified archive to a fresh, independently owned shard file.
    /// Publishes the checkpointed data file only after the complete stream verifies.
    pub fn restore_new(archive: impl AsRef<Path>, path: impl AsRef<Path>) -> Result<BackupInfo> {
        Self::restore_new_with_config(archive, path, Config::default())
    }

    /// Restore while charging the staging shard against the supplied storage budget.
    pub fn restore_new_with_config(
        archive: impl AsRef<Path>,
        path: impl AsRef<Path>,
        config: Config,
    ) -> Result<BackupInfo> {
        let archive = archive.as_ref();
        let path = path.as_ref();
        let mut wal = path.as_os_str().to_os_string();
        wal.push("-wal");
        if path.symlink_metadata().is_ok() || Path::new(&wal).symlink_metadata().is_ok() {
            return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
        }
        let staging = Staging::create(path)?;
        let staged = staging.0.join("data");
        let engine = Engine::open_with_config(&staged, config)?;
        let restored = engine.restore_private_archive(archive)?;
        drop(engine);
        // A same-directory hard link publishes without replacing an existing destination.
        if Path::new(&wal).symlink_metadata().is_ok() {
            return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
        }
        fs::hard_link(&staged, path)?;
        sync_parent(path)?;
        Ok(restored)
    }

    /// Populate a privately owned empty staging engine before it is published.
    pub(crate) fn restore_private_archive(&self, archive: &Path) -> Result<BackupInfo> {
        if self.sequence() != 0 {
            return Err(Error::Unsupported(
                "archive restore requires an empty shard",
            ));
        }
        let _record =
            self.reserve_memory_class(MemoryClass::Recovery, MAX_VALUE_BYTES + 2 * PAGE_SIZE)?;
        let expected = verify_backup(archive)?;
        let mut batch = WriteBatch::new();
        let mut staged = self.reserve_memory_class(MemoryClass::Recovery, 0)?;
        let restored = parse_archive(archive, |key, value| {
            if let Some(reservation) = &mut staged {
                reservation.grow(key.capacity() + value.capacity() + 128)?;
            }
            batch.put(key, value);
            if batch.len() == BATCH_ROWS {
                self.commit(std::mem::take(&mut batch), CommitOptions::default())?;
                staged = self.reserve_memory_class(MemoryClass::Recovery, 0)?;
            }
            Ok(())
        })?;
        if restored != expected {
            return Err(Error::Corrupt("archive changed during restore"));
        }
        if !batch.is_empty() {
            self.commit(batch, CommitOptions::default())?;
        }
        drop(staged);
        self.checkpoint()?;
        Ok(restored)
    }
}

pub fn verify_backup(path: impl AsRef<Path>) -> Result<BackupInfo> {
    parse_archive(path.as_ref(), |_, _| Ok(()))
}

fn write_archive(snapshot: &Snapshot, file: File) -> Result<BackupInfo> {
    let mut out = BufWriter::new(file);
    let mut digest = CRC32C.digest();
    let mut append = |bytes: &[u8]| -> Result<()> {
        digest.update(bytes);
        out.write_all(bytes)?;
        Ok(())
    };
    append(MAGIC)?;
    let sequence = snapshot.sequence();
    append(&sequence.to_le_bytes())?;
    let mut bound = None::<Vec<u8>>;
    let mut records = 0_u64;
    loop {
        let (rows, _charge) = snapshot.range_charged(bound.as_deref(), None, BATCH_ROWS)?;
        if rows.is_empty() {
            break;
        }
        for (mut key, value) in rows {
            append(&(key.len() as u32).to_le_bytes())?;
            append(&(value.len() as u32).to_le_bytes())?;
            append(&key)?;
            append(&value)?;
            records += 1;
            key.push(0);
            bound = Some(key);
        }
    }
    append(&END.to_le_bytes())?;
    append(&records.to_le_bytes())?;
    let checksum = digest.finalize();
    out.write_all(&checksum.to_le_bytes())?;
    out.flush()?;
    out.get_ref().sync_all()?;
    Ok(BackupInfo {
        source_sequence: sequence,
        records,
        checksum,
    })
}

fn parse_archive(
    path: &Path,
    mut visit: impl FnMut(Vec<u8>, Vec<u8>) -> Result<()>,
) -> Result<BackupInfo> {
    let mut file = BufReader::new(File::open(path)?);
    let mut digest = CRC32C.digest();
    let mut read = |bytes: &mut [u8]| -> Result<()> {
        file.read_exact(bytes)?;
        digest.update(bytes);
        Ok(())
    };
    let mut header = [0; 8];
    read(&mut header)?;
    if &header != MAGIC {
        return Err(Error::Corrupt("invalid archive magic or version"));
    }
    read(&mut header)?;
    let sequence = u64::from_le_bytes(header);
    let mut records = 0_u64;
    let mut last = None::<Vec<u8>>;
    loop {
        let mut length = [0; 4];
        read(&mut length)?;
        let key_len = u32::from_le_bytes(length);
        if key_len == END {
            break;
        }
        read(&mut length)?;
        let val_len = u32::from_le_bytes(length) as usize;
        if key_len as usize > PAGE_SIZE || val_len > MAX_VALUE_BYTES {
            return Err(Error::Corrupt("invalid archive record length"));
        }
        let mut key = vec![0; key_len as usize];
        let mut value = vec![0; val_len];
        read(&mut key)?;
        read(&mut value)?;
        if last.as_ref().is_some_and(|last| last >= &key) {
            return Err(Error::Corrupt("archive keys are out of order"));
        }
        last = Some(key.clone());
        visit(key, value)?;
        records += 1;
    }
    read(&mut header)?;
    let checksum = digest.finalize();
    let mut expected = [0; 4];
    file.read_exact(&mut expected)?;
    if u64::from_le_bytes(header) != records
        || u32::from_le_bytes(expected) != checksum
        || file.read(&mut expected[..1])? != 0
    {
        return Err(Error::Corrupt("invalid archive footer"));
    }
    Ok(BackupInfo {
        source_sequence: sequence,
        records,
        checksum,
    })
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub(crate) fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(parent(path))?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

struct Staging(PathBuf);

impl Staging {
    fn create(path: &Path) -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let dir = parent(path).join(format!(
                ".relay-restore-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            match fs::create_dir(&dir) {
                Ok(()) => return Ok(Self(dir)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
