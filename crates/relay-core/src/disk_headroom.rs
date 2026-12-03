//! Opt-in growth admission. The live filesystem and the engine still own
//! storage-full detection and durability.
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use crate::{Error, Result};

pub(crate) fn storage_full(error: Error) -> Error {
    match error {
        Error::Io(source)
            if matches!(
                source.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            ) =>
        {
            Error::StorageFull
        }
        error => error,
    }
}

pub(crate) struct Headroom {
    root: PathBuf,
    floor: u64,
    wal_segment_bytes: u64,
    pending: Mutex<BTreeMap<u64, u64>>,
}

#[derive(Clone, Copy)]
struct Destination {
    volume: u64,
    available: u64,
    bytes: u64,
}

impl Destination {
    fn probe(path: &Path, bytes: u64) -> Result<Self> {
        // Darwin volumes can share an APFS space pool. Other platforms
        // without a reliable identity retain the conservative common ledger.
        #[cfg(target_os = "linux")]
        let volume = {
            use std::os::unix::fs::MetadataExt;
            fs::metadata(path)?.dev()
        };
        #[cfg(not(target_os = "linux"))]
        let volume = 0;
        Ok(Self {
            volume,
            available: fs2::available_space(path)?,
            bytes,
        })
    }
}

impl Headroom {
    pub(crate) fn new(root: PathBuf, floor: u64, wal_segment_bytes: u64) -> Option<Arc<Self>> {
        (floor != 0).then(|| {
            Arc::new(Self {
                root,
                floor,
                wal_segment_bytes,
                pending: Mutex::new(BTreeMap::new()),
            })
        })
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Reservation> {
        self.reserve_at(&self.root, bytes)
    }

    pub(crate) fn reserve_at(self: &Arc<Self>, path: &Path, bytes: u64) -> Result<Reservation> {
        self.reserve_on(path, bytes, None)
    }

    fn reserve_on(
        self: &Arc<Self>,
        path: &Path,
        bytes: u64,
        shared_wal: Option<(&Path, u64)>,
    ) -> Result<Reservation> {
        let mut pending = self.pending.lock().expect("disk estimates");
        let primary = Destination::probe(path, bytes)?;
        let wal = shared_wal
            .map(|(path, bytes)| Destination::probe(path, bytes))
            .transpose()?;
        Self::admit(self, &mut pending, primary, wal)
    }

    fn admit(
        self: &Arc<Self>,
        pending: &mut BTreeMap<u64, u64>,
        mut primary: Destination,
        mut extra: Option<Destination>,
    ) -> Result<Reservation> {
        if let Some(other) = extra.filter(|other| other.volume == primary.volume) {
            primary.available = primary.available.min(other.available);
            // A shared WAL envelope already includes the write's conservative
            // base estimate. Charge it once on a shared volume.
            primary.bytes = primary.bytes.max(other.bytes);
            extra = None;
        }
        let volumes = [Some(primary), extra];
        for destination in volumes.into_iter().flatten() {
            let current = pending.get(&destination.volume).copied().unwrap_or(0);
            let required = self
                .floor
                .checked_add(current)
                .and_then(|bytes| bytes.checked_add(destination.bytes))
                .ok_or(Error::StorageFull)?;
            if destination.available < required {
                return Err(Error::StorageFull);
            }
        }
        for destination in volumes.into_iter().flatten() {
            if destination.bytes != 0 {
                *pending.entry(destination.volume).or_default() += destination.bytes;
            }
        }
        Ok(Reservation {
            budget: self.clone(),
            volumes,
        })
    }

    pub(crate) fn derived(self: &Arc<Self>, bytes: u64) -> Result<Reservation> {
        match crate::derived_vector_files::directory(&self.root)? {
            Some(path) => self.reserve_at(&path, bytes),
            None => self.reserve(bytes),
        }
    }

    pub(crate) fn backup(self: &Arc<Self>, destination: &Path) -> Result<Reservation> {
        // The gate has drained writers. Include the retained data and WAL,
        // then allow room for archive framing and destination metadata.
        let mut live = 0u64;
        for entry in [
            "catalog.db",
            "catalog.db-wal",
            crate::catalog::CATALOG_NATIVE_FILE,
            "catalog.native-wal",
            "shards",
            "durability",
        ] {
            live = live.saturating_add(tree_bytes(&self.root.join(entry))?);
        }
        let estimate = live.saturating_mul(2).saturating_add(1 << 20);
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        self.reserve_at(parent, estimate)
    }
}

pub(crate) struct Reservation {
    budget: Arc<Headroom>,
    volumes: [Option<Destination>; 2],
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut pending = self.budget.pending.lock().expect("disk estimates");
        for destination in self
            .volumes
            .into_iter()
            .flatten()
            .filter(|entry| entry.bytes != 0)
        {
            let remaining = pending
                .get_mut(&destination.volume)
                .expect("reserved volume");
            *remaining -= destination.bytes;
            if *remaining == 0 {
                pending.remove(&destination.volume);
            }
        }
    }
}

pub(crate) struct WriteGrowth {
    headroom: Arc<Headroom>,
    shard: PathBuf,
    bytes: u64,
}

impl WriteGrowth {
    pub(crate) fn new(
        headroom: Option<&Arc<Headroom>>,
        id: crate::ShardId,
        bytes: usize,
        rows: usize,
    ) -> Option<Self> {
        headroom.map(|headroom| Self {
            headroom: headroom.clone(),
            shard: crate::catalog::shard_path(&headroom.root, id)
                .parent()
                .expect("shard directory")
                .to_owned(),
            // Primary data, historical outbox, index pages and WAL can all
            // grow for one write. This estimate is independent of sync mode.
            bytes: 65536u64
                .saturating_add((bytes as u64).saturating_mul(8))
                .saturating_add((rows as u64).saturating_mul(128 << 10)),
        })
    }

    pub(crate) fn reserve(&self) -> Result<Reservation> {
        let wal =
            (self.headroom.wal_segment_bytes != 0).then(|| self.headroom.root.join("durability"));
        self.headroom.reserve_on(
            &self.shard,
            self.bytes,
            wal.as_deref().map(|path| {
                (
                    path,
                    self.bytes.saturating_add(self.headroom.wal_segment_bytes),
                )
            }),
        )
    }
}

// Backup/relocation traversal has a hard path and stack budget.
pub(crate) fn tree_bytes(path: &Path) -> Result<u64> {
    fn visit(path: &Path, remaining: &mut usize, depth: u8) -> Result<u64> {
        *remaining = remaining.checked_sub(1).ok_or(Error::Overloaded)?;
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error.into()),
        };
        if meta.is_file() {
            return Ok(meta.len());
        }
        if !meta.is_dir() || depth == 0 {
            return Err(Error::Layout(
                "invalid data inventory for disk admission".into(),
            ));
        }
        let mut bytes = 0u64;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            bytes = bytes.saturating_add(visit(&entry.path(), remaining, depth - 1)?);
        }
        Ok(bytes)
    }
    visit(path, &mut 16_384, 8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_budget_includes_the_native_catalog_wal_and_releases_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(root.join(crate::catalog::CATALOG_NATIVE_FILE), [0; 79]).unwrap();
        fs::write(root.join("catalog.native-wal"), [0; 151]).unwrap();
        let budget = Headroom::new(root.to_owned(), 1, 0).unwrap();
        let reservation = budget.backup(&root.join("archive")).unwrap();
        let bytes = reservation.volumes[0].unwrap().bytes;
        assert_eq!(bytes, (1 << 20) + 2 * (79 + 151));
        assert_eq!(
            budget
                .pending
                .lock()
                .unwrap()
                .values()
                .copied()
                .sum::<u64>(),
            bytes
        );
        drop(reservation);
        assert!(budget.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn volume_reservation_is_atomic_and_releases_all_charges() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Headroom::new(dir.path().to_owned(), 100, 0).unwrap();
        let destination = |volume, available, bytes| Destination {
            volume,
            available,
            bytes,
        };
        let reserve =
            |primary, extra| budget.admit(&mut budget.pending.lock().unwrap(), primary, extra);
        let initial = reserve(destination(11, 160, 40), None).unwrap();
        assert!(matches!(
            reserve(destination(12, 160, 50), Some(destination(11, 160, 21))),
            Err(Error::StorageFull)
        ));
        assert_eq!(*budget.pending.lock().unwrap(), BTreeMap::from([(11, 40)]));
        let concurrent = reserve(destination(12, 160, 50), Some(destination(11, 160, 20))).unwrap();
        assert_eq!(
            *budget.pending.lock().unwrap(),
            BTreeMap::from([(11, 60), (12, 50)])
        );
        drop(initial);
        drop(concurrent);
        let overlapping =
            reserve(destination(11, 180, 40), Some(destination(11, 160, 60))).unwrap();
        assert_eq!(*budget.pending.lock().unwrap(), BTreeMap::from([(11, 60)]));
        drop(overlapping);
        assert!(budget.pending.lock().unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn isolated_linux_mounts_report_and_recover_from_real_enospc() {
        use std::io::Write;

        let (Ok(primary), Ok(secondary)) = (
            std::env::var("RELAYDB_TEST_HEADROOM_MOUNT_A"),
            std::env::var("RELAYDB_TEST_HEADROOM_MOUNT_B"),
        ) else {
            return;
        };
        let primary = Path::new(&primary);
        let secondary = Path::new(&secondary);
        let a = Destination::probe(primary, 0).unwrap();
        let b = Destination::probe(secondary, 0).unwrap();
        let capacity = fs2::total_space(secondary).unwrap();
        assert_ne!(a.volume, b.volume);
        assert!((1 << 20..=16 << 20).contains(&capacity));
        let budget = Headroom::new(primary.to_owned(), 65_536, 0).unwrap();
        let first = budget.reserve(a.available - 65_536).unwrap();
        assert!(matches!(budget.reserve(1), Err(Error::StorageFull)));
        drop(budget.reserve_at(secondary, 65_536).unwrap());

        let mut file = tempfile::NamedTempFile::new_in(secondary).unwrap();
        let failure = (0..=(capacity / 4096)).find_map(|_| file.write_all(&[0xab; 4096]).err());
        assert!(matches!(
            failure.map(|error| storage_full(error.into())),
            Some(Error::StorageFull)
        ));
        assert!(matches!(
            budget.reserve_at(secondary, 65_536),
            Err(Error::StorageFull)
        ));
        assert_eq!(budget.pending.lock().unwrap().len(), 1);
        drop(file);
        drop(first);
        drop(budget.reserve_at(secondary, 65_536).unwrap());
        assert!(budget.pending.lock().unwrap().is_empty());
    }
}
