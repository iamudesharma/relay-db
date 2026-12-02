use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::{
    MemoryClass, Priority, Result,
    crc::CRC32C,
    error::Error,
    page::{PAGE_SIZE, Page, PageType},
    vfs::Vfs,
};

const HEADER: usize = 32;
const MAX_RECORD: usize = PAGE_SIZE + 64;
pub(crate) const MAX_RETIRED_PAGES: usize = (MAX_RECORD - 16) / 4;

#[derive(Clone, Copy)]
enum Kind {
    Page,
    Commit,
}

use Kind::{Commit, Page as PageRecord};

impl Kind {
    fn byte(self) -> u8 {
        match self {
            Self::Page => 1,
            Self::Commit => 2,
        }
    }

    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Page),
            2 => Some(Self::Commit),
            _ => None,
        }
    }
}

/// Successful commit barriers since this engine was opened, excluding checkpoints.
#[derive(Clone, Copy, Debug, Default)]
pub struct WalCommitStats {
    pub groups: u64,
    pub transactions: u64,
    pub data_bytes: u64,
    pub append_time: Duration,
    pub sync_time: Duration,
    pub frames: WalFrameStats,
}

/// Serialized bytes in successfully synchronized shard-local commit streams.
/// Shared log envelope headers and segment metadata are counted by the domain.
#[derive(Clone, Copy, Debug, Default)]
pub struct WalFrameStats {
    pub leaf_image_bytes: u64,
    pub internal_image_bytes: u64,
    pub overflow_image_bytes: u64,
    pub frame_header_bytes: u64,
    pub checksum_bytes: u64,
    pub page_id_bytes: u64,
    pub commit_body_bytes: u64,
    pub retirement_bytes: u64,
}

impl WalFrameStats {
    fn append(&mut self, other: Self) {
        self.leaf_image_bytes += other.leaf_image_bytes;
        self.internal_image_bytes += other.internal_image_bytes;
        self.overflow_image_bytes += other.overflow_image_bytes;
        self.frame_header_bytes += other.frame_header_bytes;
        self.checksum_bytes += other.checksum_bytes;
        self.page_id_bytes += other.page_id_bytes;
        self.commit_body_bytes += other.commit_body_bytes;
        self.retirement_bytes += other.retirement_bytes;
    }
}

pub(crate) struct Wal {
    vfs: Arc<dyn Vfs>,
    offset: u64,
    checkpointed_offset: u64,
    buffer: Vec<u8>,
    next_lsn: u64,
    release_buffer: bool,
    stats: WalCommitStats,
    staged_frames: WalFrameStats,
}

pub(crate) struct CheckpointPosition {
    offset: u64,
    shared_frame: u64,
}

impl Wal {
    pub fn open(vfs: Arc<dyn Vfs>, release_buffer: bool) -> Result<Self> {
        let offset = vfs.len()?;
        Ok(Self {
            vfs,
            offset,
            checkpointed_offset: 0,
            buffer: Vec::new(),
            release_buffer,
            next_lsn: 0,
            stats: WalCommitStats::default(),
            staged_frames: WalFrameStats::default(),
        })
    }

    pub fn bytes(&self) -> u64 {
        self.committed_bytes() + self.buffer.len() as u64
    }

    pub fn committed_bytes(&self) -> u64 {
        self.offset - self.checkpointed_offset
    }

    pub fn checkpoint_position(&self) -> Option<CheckpointPosition> {
        self.vfs
            .wal_checkpoint_position()
            .map(|shared_frame| CheckpointPosition {
                offset: self.offset,
                shared_frame,
            })
    }

    pub fn checkpoint_prefix(&mut self, position: CheckpointPosition) -> Result<u64> {
        if !(self.checkpointed_offset..=self.offset).contains(&position.offset) {
            return Err(Error::Corrupt("invalid WAL checkpoint position"));
        }
        self.vfs.publish_wal_checkpoint(position.shared_frame)?;
        let covered = position.offset - self.checkpointed_offset;
        self.checkpointed_offset = position.offset;
        Ok(covered)
    }

    pub fn group_bytes(pages: usize, commits: usize, retired: usize) -> Result<usize> {
        pages
            .checked_mul(HEADER + 4 + PAGE_SIZE)
            .and_then(|n| n.checked_add(commits.checked_mul(HEADER + 16)?))
            .and_then(|n| n.checked_add(retired.checked_mul(4)?))
            .ok_or(Error::Overloaded)
    }

    pub fn reserve_group(&mut self, pages: usize, commits: usize, retired: usize) -> Result<()> {
        let bytes = Self::group_bytes(pages, commits, retired)?;
        if self
            .vfs
            .wal_append_limit()
            .is_some_and(|limit| bytes > limit)
        {
            return Err(Error::Unsupported(
                "staged transaction group exceeds shared WAL frame limit",
            ));
        }
        self.buffer
            .try_reserve_exact(bytes)
            .map_err(|_| Error::Overloaded)
    }

    pub fn append_page(&mut self, txn: u64, page_id: u32, page: &[u8]) -> Result<()> {
        if page.len() != PAGE_SIZE {
            return Err(Error::Corrupt("WAL page image has the wrong size"));
        }
        let image_bytes = match Page::encoded_type(page) {
            Some(PageType::Leaf) => &mut self.staged_frames.leaf_image_bytes,
            Some(PageType::Internal) => &mut self.staged_frames.internal_image_bytes,
            Some(PageType::Overflow) => &mut self.staged_frames.overflow_image_bytes,
            _ => return Err(Error::Corrupt("WAL image is not a tree or overflow page")),
        };
        *image_bytes += PAGE_SIZE as u64;
        self.staged_frames.page_id_bytes += 4;
        self.push(PageRecord, txn, PAGE_SIZE + 4, |buffer| {
            buffer.extend_from_slice(&page_id.to_le_bytes());
            buffer.extend_from_slice(page);
        });
        Ok(())
    }

    pub fn append_commit(
        &mut self,
        txn: u64,
        sequence: u64,
        root: u32,
        freed: &[u32],
    ) -> Result<()> {
        if freed.len() > MAX_RETIRED_PAGES {
            return Err(Error::Unsupported(
                "transaction retires too many pages for one WAL record",
            ));
        }
        self.staged_frames.commit_body_bytes += 16;
        self.staged_frames.retirement_bytes += freed.len() as u64 * 4;
        self.push(Commit, txn, 16 + freed.len() * 4, |buffer| {
            buffer.extend_from_slice(&sequence.to_le_bytes());
            buffer.extend_from_slice(&root.to_le_bytes());
            buffer.extend_from_slice(&(freed.len() as u32).to_le_bytes());
            for id in freed {
                buffer.extend_from_slice(&id.to_le_bytes());
            }
        });
        Ok(())
    }

    fn push(
        &mut self,
        kind: Kind,
        txn: u64,
        payload_len: usize,
        payload: impl FnOnce(&mut Vec<u8>),
    ) {
        self.staged_frames.frame_header_bytes += (HEADER - 4) as u64;
        self.staged_frames.checksum_bytes += 4;
        let mut header = [0u8; HEADER];
        header[0..4].copy_from_slice(&(payload_len as u32).to_le_bytes());
        header[8] = kind.byte();
        header[12..20].copy_from_slice(&txn.to_le_bytes());
        header[20..28].copy_from_slice(&self.next_lsn.to_le_bytes());
        self.next_lsn += 1;
        let start = self.buffer.len();
        self.buffer.extend_from_slice(&header);
        payload(&mut self.buffer);
        debug_assert_eq!(self.buffer.len() - start, HEADER + payload_len);
        let checksum = CRC32C.checksum(&self.buffer[start + 8..]);
        self.buffer[start + 4..start + 8].copy_from_slice(&checksum.to_le_bytes());
    }

    /// One positioned write and one full sync for every record staged since the
    /// previous call. The caller must not acknowledge before this returns `Ok`.
    pub fn flush_sync(&mut self, transactions: usize, priority: Priority) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let bytes = self.buffer.len() as u64;
        let next = self
            .offset
            .checked_add(bytes)
            .ok_or(Error::Unsupported("WAL offset exhausted"))?;
        let timing =
            self.vfs
                .durable_append(self.offset, &mut self.buffer, transactions, priority)?;
        self.stats.sync_time += timing.sync;
        self.stats.append_time += timing.append;
        self.stats.groups += 1;
        self.stats.transactions += transactions as u64;
        self.stats.data_bytes += bytes;
        self.stats.frames.append(self.staged_frames);
        self.offset = next;
        self.discard_staged();
        Ok(())
    }

    pub fn stats(&self) -> WalCommitStats {
        self.stats
    }

    pub fn discard_staged(&mut self) {
        self.staged_frames = WalFrameStats::default();
        if self.release_buffer {
            self.buffer = Vec::new();
        } else {
            self.buffer.clear();
        }
    }

    pub fn reset(&mut self, defer_reclaim: bool) -> Result<()> {
        self.discard_staged();
        self.vfs.reset_wal(defer_reclaim)?;
        self.offset = 0;
        self.checkpointed_offset = 0;
        Ok(())
    }
}

pub(crate) struct Recovery {
    pub valid_end: u64,
    pub bytes: u64,
}

enum Record<'a> {
    Image {
        txn: u64,
        id: u32,
        offset: u64,
    },
    Commit {
        txn: u64,
        sequence: u64,
        root: u32,
        freed: &'a [u8],
    },
}

// Keep one frame on the stack. Validation finishes before recovery touches data.
fn scan(vfs: &dyn Vfs, mut visit: impl FnMut(Record<'_>) -> Result<()>) -> Result<Recovery> {
    let length = vfs.len()?;
    let mut offset = 0u64;
    let mut scratch = [0u8; MAX_RECORD];
    let mut previous: Option<u64> = None;
    while length - offset >= HEADER as u64 {
        let mut header = [0u8; HEADER];
        vfs.read_at(offset, &mut header)?;
        let payload_length = u32::from_le_bytes(header[0..4].try_into().expect("four")) as usize;
        let stored_crc = u32::from_le_bytes(header[4..8].try_into().expect("four"));
        let kind = Kind::from_byte(header[8]).ok_or(Error::Corrupt("unknown WAL record kind"))?;
        if header[9..12] != [0; 3] || header[28..32] != [0; 4] {
            return Err(Error::Corrupt("nonzero reserved WAL header bytes"));
        }
        let txn = u64::from_le_bytes(header[12..20].try_into().expect("eight"));
        let valid_length = match kind {
            PageRecord => payload_length == 4 + PAGE_SIZE,
            Commit => {
                (16..=MAX_RECORD).contains(&payload_length)
                    && (payload_length - 16).is_multiple_of(4)
            }
        };
        if !valid_length {
            return Err(Error::Corrupt("invalid WAL record length"));
        }
        if length - offset - (HEADER as u64) < payload_length as u64 {
            break;
        }
        let payload = &mut scratch[..payload_length];
        vfs.read_at(offset + HEADER as u64, payload)?;
        let mut digest = CRC32C.digest();
        digest.update(&header[8..HEADER]);
        digest.update(payload);
        if digest.finalize() != stored_crc {
            return Err(Error::Corrupt("WAL record checksum mismatch"));
        }
        match kind {
            PageRecord => {
                let page_id = u32::from_le_bytes(payload[0..4].try_into().expect("four"));
                if page_id < 2 {
                    return Err(Error::Corrupt("WAL references a metadata page"));
                }
                visit(Record::Image {
                    txn,
                    id: page_id,
                    offset: offset + HEADER as u64 + 4,
                })?;
            }
            Commit => {
                let sequence = u64::from_le_bytes(payload[0..8].try_into().expect("eight"));
                let root = u32::from_le_bytes(payload[8..12].try_into().expect("four"));
                let count = u32::from_le_bytes(payload[12..16].try_into().expect("four")) as usize;
                if count != (payload_length - 16) / 4 {
                    return Err(Error::Corrupt("invalid WAL retired-page count"));
                }
                if previous.is_some_and(|prev| prev.checked_add(1) != Some(sequence)) {
                    return Err(Error::Corrupt("WAL commit sequence is not contiguous"));
                }
                previous = Some(sequence);
                visit(Record::Commit {
                    txn,
                    sequence,
                    root,
                    freed: &payload[16..],
                })?;
            }
        }
        offset += HEADER as u64 + payload_length as u64;
    }
    Ok(Recovery {
        valid_end: offset,
        bytes: length,
    })
}

pub(crate) fn inspect(vfs: &dyn Vfs) -> Result<Recovery> {
    scan(vfs, |_| Ok(()))
}

/// Hold positions for outstanding transaction images, then stream committed images
/// directly from their WAL offsets. Space depends on one group, not log length.
pub(crate) fn replay(
    vfs: &dyn Vfs,
    budget: Option<&Arc<crate::MemoryBudget>>,
    mut apply: impl FnMut(u64, u32, &[u8], &[(u32, u64)]) -> Result<()>,
) -> Result<()> {
    #[derive(Default)]
    struct PendingImages {
        positions: Vec<(u32, u64)>,
        charge: Option<crate::MemoryReservation>,
    }
    let mut pending = HashMap::<u64, PendingImages>::new();
    scan(vfs, |record| {
        match record {
            Record::Image { txn, id, offset } => {
                if let std::collections::hash_map::Entry::Vacant(entry) = pending.entry(txn) {
                    let charge = budget
                        .map(|b| b.reserve_class(MemoryClass::Recovery, 192))
                        .transpose()?;
                    entry.insert(PendingImages {
                        positions: vec![],
                        charge,
                    });
                }
                let images = pending.get_mut(&txn).expect("pending transaction");
                if let Some(charge) = &mut images.charge {
                    charge.grow(64)?;
                }
                images.positions.push((id, offset));
            }
            Record::Commit {
                txn,
                sequence,
                root,
                freed,
            } => {
                let images = pending.remove(&txn).unwrap_or_default();
                apply(sequence, root, freed, &images.positions)?;
            }
        }
        Ok(())
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FileVfs;

    #[test]
    fn successful_frame_statistics_cover_each_serialized_byte_once() {
        let directory = tempfile::tempdir().unwrap();
        let file = Arc::new(FileVfs::open(&directory.path().join("wal")).unwrap());
        let mut wal = Wal::open(file.clone(), true).unwrap();
        let page = Page::new(PageType::Leaf, 0);
        wal.append_page(1, 2, page.as_bytes()).unwrap();
        wal.append_commit(1, 1, 2, &[]).unwrap();
        wal.discard_staged();
        assert_eq!(wal.stats().frames.leaf_image_bytes, 0);

        let overflow = Page::new(PageType::Overflow, 0);
        wal.append_page(2, 3, page.as_bytes()).unwrap();
        wal.append_page(2, 4, overflow.as_bytes()).unwrap();
        wal.append_commit(2, 1, 3, &[2]).unwrap();
        wal.flush_sync(1, Priority::Realtime).unwrap();
        let stats = wal.stats();
        let frames = stats.frames;
        assert_eq!(frames.leaf_image_bytes, PAGE_SIZE as u64);
        assert_eq!(frames.overflow_image_bytes, PAGE_SIZE as u64);
        assert_eq!(frames.frame_header_bytes, 3 * 28);
        assert_eq!(frames.checksum_bytes, 3 * 4);
        assert_eq!(frames.retirement_bytes, 4);
        assert_eq!(
            frames.leaf_image_bytes
                + frames.internal_image_bytes
                + frames.overflow_image_bytes
                + frames.frame_header_bytes
                + frames.checksum_bytes
                + frames.page_id_bytes
                + frames.commit_body_bytes
                + frames.retirement_bytes,
            stats.data_bytes
        );
        assert_eq!(stats.data_bytes, file.len().unwrap());
        assert_eq!(inspect(&*file).unwrap().valid_end, stats.data_bytes);
    }
}
