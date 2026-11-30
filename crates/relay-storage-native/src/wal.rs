use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{Result, crc::CRC32C, error::Error, page::PAGE_SIZE, vfs::Vfs};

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
}

pub(crate) struct Wal {
    vfs: Arc<dyn Vfs>,
    offset: u64,
    buffer: Vec<u8>,
    next_lsn: u64,
    stats: WalCommitStats,
}

impl Wal {
    pub fn open(vfs: Arc<dyn Vfs>) -> Result<Self> {
        let offset = vfs.len()?;
        Ok(Self {
            vfs,
            offset,
            buffer: Vec::with_capacity(64 * 1024),
            next_lsn: 0,
            stats: WalCommitStats::default(),
        })
    }

    pub fn bytes(&self) -> u64 {
        self.offset + self.buffer.len() as u64
    }

    pub fn append_page(&mut self, txn: u64, page_id: u32, page: &[u8]) -> Result<()> {
        if page.len() != PAGE_SIZE {
            return Err(Error::Corrupt("WAL page image has the wrong size"));
        }
        self.push(PageRecord, txn, &[&page_id.to_le_bytes(), page]);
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
        let mut payload = Vec::with_capacity(16 + freed.len() * 4);
        payload.extend_from_slice(&sequence.to_le_bytes());
        payload.extend_from_slice(&root.to_le_bytes());
        payload.extend_from_slice(&(freed.len() as u32).to_le_bytes());
        for id in freed {
            payload.extend_from_slice(&id.to_le_bytes());
        }
        self.push(Commit, txn, &[&payload]);
        Ok(())
    }

    fn push(&mut self, kind: Kind, txn: u64, parts: &[&[u8]]) {
        let payload_len = parts.iter().map(|p| p.len()).sum::<usize>();
        let mut header = [0u8; HEADER];
        header[0..4].copy_from_slice(&(payload_len as u32).to_le_bytes());
        header[8] = kind.byte();
        header[12..20].copy_from_slice(&txn.to_le_bytes());
        header[20..28].copy_from_slice(&self.next_lsn.to_le_bytes());
        self.next_lsn += 1;
        let mut digest = CRC32C.digest();
        digest.update(&header[8..HEADER]);
        for part in parts {
            digest.update(part);
        }
        header[4..8].copy_from_slice(&digest.finalize().to_le_bytes());
        self.buffer.extend_from_slice(&header);
        for part in parts {
            self.buffer.extend_from_slice(part);
        }
    }

    /// One positioned write and one full sync for every record staged since the
    /// previous call. The caller must not acknowledge before this returns `Ok`.
    pub fn flush_sync(&mut self, transactions: usize) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let bytes = self.buffer.len() as u64;
        let next = self
            .offset
            .checked_add(bytes)
            .ok_or(Error::Unsupported("WAL offset exhausted"))?;
        let began = Instant::now();
        self.vfs.write_at(self.offset, &self.buffer)?;
        let append_time = began.elapsed();
        let began = Instant::now();
        self.vfs.sync_all()?;
        self.stats.sync_time += began.elapsed();
        self.stats.append_time += append_time;
        self.stats.groups += 1;
        self.stats.transactions += transactions as u64;
        self.stats.data_bytes += bytes;
        self.offset = next;
        self.buffer.clear();
        Ok(())
    }

    pub fn stats(&self) -> WalCommitStats {
        self.stats
    }

    pub fn discard_staged(&mut self) {
        self.buffer.clear();
    }

    pub fn reset(&mut self) -> Result<()> {
        self.buffer.clear();
        self.vfs.truncate(0)?;
        self.vfs.sync_all()?;
        self.offset = 0;
        Ok(())
    }
}

pub(crate) struct RecoveredCommit {
    pub sequence: u64,
    pub root: u32,
    pub pages: Vec<(u32, [u8; PAGE_SIZE])>,
    pub freed: Vec<u32>,
}

pub(crate) struct Recovery {
    pub commits: Vec<RecoveredCommit>,
    pub valid_end: u64,
    pub max_page: u32,
    pub bytes: u64,
}

/// Read a sequentially appended WAL. A short final frame can be torn.
/// Complete malformed frames are corruption and the caller must preserve them.
pub fn recover(vfs: &dyn Vfs) -> Result<Recovery> {
    let length = vfs.len()?;
    let mut offset = 0u64;
    let mut staged: HashMap<u64, Vec<(u32, [u8; PAGE_SIZE])>> = HashMap::new();
    let mut commits = Vec::new();
    let mut max_page = 0u32;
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
        let mut payload = vec![0u8; payload_length];
        vfs.read_at(offset + HEADER as u64, &mut payload)?;
        let mut digest = CRC32C.digest();
        digest.update(&header[8..HEADER]);
        digest.update(&payload);
        if digest.finalize() != stored_crc {
            return Err(Error::Corrupt("WAL record checksum mismatch"));
        }
        match kind {
            PageRecord => {
                let page_id = u32::from_le_bytes(payload[0..4].try_into().expect("four"));
                let mut image = [0u8; PAGE_SIZE];
                image.copy_from_slice(&payload[4..]);
                max_page = max_page.max(page_id);
                staged.entry(txn).or_default().push((page_id, image));
            }
            Commit => {
                let sequence = u64::from_le_bytes(payload[0..8].try_into().expect("eight"));
                let root = u32::from_le_bytes(payload[8..12].try_into().expect("four"));
                let count = u32::from_le_bytes(payload[12..16].try_into().expect("four")) as usize;
                if count != (payload_length - 16) / 4 {
                    return Err(Error::Corrupt("invalid WAL retired-page count"));
                }
                let mut freed = Vec::with_capacity(count);
                for index in 0..count {
                    let start = 16 + index * 4;
                    freed.push(u32::from_le_bytes(
                        payload[start..start + 4].try_into().expect("four"),
                    ));
                }
                commits.push(RecoveredCommit {
                    sequence,
                    root,
                    pages: staged.remove(&txn).unwrap_or_default(),
                    freed,
                });
                max_page = max_page.max(root);
            }
        }
        offset += HEADER as u64 + payload_length as u64;
    }
    Ok(Recovery {
        commits,
        valid_end: offset,
        max_page,
        bytes: length,
    })
}
