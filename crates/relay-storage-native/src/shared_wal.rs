//! Isolated durability experiment. This log does not publish B+tree roots.
use std::{collections::BTreeMap, path::Path, sync::Arc};

use crate::{Error, Result, Vfs, crc::CRC32C, vfs::open_locked_data};

const MAGIC: &[u8; 4] = b"RLS1";
const HEADER: u64 = 28;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_LOG: u64 = 64 * 1024 * 1024;
const MAX_GROUP: usize = 128;

/// One independent transaction body for one physical shard.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardCommit {
    pub shard: u32,
    pub sequence: u64,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveredCommit {
    pub offset: u64,
    pub commit: ShardCommit,
}

pub struct SharedWal {
    file: Arc<dyn Vfs>,
    offset: u64,
    last: BTreeMap<u32, u64>,
    poisoned: bool,
}

impl SharedWal {
    pub fn open(path: &Path) -> Result<(Self, Vec<RecoveredCommit>)> {
        Self::open_with_vfs(open_locked_data(path)?)
    }

    pub fn open_with_vfs(file: Arc<dyn Vfs>) -> Result<(Self, Vec<RecoveredCommit>)> {
        let length = file.len()?;
        if length > MAX_LOG {
            return Err(Error::Unsupported(
                "shared log exceeds the research size cap",
            ));
        }
        let mut wal = Self {
            file,
            offset: 0,
            last: BTreeMap::new(),
            poisoned: false,
        };
        let mut entries = Vec::new();
        while length - wal.offset >= HEADER {
            let mut header = [0; HEADER as usize];
            wal.file.read_at(wal.offset, &mut header)?;
            if &header[..4] != MAGIC
                || CRC32C.checksum(&header[..20]) != decode_u32(&header[20..24])
            {
                return Err(Error::Corrupt("shared WAL header checksum mismatch"));
            }
            let len = u64::from(decode_u32(&header[4..8]));
            if len == 0 || len > MAX_BYTES as u64 {
                return Err(Error::Corrupt("invalid shared WAL payload length"));
            }
            if len > length - wal.offset - HEADER {
                break;
            }
            let mut payload = vec![0; len as usize];
            wal.file.read_at(wal.offset + HEADER, &mut payload)?;
            if CRC32C.checksum(&payload) != decode_u32(&header[24..28]) {
                return Err(Error::Corrupt("shared WAL payload checksum mismatch"));
            }
            let commit = ShardCommit {
                shard: decode_u32(&header[8..12]),
                sequence: u64::from_le_bytes(header[12..20].try_into().expect("eight")),
                payload,
            };
            advance(&mut wal.last, &commit)?;
            entries.push(RecoveredCommit {
                offset: wal.offset,
                commit,
            });
            wal.offset += HEADER + len;
        }
        if wal.offset != length {
            wal.file.truncate(wal.offset)?;
            wal.file.sync_all()?;
        }
        Ok((wal, entries))
    }

    /// Persist independent transactions through one barrier on this actual log.
    /// Returns frame offsets only after a successful barrier.
    pub fn append(&mut self, entries: &[ShardCommit]) -> Result<Vec<u64>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if entries.is_empty() || entries.len() > MAX_GROUP {
            return Err(Error::Unsupported("shared WAL group size is outside 1–128"));
        }
        let mut next = self.last.clone();
        let mut total = 0;
        for entry in entries {
            if entry.payload.is_empty() || entry.payload.len() > MAX_BYTES {
                return Err(Error::Unsupported("invalid shared WAL payload size"));
            }
            advance(&mut next, entry)?;
            total += HEADER + entry.payload.len() as u64;
        }
        if total > MAX_BYTES as u64 || self.offset + total > MAX_LOG {
            return Err(Error::Overloaded);
        }
        let mut buffer = Vec::with_capacity(total as usize);
        let mut offsets = Vec::with_capacity(entries.len());
        for entry in entries {
            offsets.push(self.offset + buffer.len() as u64);
            let mut header = [0; HEADER as usize];
            header[..4].copy_from_slice(MAGIC);
            header[4..8].copy_from_slice(&(entry.payload.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&entry.shard.to_le_bytes());
            header[12..20].copy_from_slice(&entry.sequence.to_le_bytes());
            let crc = CRC32C.checksum(&header[..20]);
            header[20..24].copy_from_slice(&crc.to_le_bytes());
            header[24..28].copy_from_slice(&CRC32C.checksum(&entry.payload).to_le_bytes());
            buffer.extend_from_slice(&header);
            buffer.extend_from_slice(&entry.payload);
        }
        let result = self
            .file
            .write_at(self.offset, &buffer)
            .and_then(|()| self.file.sync_all());
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error.into());
        }
        self.last = next;
        self.offset += total;
        Ok(offsets)
    }
}

fn advance(frontiers: &mut BTreeMap<u32, u64>, entry: &ShardCommit) -> Result<()> {
    let previous = frontiers.entry(entry.shard).or_default();
    if previous.checked_add(1) != Some(entry.sequence) {
        return Err(Error::Corrupt("noncontiguous shared WAL shard sequence"));
    }
    *previous = entry.sequence;
    Ok(())
}

fn decode_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four"))
}
