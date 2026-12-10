//! Tagged durability frames and an opt-in integration with native shard committers.
mod compact;
mod domain;
pub use domain::{
    COMMIT_SYNC_BUCKETS_US, DomainConfig, DomainStats, LogPosition, RetentionPage, RetentionReason,
    SINGLETON_ARRIVAL_BUCKETS_US, SegmentRetention, SharedDomain,
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    Error, MemoryBudget, MemoryClass, MemoryReservation, Result, Vfs, crc::CRC32C,
    vfs::open_locked_data,
};

const HEADER: u64 = 28;
const GROUP_TARGET_BYTES: usize = 2 * 1024 * 1024;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_LOG: u64 = 64 * 1024 * 1024;
const MAX_GROUP: usize = 128;

#[derive(Clone, Copy, Default)]
enum Encoding {
    #[default]
    Full,
    Compact,
}

impl Encoding {
    fn magic(self) -> &'static [u8; 4] {
        match self {
            Self::Full => b"RLS1",
            Self::Compact => b"RLS2",
        }
    }

    fn from_magic(bytes: &[u8]) -> Result<Self> {
        match bytes {
            b"RLS1" => Ok(Self::Full),
            b"RLS2" => Ok(Self::Compact),
            _ => Err(Error::Corrupt("unknown shared WAL envelope format")),
        }
    }
}

/// Shard-local redo prepared before it enters the shared coordinator queue.
#[derive(Default)]
struct PreparedPayload {
    bytes: Vec<u8>,
    checksum: Option<u32>,
    encoding: Encoding,
    logical_len: usize,
    _compact_reservation: Option<MemoryReservation>,
}

impl PreparedPayload {
    fn new(raw: Vec<u8>, compact: bool, prepare: bool, budget: Option<&Arc<MemoryBudget>>) -> Self {
        let logical_len = raw.len();
        let (bytes, encoding, compact_reservation) =
            match compact.then(|| compact::encode(&raw, budget)).flatten() {
                Some((encoded, reservation)) => {
                    drop(raw);
                    (encoded, Encoding::Compact, reservation)
                }
                None => (raw, Encoding::Full, None),
            };
        let checksum = prepare.then(|| CRC32C.checksum(&bytes));
        Self {
            bytes,
            checksum,
            encoding,
            logical_len,
            _compact_reservation: compact_reservation,
        }
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }

    fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn logical_len(&self) -> usize {
        self.logical_len
    }

    fn is_compact(&self) -> bool {
        matches!(self.encoding, Encoding::Compact)
    }
}

struct PreparedCommit {
    shard: u32,
    sequence: u64,
    payload: PreparedPayload,
}

struct Frame<'a> {
    shard: u32,
    sequence: u64,
    bytes: &'a [u8],
    encoding: Encoding,
    checksum: Option<u32>,
}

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

struct GroupAppend {
    offsets: Vec<u64>,
    framing: Duration,
    append: Duration,
    sync: Duration,
    #[cfg(feature = "benchmark-trace")]
    framing_started: Instant,
    #[cfg(feature = "benchmark-trace")]
    append_started: Instant,
    #[cfg(feature = "benchmark-trace")]
    sync_started: Instant,
}

impl SharedWal {
    pub fn open(path: &Path) -> Result<(Self, Vec<RecoveredCommit>)> {
        Self::open_with_vfs(open_locked_data(path)?)
    }

    pub fn open_with_vfs(file: Arc<dyn Vfs>) -> Result<(Self, Vec<RecoveredCommit>)> {
        let mut entries = Vec::new();
        let mut collected = 0u64;
        let wal = Self::recover(file, 0, BTreeMap::new(), true, None, |entry| {
            // Unlike SharedDomain's streaming recovery, this research API
            // returns every decoded payload in memory.
            collected += entry.commit.payload.len() as u64;
            if collected > MAX_LOG {
                return Err(Error::Unsupported(
                    "decoded shared log exceeds the research size cap",
                ));
            }
            entries.push(entry);
            Ok(())
        })?;
        Ok((wal, entries))
    }

    fn recover(
        file: Arc<dyn Vfs>,
        start: u64,
        last: BTreeMap<u32, u64>,
        repair_tail: bool,
        budget: Option<&Arc<crate::MemoryBudget>>,
        mut visit: impl FnMut(RecoveredCommit) -> Result<()>,
    ) -> Result<Self> {
        let length = file.len()?;
        if length < start {
            return Err(Error::Corrupt(
                "shared WAL segment is shorter than its header",
            ));
        }
        if length > MAX_LOG {
            return Err(Error::Unsupported(
                "shared log exceeds the research size cap",
            ));
        }
        let mut wal = Self {
            file,
            offset: start,
            last,
            poisoned: false,
        };
        while length - wal.offset >= HEADER {
            let mut header = [0; HEADER as usize];
            wal.file.read_at(wal.offset, &mut header)?;
            if CRC32C.checksum(&header[..20]) != decode_u32(&header[20..24]) {
                return Err(Error::Corrupt("shared WAL header checksum mismatch"));
            }
            let encoding = Encoding::from_magic(&header[..4])?;
            let len = u64::from(decode_u32(&header[4..8]));
            if len == 0 || len > MAX_BYTES as u64 {
                return Err(Error::Corrupt("invalid shared WAL payload length"));
            }
            if len > length - wal.offset - HEADER {
                break;
            }
            let _payload = budget
                .map(|budget| budget.reserve_class(MemoryClass::Recovery, len as usize))
                .transpose()?;
            let mut payload = Vec::new();
            payload
                .try_reserve_exact(len as usize)
                .map_err(|_| Error::Overloaded)?;
            payload.resize(len as usize, 0);
            wal.file.read_at(wal.offset + HEADER, &mut payload)?;
            if CRC32C.checksum(&payload) != decode_u32(&header[24..28]) {
                return Err(Error::Corrupt("shared WAL payload checksum mismatch"));
            }
            let (payload, _decoded) = match encoding {
                Encoding::Full => (payload, None),
                Encoding::Compact => compact::decode(&payload, budget)?,
            };
            let commit = ShardCommit {
                shard: decode_u32(&header[8..12]),
                sequence: u64::from_le_bytes(header[12..20].try_into().expect("eight")),
                payload,
            };
            advance(&mut wal.last, commit.shard, commit.sequence)?;
            visit(RecoveredCommit {
                offset: wal.offset,
                commit,
            })?;
            wal.offset += HEADER + len;
        }
        if wal.offset != length {
            if !repair_tail {
                return Err(Error::Corrupt("incomplete sealed shared WAL"));
            }
            wal.file.truncate(wal.offset)?;
            wal.file.sync_all()?;
        }
        Ok(wal)
    }

    /// Persist independent transactions through one barrier on this actual log.
    /// Returns frame offsets only after a successful barrier.
    pub fn append(&mut self, entries: &[ShardCommit]) -> Result<Vec<u64>> {
        self.append_buffered(
            entries.iter().map(|entry| Frame {
                shard: entry.shard,
                sequence: entry.sequence,
                bytes: &entry.payload,
                encoding: Encoding::Full,
                checksum: None,
            }),
            &mut Vec::new(),
            GROUP_TARGET_BYTES,
        )
        .map(|group| group.offsets)
    }

    fn append_prepared(
        &mut self,
        entries: &[PreparedCommit],
        buffer: &mut Vec<u8>,
        max_group_bytes: usize,
    ) -> Result<GroupAppend> {
        self.append_buffered(
            entries.iter().map(|entry| Frame {
                shard: entry.shard,
                sequence: entry.sequence,
                bytes: &entry.payload.bytes,
                encoding: entry.payload.encoding,
                checksum: entry.payload.checksum,
            }),
            buffer,
            max_group_bytes,
        )
    }

    fn append_buffered<'a>(
        &mut self,
        entries: impl ExactSizeIterator<Item = Frame<'a>> + Clone,
        buffer: &mut Vec<u8>,
        max_group_bytes: usize,
    ) -> Result<GroupAppend> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if entries.len() == 0 || entries.len() > MAX_GROUP {
            return Err(Error::Unsupported("shared WAL group size is outside 1–128"));
        }
        // A singleton with a known frontier can update it in place after sync.
        // Stage new shards before I/O, and stage batches that may advance the
        // same shard more than once.
        let singleton = if entries.len() == 1 {
            let entry = entries.clone().next().expect("one frame");
            self.last
                .get(&entry.shard)
                .map(|&previous| (entry.shard, entry.sequence, previous))
        } else {
            None
        };
        let mut next = singleton.is_none().then(|| self.last.clone());
        let mut total = 0;
        for entry in entries.clone() {
            if entry.bytes.is_empty() || entry.bytes.len() > MAX_BYTES {
                return Err(Error::Unsupported("invalid shared WAL payload size"));
            }
            if let Some(next) = &mut next {
                advance(next, entry.shard, entry.sequence)?;
            }
            total += HEADER + entry.bytes.len() as u64;
        }
        if let Some((_, sequence, previous)) = singleton {
            validate_sequence(previous, sequence)?;
        }
        if total > max_group_bytes as u64 || self.offset + total > MAX_LOG {
            return Err(Error::Overloaded);
        }
        let began = Instant::now();
        #[cfg(feature = "benchmark-trace")]
        let framing_started = began;
        buffer.clear();
        buffer
            .try_reserve_exact(total as usize)
            .map_err(|_| Error::Overloaded)?;
        let mut offsets = Vec::with_capacity(entries.len());
        for entry in entries {
            offsets.push(self.offset + buffer.len() as u64);
            let mut header = [0; HEADER as usize];
            header[..4].copy_from_slice(entry.encoding.magic());
            header[4..8].copy_from_slice(&(entry.bytes.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&entry.shard.to_le_bytes());
            header[12..20].copy_from_slice(&entry.sequence.to_le_bytes());
            let crc = CRC32C.checksum(&header[..20]);
            header[20..24].copy_from_slice(&crc.to_le_bytes());
            let checksum = entry
                .checksum
                .unwrap_or_else(|| CRC32C.checksum(entry.bytes));
            header[24..28].copy_from_slice(&checksum.to_le_bytes());
            buffer.extend_from_slice(&header);
            buffer.extend_from_slice(entry.bytes);
        }
        let framing = began.elapsed();
        let began = Instant::now();
        #[cfg(feature = "benchmark-trace")]
        let append_started = began;
        if let Err(error) = self.file.write_at(self.offset, buffer) {
            self.poisoned = true;
            return Err(error.into());
        }
        let append = began.elapsed();
        let began = Instant::now();
        #[cfg(feature = "benchmark-trace")]
        let sync_started = began;
        if let Err(error) = self.file.sync_all() {
            self.poisoned = true;
            return Err(error.into());
        }
        let sync = began.elapsed();
        if let Some((shard, sequence, _)) = singleton {
            *self.last.get_mut(&shard).expect("known shard frontier") = sequence;
        } else {
            self.last = next.expect("staged group frontiers");
        }
        self.offset += total;
        Ok(GroupAppend {
            offsets,
            framing,
            append,
            sync,
            #[cfg(feature = "benchmark-trace")]
            framing_started,
            #[cfg(feature = "benchmark-trace")]
            append_started,
            #[cfg(feature = "benchmark-trace")]
            sync_started,
        })
    }
}

fn advance(frontiers: &mut BTreeMap<u32, u64>, shard: u32, sequence: u64) -> Result<()> {
    let previous = frontiers.entry(shard).or_default();
    validate_sequence(*previous, sequence)?;
    *previous = sequence;
    Ok(())
}

fn validate_sequence(previous: u64, sequence: u64) -> Result<()> {
    if previous.checked_add(1) != Some(sequence) {
        return Err(Error::Corrupt("noncontiguous shared WAL shard sequence"));
    }
    Ok(())
}

fn decode_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four"))
}

#[cfg(test)]
mod tests;
