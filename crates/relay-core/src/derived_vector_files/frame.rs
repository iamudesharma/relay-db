//! Shared framed scalar-vector rows used by collection and memory snapshots.
use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub(crate) const HEADER: usize = 4096;
pub(crate) const BLOCK: usize = 64 << 10;
pub(crate) const FRAME: usize = 36;
pub(crate) const FIELDS: usize = 31;
pub(crate) const DISK_LIMIT: u64 = 2 << 30;
const QUERY_IO_LIMIT: u64 = 512 << 20;
const FORECAST_BYTES_PER_MILLISECOND: u64 = 256 << 10;
const FILE_LIMIT: usize = 64;
pub(crate) const MAX_RERANK: usize = 512;
pub(crate) const WORK_BYTES: usize = 512 << 10;

/// The format uses SHA-256 regardless of which implementation verifies it.
#[inline]
pub(crate) fn block_digest(bytes: &[u8]) -> [u8; 32] {
    #[cfg(feature = "derived-vector-hw-sha")]
    {
        use std::sync::OnceLock;
        static PORTABLE: OnceLock<bool> = OnceLock::new();
        if !*PORTABLE.get_or_init(|| {
            std::env::var_os("RELAYDB_VECTOR_PORTABLE_SHA").is_some_and(|value| value == "1")
        }) {
            return <sha2_accelerated::Sha256 as sha2_accelerated::Digest>::digest(bytes).into();
        }
    }
    Sha256::digest(bytes).into()
}

#[cfg(test)]
#[test]
fn derived_checksum_stays_byte_compatible() {
    let bytes: Vec<_> = (0..=BLOCK).map(|i| (i ^ (i >> 8)) as u8).collect();
    for length in [0, 1, 55, 56, 63, 64, 65, BLOCK - 1, BLOCK, BLOCK + 1] {
        assert_eq!(
            block_digest(&bytes[..length]),
            <[u8; 32]>::from(Sha256::digest(&bytes[..length]))
        );
    }
}

pub(crate) fn binding(root: &Path, scope: &[u8; 32]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(root.as_os_str().as_encoded_bytes());
    hash.finalize().into()
}

pub(crate) struct Staging(pub(crate) PathBuf);

impl Staging {
    /// The caller has already synchronized and closed the staged file.
    pub(crate) fn publish_checked(
        &self,
        target: &Path,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        check()?;
        Ok(fs::rename(&self.0, target)?)
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        // An unsuccessful build never publishes or replaces the prior snapshot.
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(test)]
#[test]
fn final_publication_fence_keeps_the_previous_derived_generation() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let target = directory.path().join("published");
    let pending = directory.path().join("staged");
    fs::write(&target, b"old")?;
    for approved in [false, true] {
        let staging = Staging(pending.clone());
        let mut file = create_private(&pending)?;
        file.write_all(b"new")?;
        file.sync_all()?;
        drop(file);
        let result = staging.publish_checked(&target, || {
            assert_eq!(fs::read(&target)?, b"old");
            assert_eq!(fs::read(&pending)?, b"new");
            if approved {
                Ok(())
            } else {
                Err(Error::Forbidden)
            }
        });
        drop(staging);
        assert!(!pending.exists());
        if approved {
            result?;
            assert_eq!(fs::read(&target)?, b"new");
        } else {
            assert!(matches!(result, Err(Error::Forbidden)));
            assert_eq!(fs::read(&target)?, b"old");
        }
    }
    Ok(())
}

pub(crate) fn budget(
    directory: &Path,
    new_files: usize,
    mut check: impl FnMut() -> Result<()>,
) -> Result<u64> {
    let mut files = new_files;
    let mut bytes = 0u64;
    for entry in fs::read_dir(directory)? {
        check()?;
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(Error::Layout("invalid derived vector file".into()));
        }
        // Keep independent bound checks on both final and temporary files.
        files += 1;
        bytes = bytes.saturating_add(entry.metadata()?.len());
        if files > FILE_LIMIT || bytes >= DISK_LIMIT {
            return Err(Error::Overloaded);
        }
    }
    Ok(DISK_LIMIT - bytes)
}

pub(crate) fn create_private(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

pub(crate) fn make_header<T: serde::Serialize>(magic: &[u8; 8], meta: &T) -> Result<[u8; HEADER]> {
    let data = serde_json::to_vec(meta)?;
    if data.len() > HEADER - 42 {
        return Err(Error::Overloaded);
    }
    let mut header = [0; HEADER];
    header[..8].copy_from_slice(magic);
    header[8..10].copy_from_slice(&(data.len() as u16).to_le_bytes());
    header[10..10 + data.len()].copy_from_slice(&data);
    let digest = Sha256::digest(&header[..HEADER - 32]);
    header[HEADER - 32..].copy_from_slice(&digest);
    Ok(header)
}

pub(crate) fn read_header(file: &mut File, header: &mut [u8; HEADER]) -> Result<usize> {
    file.read_exact(header)?;
    let size = u16::from_le_bytes(header[8..10].try_into().unwrap()) as usize;
    if size > HEADER - 42 || Sha256::digest(&header[..HEADER - 32])[..] != header[HEADER - 32..] {
        return Err(invalid());
    }
    Ok(size)
}

pub(crate) fn encode_row_prefix(
    block: &mut Vec<u8>,
    id: &str,
    version: i64,
    from: Option<i64>,
    until: Option<i64>,
) {
    let flags = u8::from(from.is_some()) | (u8::from(until.is_some()) << 1);
    block.extend_from_slice(&(id.len() as u16).to_le_bytes());
    block.extend_from_slice(id.as_bytes());
    block.extend_from_slice(&version.to_le_bytes());
    block.push(flags);
    block.extend_from_slice(&from.unwrap_or(0).to_le_bytes());
    block.extend_from_slice(&until.unwrap_or(0).to_le_bytes());
}

pub(crate) fn invalid() -> Error {
    Error::Layout("invalid derived vector snapshot".into())
}

pub(crate) struct Builder {
    pub(crate) file: File,
    block: Vec<u8>,
    pub(crate) chain: Sha256,
    pub(crate) rows: usize,
    pub(crate) bytes: u64,
    budget: u64,
}

impl Builder {
    pub(crate) fn new(mut file: File, budget: u64) -> Result<Self> {
        file.seek(SeekFrom::Start(HEADER as u64))?;
        Ok(Self {
            file,
            block: Vec::with_capacity(BLOCK),
            chain: Sha256::new(),
            rows: 0,
            bytes: 0,
            budget,
        })
    }

    pub(crate) fn flush(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let size = (self.block.len() as u32).to_le_bytes();
        let digest = block_digest(&self.block);
        let additional = FRAME as u64 + self.block.len() as u64;
        if self.bytes + additional + HEADER as u64 > self.budget {
            return Err(Error::Overloaded);
        }
        self.file.write_all(&size)?;
        self.file.write_all(&digest)?;
        self.file.write_all(&self.block)?;
        self.chain.update(size);
        self.chain.update(digest);
        self.bytes += additional;
        self.block.clear();
        Ok(())
    }

    pub(crate) fn push(
        &mut self,
        size: usize,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        if self.block.len() + size > BLOCK {
            self.flush()?;
        }
        encode(&mut self.block)?;
        self.rows += 1;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Region {
    pub(crate) offset: u64,
    pub(crate) bytes: u64,
    pub(crate) rows: usize,
    pub(crate) chain: [u8; 32],
}

#[derive(Default)]
pub(crate) struct ScanStages {
    pub(crate) logical_bytes: u64,
    pub(crate) read: Duration,
    pub(crate) integrity: Duration,
    pub(crate) candidates: Duration,
}

impl Region {
    pub(crate) fn scan(
        &self,
        file: &mut File,
        width: usize,
        block: &mut [u8],
        check: &mut impl FnMut() -> Result<()>,
        visit: &mut impl FnMut(Row<'_>) -> Result<()>,
        mut profile: Option<&mut ScanStages>,
    ) -> Result<()> {
        file.seek(SeekFrom::Start(self.offset))?;
        let mut left = self.bytes;
        let mut chain = Sha256::new();
        let mut rows = 0;
        let mut prior = String::new();
        while left != 0 {
            check()?;
            let read = profile.as_ref().map(|_| Instant::now());
            let mut head = [0; FRAME];
            file.read_exact(&mut head)?;
            let count = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
            if count == 0 || count > BLOCK || (FRAME + count) as u64 > left {
                return Err(invalid());
            }
            let bytes = &mut block[..count];
            file.read_exact(bytes)?;
            if let (Some(profile), Some(start)) = (profile.as_deref_mut(), read) {
                profile.read += start.elapsed();
                profile.logical_bytes += (FRAME + count) as u64;
            }
            let integrity = profile.as_ref().map(|_| Instant::now());
            if block_digest(bytes)[..] != head[4..] {
                return Err(invalid());
            }
            chain.update(head);
            if let (Some(profile), Some(start)) = (profile.as_deref_mut(), integrity) {
                profile.integrity += start.elapsed();
            }
            left -= (FRAME + count) as u64;
            let candidate_start = profile.as_ref().map(|_| Instant::now());
            let mut data = &bytes[..];
            let mut block_last = None;
            while !data.is_empty() {
                let (row, tail) = Row::read(data, width)?;
                rows += 1;
                if rows > self.rows || row.id <= block_last.unwrap_or(prior.as_str()) {
                    return Err(invalid());
                }
                block_last = Some(row.id);
                visit(row)?;
                data = tail;
            }
            if let Some(last) = block_last {
                prior.clear();
                prior.push_str(last);
            }
            if let (Some(profile), Some(start)) = (profile.as_deref_mut(), candidate_start) {
                profile.candidates += start.elapsed();
            }
        }
        if rows != self.rows || chain.finalize()[..] != self.chain {
            return Err(invalid());
        }
        check()
    }
}

pub(crate) struct Row<'a> {
    pub(crate) id: &'a str,
    pub(crate) version: i64,
    pub(crate) from: Option<i64>,
    pub(crate) until: Option<i64>,
    pub(crate) scale: f32,
    pub(crate) code: &'a [u8],
}

impl<'a> Row<'a> {
    fn read(data: &'a [u8], width: usize) -> Result<(Self, &'a [u8])> {
        let (head, rest) = data.split_at_checked(2).ok_or_else(invalid)?;
        let id_size = u16::from_le_bytes(head.try_into().unwrap()) as usize;
        if !(1..=128).contains(&id_size) {
            return Err(invalid());
        }
        let (id_bytes, tail) = rest.split_at_checked(id_size).ok_or_else(invalid)?;
        let id = std::str::from_utf8(id_bytes).map_err(|_| invalid())?;
        let (fields, rest) = tail.split_at_checked(FIELDS - 2).ok_or_else(invalid)?;
        let (code, tail) = rest.split_at_checked(width).ok_or_else(invalid)?;
        let timestamp = |offset| i64::from_le_bytes(fields[offset..offset + 8].try_into().unwrap());
        let version = timestamp(0);
        let flags = fields[8];
        let from = (flags & 1 != 0).then(|| timestamp(9));
        let until = (flags & 2 != 0).then(|| timestamp(17));
        let scale = f32::from_le_bytes(fields[25..29].try_into().unwrap());
        if flags > 3
            || from.zip(until).is_some_and(|(from, until)| until <= from)
            || !scale.is_finite()
            || scale < 0.0
            || id.contains('\0')
        {
            return Err(invalid());
        }
        Ok((
            Self {
                id,
                version,
                from,
                until,
                scale,
                code,
            },
            tail,
        ))
    }
}

#[derive(PartialEq)]
pub(crate) struct Candidate {
    score: f64,
    pub(crate) id: String,
    pub(crate) version: i64,
}
impl Eq for Candidate {}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        // The heap keeps the least suitable retained candidate at its head.
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.id.cmp(&other.id))
    }
}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) fn visible(from: Option<i64>, until: Option<i64>, at: i64) -> bool {
    from.is_none_or(|start| at >= start) && until.is_none_or(|end| at < end)
}

pub(crate) fn offer_candidate(
    best: &mut BinaryHeap<Candidate>,
    limit: usize,
    id: &str,
    version: i64,
    score: f64,
) {
    if best.len() < limit {
        best.push(Candidate {
            score,
            id: id.into(),
            version,
        });
    } else if let Some(mut worst) = best.peek_mut()
        && (score > worst.score || score == worst.score && id < worst.id.as_str())
    {
        worst.score = score;
        worst.id.clear();
        worst.id.push_str(id);
        worst.version = version;
    }
}

pub(crate) fn io_budget(deadline: Instant) -> u64 {
    let remaining = deadline.saturating_duration_since(Instant::now());
    QUERY_IO_LIMIT
        .min((remaining.as_millis() as u64).saturating_mul(FORECAST_BYTES_PER_MILLISECOND))
}
