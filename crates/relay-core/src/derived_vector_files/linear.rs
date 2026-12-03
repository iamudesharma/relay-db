//! A scope-bound linear Int8 snapshot over a caller's authoritative records.
//! The caller must serialize publication with the existing maintenance permit
//! and provide its scope and generation from a pinned authoritative view.
use super::frame::{
    BLOCK, Builder, FIELDS, HEADER, MAX_RERANK, Region, Staging, binding, budget, create_private,
    encode_row_prefix, invalid, io_budget, make_header, offer_candidate, read_header, visible,
};
use super::{ROOT, directory, remove_file, sync_dir, tenant_prefix};
use crate::vector_quantized::{ScalarQuery, VectorStorage};
use crate::{Distance, Error, GraphOverloadReason, Result};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub(crate) use super::frame::{Candidate as LinearCandidate, WORK_BYTES};

const MAGIC: &[u8; 8] = b"RLYMVQ01";
const MAX_ROWS: usize = 100_000;
pub(crate) const MAX_BYTES: u64 = 96 << 20;
const CODEC: VectorStorage = VectorStorage::DiskInt8;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    scope: [u8; 32],
    model: [u8; 32],
    stamp: [u8; 32],
    dimensions: usize,
    rows: usize,
    payload_bytes: u64,
    chain: [u8; 32],
}

impl Metadata {
    fn region(&self) -> Region {
        Region {
            offset: HEADER as u64,
            bytes: self.payload_bytes,
            rows: self.rows,
            chain: self.chain,
        }
    }
}

fn paths(dir: &Path, tenant: &str, slot: &[u8; 32]) -> (PathBuf, PathBuf) {
    let stem = format!("{}-{}.memory", tenant_prefix(tenant), hex::encode(slot));
    (
        dir.join(format!("{stem}.vq")),
        dir.join(format!("{stem}.building")),
    )
}

fn check_dimensions(dimensions: usize) -> Result<()> {
    if !(1..=BLOCK - FIELDS - 128).contains(&dimensions) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) struct LinearBuilder {
    builder: Builder,
    staging: Staging,
    published: PathBuf,
    metadata: Metadata,
    prior: String,
}

impl LinearBuilder {
    pub(crate) fn begin(
        root: &Path,
        tenant: &str,
        slot: [u8; 32],
        model: [u8; 32],
        stamp: [u8; 32],
        dimensions: usize,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        check()?;
        check_dimensions(dimensions)?;
        let dir = match directory(root)? {
            Some(dir) => dir,
            None => {
                let mut make = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    make.mode(0o700);
                }
                let path = root.join(ROOT);
                make.create(&path)?;
                sync_dir(root)?;
                path
            }
        };
        let (published, staging) = paths(&dir, tenant, &slot);
        remove_file(&staging)?;
        let available = budget(&dir, 1, check)?.min(MAX_BYTES);
        if available < HEADER as u64 {
            return Err(Error::Overloaded);
        }
        let file = create_private(&staging)?;
        let staging = Staging(staging);
        let builder = Builder::new(file, available)?;
        Ok(Self {
            builder,
            staging,
            published,
            metadata: Metadata {
                scope: binding(root, &slot),
                model,
                stamp,
                dimensions,
                rows: 0,
                payload_bytes: 0,
                chain: [0; 32],
            },
            prior: String::new(),
        })
    }

    /// The encoded bytes are the existing codec's Float32 scale and Int8 code.
    pub(crate) fn push(
        &mut self,
        id: &str,
        version: i64,
        from: Option<i64>,
        until: Option<i64>,
        encoded: &[u8],
    ) -> Result<()> {
        if self.builder.rows >= MAX_ROWS {
            return Err(Error::Overloaded);
        }
        if !(1..=128).contains(&id.len())
            || id <= self.prior.as_str()
            || id.contains('\0')
            || version <= 0
            || encoded.len() != self.metadata.dimensions + 4
            || from.zip(until).is_some_and(|(from, until)| until <= from)
        {
            return Err(invalid());
        }
        let scale = f32::from_le_bytes(encoded[..4].try_into().unwrap());
        if !scale.is_finite() || scale <= 0.0 {
            return Err(invalid());
        }
        self.builder
            .push(FIELDS + id.len() + self.metadata.dimensions, |block| {
                encode_row_prefix(block, id, version, from, until);
                block.extend_from_slice(encoded);
                Ok(())
            })?;
        self.prior.clear();
        self.prior.push_str(id);
        Ok(())
    }

    pub(crate) fn finish(mut self, mut check: impl FnMut() -> Result<()>) -> Result<()> {
        check()?;
        self.builder.flush()?;
        self.metadata.rows = self.builder.rows;
        self.metadata.payload_bytes = self.builder.bytes;
        self.metadata.chain = self.builder.chain.finalize().into();
        self.builder.file.seek(SeekFrom::Start(0))?;
        self.builder
            .file
            .write_all(&make_header(MAGIC, &self.metadata)?)?;
        self.builder.file.sync_all()?;
        let mut staged = LinearFile {
            file: self.builder.file,
            metadata: self.metadata,
        };
        staged.verify(&mut check)?;
        drop(staged);
        check()?;
        fs::rename(&self.staging.0, &self.published)?;
        sync_dir(
            self.published
                .parent()
                .expect("published file has directory"),
        )
    }
}

pub(crate) struct LinearFile {
    file: File,
    metadata: Metadata,
}

pub(crate) struct LinearCandidates {
    pub(crate) rows: usize,
    pub(crate) bytes: u64,
    pub(crate) elapsed: Duration,
    pub(crate) ids: Vec<LinearCandidate>,
}

impl LinearFile {
    /// Validate identity and bounded extent without reading the payload. The
    /// opened inode remains pinned across atomic publication of a replacement.
    pub(crate) fn open(
        root: &Path,
        tenant: &str,
        slot: [u8; 32],
        model: [u8; 32],
        stamp: [u8; 32],
        dimensions: usize,
    ) -> Result<Option<Self>> {
        let Some(dir) = directory(root)? else {
            return Ok(None);
        };
        let (path, _) = paths(&dir, tenant, &slot);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return Err(invalid()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let mut file = File::open(path)?;
        let mut header = [0; HEADER];
        let size = read_header(&mut file, &mut header)?;
        if &header[..8] != MAGIC {
            return Err(invalid());
        }
        let metadata: Metadata = serde_json::from_slice(&header[10..10 + size])?;
        check_dimensions(metadata.dimensions)?;
        if metadata.scope != binding(root, &slot)
            || metadata.rows > MAX_ROWS
            || metadata.payload_bytes > MAX_BYTES - HEADER as u64
            || metadata.payload_bytes < (metadata.rows * (FIELDS + 1 + metadata.dimensions)) as u64
            || file.metadata()?.len() != HEADER as u64 + metadata.payload_bytes
        {
            return Err(invalid());
        }
        if metadata.model != model || metadata.stamp != stamp || metadata.dimensions != dimensions {
            return Ok(None);
        }
        Ok(Some(Self { file, metadata }))
    }

    pub(crate) fn rows(&self) -> usize {
        self.metadata.rows
    }

    pub(crate) fn bytes(&self) -> u64 {
        HEADER as u64 + self.metadata.payload_bytes
    }

    pub(crate) fn fits(&self, deadline: Instant) -> bool {
        self.bytes() <= io_budget(deadline)
    }

    pub(crate) fn verify(&mut self, mut check: impl FnMut() -> Result<()>) -> Result<()> {
        self.metadata.region().scan(
            &mut self.file,
            self.metadata.dimensions,
            &mut vec![0; BLOCK],
            &mut check,
            &mut |_| Ok(()),
            None,
        )
    }

    /// The same approximate scorer and bounded queue as the collection scan.
    /// Callers must hydrate and rerank from the pinned authoritative view.
    pub(crate) fn candidates(
        &mut self,
        values: &[f32],
        at: i64,
        limit: usize,
        deadline: Instant,
        mut check: impl FnMut() -> Result<()>,
        profile: Option<&mut super::frame::ScanStages>,
    ) -> Result<LinearCandidates> {
        if values.len() != self.metadata.dimensions || !(1..=MAX_RERANK).contains(&limit) {
            return Err(Error::Invalid("invalid scalar vector scan"));
        }
        crate::memory::validate_vector(values, Distance::Cosine)?;
        let started = Instant::now();
        if !self.fits(deadline) {
            return Err(Error::Overloaded);
        }
        let scorer = ScalarQuery::new(values, Distance::Cosine);
        let mut best = BinaryHeap::with_capacity(limit);
        self.metadata.region().scan(
            &mut self.file,
            self.metadata.dimensions,
            &mut vec![0; BLOCK],
            &mut || {
                if Instant::now() >= deadline {
                    return Err(Error::GraphOverload(GraphOverloadReason::Deadline));
                }
                check()
            },
            &mut |row| {
                if visible(row.from, row.until, at)
                    && let Some(score) = scorer.score(CODEC, row.scale, row.code)
                {
                    offer_candidate(&mut best, limit, row.id, row.version, score);
                }
                Ok(())
            },
            profile,
        )?;
        Ok(LinearCandidates {
            rows: self.rows(),
            bytes: self.bytes(),
            elapsed: started.elapsed(),
            ids: best.into_sorted_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn encoded(values: &[f32]) -> Vec<u8> {
        let mut code = Vec::new();
        CODEC.append_code(values, &mut code);
        code
    }

    #[test]
    fn linear_snapshot_matches_reference_ranking_and_pins_prior_generation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let slot = [1; 32];
        let model = [2; 32];
        let stamp = [3; 32];
        let mut first = LinearBuilder::begin(root, "tenant", slot, model, stamp, 3, || Ok(()))?;
        first.push("a", 1, None, None, &encoded(&[0.1, 0.9, 0.0]))?;
        first.push("b", 2, None, None, &encoded(&[0.9, 0.1, 0.0]))?;
        first.push("c", 3, None, None, &encoded(&[0.9, 0.1, 0.0]))?;
        first.push("expired", 4, None, Some(10), &encoded(&[1.0, 0.0, 0.0]))?;
        first.finish(|| Ok(()))?;
        let mut pinned = LinearFile::open(root, "tenant", slot, model, stamp, 3)?.unwrap();
        assert!(LinearFile::open(root, "other-tenant", slot, model, stamp, 3)?.is_none());
        assert!(LinearFile::open(root, "tenant", slot, [9; 32], stamp, 3)?.is_none());
        assert!(LinearFile::open(root, "tenant", slot, model, stamp, 2)?.is_none());
        assert!(!pinned.fits(Instant::now()));

        let second_stamp = [4; 32];
        let mut second =
            LinearBuilder::begin(root, "tenant", slot, model, second_stamp, 3, || Ok(()))?;
        second.push("a", 5, None, None, &encoded(&[1.0, 0.0, 0.0]))?;
        second.finish(|| Ok(()))?;
        assert!(LinearFile::open(root, "tenant", slot, model, stamp, 3)?.is_none());
        let mut current = LinearFile::open(root, "tenant", slot, model, second_stamp, 3)?.unwrap();

        let query = [1.0, 0.0, 0.0];
        let deadline = Instant::now() + Duration::from_secs(2);
        let candidates = pinned.candidates(&query, 10, 2, deadline, || Ok(()), None)?;
        assert_eq!(candidates.rows, 4);
        assert_eq!(candidates.bytes, pinned.bytes());
        assert!(candidates.elapsed <= Duration::from_secs(2));
        assert_eq!(
            candidates
                .ids
                .iter()
                .map(|row| (row.id.as_str(), row.version))
                .collect::<Vec<_>>(),
            [("b", 2), ("c", 3)]
        );
        let candidates = current.candidates(&query, 10, 2, deadline, || Ok(()), None)?;
        assert_eq!(candidates.ids[0].id, "a");
        assert_eq!(candidates.ids[0].version, 5);
        Ok(())
    }

    #[test]
    fn linear_snapshot_rejects_corruption_and_discards_cancelled_staging() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let slot = [1; 32];
        let model = [2; 32];
        let stamp = [3; 32];
        let mut first = LinearBuilder::begin(root, "tenant", slot, model, stamp, 3, || Ok(()))?;
        let code = encoded(&[1.0, 0.0, 0.0]);
        first.push("only", 1, None, None, &code)?;
        first.finish(|| Ok(()))?;

        let mut second = LinearBuilder::begin(root, "tenant", slot, model, [4; 32], 3, || Ok(()))?;
        second.push("only", 2, None, None, &code)?;
        assert!(matches!(
            second.finish(|| Err(Error::GraphOverload(GraphOverloadReason::Cancelled))),
            Err(Error::GraphOverload(GraphOverloadReason::Cancelled))
        ));
        let (published, staging) = paths(&root.join(ROOT), "tenant", &slot);
        assert!(!staging.exists());
        let mut snapshot = LinearFile::open(root, "tenant", slot, model, stamp, 3)?.unwrap();
        assert!(matches!(
            snapshot.candidates(
                &[1.0, 0.0, 0.0],
                0,
                1,
                Instant::now() + Duration::from_secs(2),
                || Err(Error::GraphOverload(GraphOverloadReason::Cancelled)),
                None,
            ),
            Err(Error::GraphOverload(GraphOverloadReason::Cancelled))
        ));

        let mut file = File::options().write(true).open(published)?;
        file.seek(SeekFrom::End(-1))?;
        file.write_all(&[42])?;
        assert!(matches!(snapshot.verify(|| Ok(())), Err(Error::Layout(_))));
        Ok(())
    }
}
