//! Derived, scope-bound scalar-vector snapshots. Every returned score is
//! computed against the same pinned authoritative view as the source stamp.
use super::catalog::{CatalogRead, Charges, vector_record};
use super::journal::Stamp;
use super::*;
use crate::derived_vector_files::frame::{
    self, BLOCK, Builder, Candidate, DISK_LIMIT, FIELDS, FRAME, HEADER, MAX_RERANK, Region, Row,
    Staging, WORK_BYTES, binding, create_private, encode_row_prefix, invalid, offer_candidate,
    read_header, visible,
};
use crate::derived_vector_files::{ROOT, directory, remove_file, sync_dir, tenant_prefix};
use crate::graph_query::GraphControl;
use crate::graph_store::{GraphSnapshot, View};
use crate::retrieval_vector::quantized::ScalarQuery;
use sha2::{Digest, Sha256};
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

#[path = "disk_delta.rs"]
mod delta;
#[path = "disk_ivf.rs"]
mod ivf;

const MAGIC: &[u8; 8] = b"RLYVQ001";
const IVF_MAGIC: &[u8; 8] = b"RLYVQ002";
pub(super) const DELTA_WORK_BYTES: usize = delta::WORK_BYTES;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    scope_fingerprint: [u8; 32],
    stamp: Stamp,
    rows: usize,
    payload_bytes: u64,
    chain: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    directory_bytes: Option<u32>,
}

fn paths(root: &Path, tenant: &str, scope: &[u8; 32]) -> (PathBuf, PathBuf) {
    let stem = format!("{}-{}", tenant_prefix(tenant), hex::encode(scope));
    (
        root.join(ROOT).join(format!("{stem}.vq")),
        root.join(ROOT).join(format!("{stem}.building")),
    )
}

fn identity<S: CatalogRead>(view: &View<'_, S>) -> Result<[u8; 32]> {
    let scope = view.space.scope;
    Ok(Sha256::digest(serde_json::to_vec(&(
        &scope.tenant,
        &scope.partition,
        view.space.collection,
    ))?)
    .into())
}

pub(super) fn release<S: CatalogRead>(root: &Path, view: &View<'_, S>) -> Result<()> {
    let Some(dir) = directory(root)? else {
        return Ok(());
    };
    let (published, staging) = paths(root, &view.space.scope.tenant, &identity(view)?);
    remove_staging(&staging)?;
    let overlay = delta::path(&published);
    remove_file(&delta::staging(&overlay))?;
    remove_file(&overlay)?;
    remove_file(&published)?;
    sync_dir(&dir)
}

fn remove_staging(staging: &Path) -> Result<()> {
    remove_file(&ivf::scratch_path(staging))?;
    remove_file(staging)
}

pub(super) fn clean_staging<S: CatalogRead>(root: &Path, view: &View<'_, S>) -> Result<()> {
    let (published, staging) = paths(root, &view.space.scope.tenant, &identity(view)?);
    remove_staging(&staging)?;
    remove_file(&delta::staging(&delta::path(&published)))?;
    sync_dir(&root.join(ROOT))
}

fn budget(directory: &Path, new_files: usize, ctl: &GraphControl) -> Result<u64> {
    frame::budget(directory, new_files, || ctl.check())
}

fn row_size(def: &SearchDefinition, record: &VectorRecord) -> usize {
    FIELDS + record.embedding.id.len() + def.vector_storage.code_bytes(def.dimensions)
}

pub(super) fn growth_estimate(def: &SearchDefinition) -> u64 {
    let row = FIELDS + 128 + def.vector_storage.code_bytes(def.dimensions) + 16;
    let bytes = (def.max_records as u64)
        .saturating_mul(row as u64)
        .saturating_add(1 << 20);
    // IVF stages a posting spool alongside the replacement snapshot.
    bytes
        .saturating_mul(if def.vector_storage.is_ivf() { 2 } else { 1 })
        .min(frame::DISK_LIMIT)
}

fn encode_row(def: &SearchDefinition, record: &VectorRecord, block: &mut Vec<u8>) -> Result<()> {
    let source = &record.embedding;
    let (from, until) = validity(&record.properties)?;
    encode_row_prefix(block, &source.id, record.version, from, until);
    def.vector_storage.append_code(&source.values, block);
    Ok(())
}

fn visit_ids<S: CatalogRead>(
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
    mut visit: impl FnMut(String) -> Result<()>,
) -> Result<usize> {
    let mut after = String::new();
    let mut rows = 0;
    loop {
        ctl.check()?;
        view.read_allowance(SCRATCH);
        let ids = view
            .store
            .ids(crate::native_adapter::models::VECTOR, &after, 8)?;
        let Some(last) = ids.last() else { break };
        after.clone_from(last);
        for id in ids {
            ctl.check()?;
            if rows == stamp.definition.max_records {
                return Err(Error::Overloaded);
            }
            crate::native_adapter::models::name(&id)?;
            visit(id)?;
            rows += 1;
        }
    }
    Ok(rows)
}

pub(super) fn work_bytes(def: &SearchDefinition, building: bool) -> usize {
    if def.vector_storage.is_ivf() {
        WORK_BYTES + ivf::work_bytes(def, building)
    } else {
        WORK_BYTES
    }
}

pub(super) fn build<S: CatalogRead>(
    root: &Path,
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
) -> Result<Snapshot> {
    ctl.check()?;
    let dir = match directory(root)? {
        Some(dir) => dir,
        None => {
            let path = root.join(ROOT);
            let mut make = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                make.mode(0o700);
            }
            make.create(&path)?;
            sync_dir(root)?;
            path
        }
    };
    let scope = identity(view)?;
    let (published, staging) = paths(root, &view.space.scope.tenant, &scope);
    let scratch = ivf::scratch_path(&staging);
    remove_staging(&staging)?;
    let overlay = delta::path(&published);
    remove_file(&delta::staging(&overlay))?;
    let indexed = stamp.definition.vector_storage.is_ivf();
    let budget = budget(&dir, 1 + usize::from(indexed), ctl)?;
    if budget < HEADER as u64 {
        return Err(Error::Overloaded);
    }
    let file = create_private(&staging)?;
    let cleanup = Staging(staging);
    let (mut file, meta) = if indexed {
        ivf::build(
            view,
            stamp,
            ctl,
            file,
            scratch,
            budget,
            binding(root, &scope),
        )?
    } else {
        build_linear(view, stamp, ctl, file, budget, binding(root, &scope))?
    };
    let header = make_header(&meta)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header)?;
    file.sync_all()?;
    drop(file);
    ctl.check()?;
    fs::rename(&cleanup.0, &published)?;
    remove_file(&overlay)?;
    sync_dir(&dir)?;
    let file = File::open(published)?;
    Ok(Snapshot {
        file,
        meta,
        overlay: None,
    })
}

pub(super) fn extend_ivf<S: CatalogRead>(
    root: &Path,
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
    charge: Charges,
) -> Result<Option<Snapshot>> {
    if !stamp.definition.vector_storage.is_ivf() || directory(root)?.is_none() {
        return Ok(None);
    }
    let scope = identity(view)?;
    let (published, _) = paths(root, &view.space.scope.tenant, &scope);
    let Some(mut base) = Snapshot::open_base(root, &scope, &published, stamp)? else {
        return Ok(None);
    };
    if base.meta.stamp.head == stamp.head {
        return Ok(None);
    }
    let path = delta::path(&published);
    let mut changes =
        delta::Delta::open(&path, &base.meta)?.unwrap_or_else(|| delta::Delta::empty(&base.meta));
    changes.catch_up(view, stamp, ctl)?;
    let rows = changes.rows(&base.meta)?;
    // An explicit rebuild still repairs base corruption, even in a posting
    // that none of the current queries happen to scan.
    base.verify(ctl)?;
    clean_staging(root, view)?;
    changes.publish(&path, &root.join(ROOT), ctl)?;
    base.overlay = Some(Overlay {
        changes,
        rows,
        journal_entries: 0,
        _charge: charge,
    });
    Ok(Some(base))
}

fn build_linear<S: CatalogRead>(
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
    file: File,
    budget: u64,
    scope_fingerprint: [u8; 32],
) -> Result<(File, Metadata)> {
    let mut builder = Builder::new(file, budget)?;
    visit_ids(view, stamp, ctl, |id| {
        let record = vector_record(view, &stamp.definition, &id)?.ok_or(Error::ResyncRequired)?;
        builder.push(row_size(&stamp.definition, &record), |block| {
            encode_row(&stamp.definition, &record, block)
        })
    })?;
    builder.flush()?;
    let meta = Metadata {
        scope_fingerprint,
        stamp: stamp.clone(),
        rows: builder.rows,
        payload_bytes: builder.bytes,
        chain: builder.chain.finalize().into(),
        directory_bytes: None,
    };
    Ok((builder.file, meta))
}

fn make_header(meta: &Metadata) -> Result<[u8; HEADER]> {
    let magic = if meta.directory_bytes.is_some() {
        IVF_MAGIC
    } else {
        MAGIC
    };
    frame::make_header(magic, meta)
}

pub(super) struct Snapshot {
    file: File,
    meta: Metadata,
    overlay: Option<Overlay>,
}

struct Overlay {
    changes: delta::Delta,
    rows: usize,
    journal_entries: usize,
    _charge: Charges,
}

impl Snapshot {
    pub(super) fn open<S: CatalogRead>(
        root: &Path,
        view: &View<'_, S>,
        stamp: &Stamp,
        query_control: Option<&GraphControl>,
        reserve_delta: impl FnOnce() -> Result<Charges>,
    ) -> Result<Option<Self>> {
        if directory(root)?.is_none() {
            return Ok(None);
        }
        let scope = identity(view)?;
        let (path, _) = paths(root, &view.space.scope.tenant, &scope);
        let Some(mut base) = Self::open_base(root, &scope, &path, stamp)? else {
            return Ok(None);
        };
        if base.meta.stamp.head != stamp.head {
            if !stamp.definition.vector_storage.is_ivf() {
                return Err(Error::ResyncRequired);
            }
            let charge = reserve_delta()?;
            let mut changes = delta::Delta::open_at(&delta::path(&path), &base.meta, stamp.head)?;
            let journal_entries = if changes.head != stamp.head {
                let ctl = query_control.ok_or(Error::ResyncRequired)?;
                changes.catch_up(view, stamp, ctl)?
            } else {
                0
            };
            let rows = changes.rows(&base.meta)?;
            base.overlay = Some(Overlay {
                changes,
                rows,
                journal_entries,
                _charge: charge,
            });
        }
        Ok(Some(base))
    }

    fn open_base(
        root: &Path,
        scope: &[u8; 32],
        path: &Path,
        stamp: &Stamp,
    ) -> Result<Option<Self>> {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return Err(invalid()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut file = File::open(path)?;
        let mut header = [0; HEADER];
        let size = read_header(&mut file, &mut header)?;
        let indexed = &header[..8] == IVF_MAGIC;
        if !indexed && &header[..8] != MAGIC {
            return Err(invalid());
        }
        let meta: Metadata = serde_json::from_slice(&header[10..10 + size])?;
        let minimum = FIELDS
            + 1
            + stamp
                .definition
                .vector_storage
                .code_bytes(stamp.definition.dimensions);
        if meta.stamp.epoch != stamp.epoch || meta.stamp.head > stamp.head {
            return Err(Error::ResyncRequired);
        }
        if meta.stamp.head < 0
            || meta.scope_fingerprint != binding(root, scope)
            || serde_json::to_vec(&meta.stamp.definition)? != serde_json::to_vec(&stamp.definition)?
            || indexed != stamp.definition.vector_storage.is_ivf()
            || indexed != meta.directory_bytes.is_some()
            || meta.directory_bytes.is_some_and(|bytes| {
                !ivf::valid_directory_bytes(&stamp.definition, bytes as usize)
                    || u64::from(bytes) > meta.payload_bytes
            })
            || meta.rows > stamp.definition.max_records
            || meta.payload_bytes > DISK_LIMIT - HEADER as u64
            || meta.payload_bytes < (meta.rows * minimum) as u64
            || file.metadata()?.len() != HEADER as u64 + meta.payload_bytes
        {
            return Err(invalid());
        }
        Ok(Some(Self {
            file,
            meta,
            overlay: None,
        }))
    }

    pub(super) fn state(&self, stamp: &Stamp) -> SearchState {
        let (rows, overlay_bytes) = self
            .overlay
            .as_ref()
            .map_or((self.meta.rows, 0), |overlay| {
                (overlay.rows, overlay.changes.bytes)
            });
        SearchState {
            definition: stamp.definition.clone(),
            source_watermark: stamp.token(),
            indexed_watermark: Some(stamp.token()),
            ready: true,
            records: rows,
            vectors: rows,
            retained_bytes: 0,
            persistent_bytes: Some(self.meta.payload_bytes + HEADER as u64 + overlay_bytes),
        }
    }

    pub(super) fn verify(&mut self, ctl: &GraphControl) -> Result<()> {
        let regions = if self.meta.directory_bytes.is_some() {
            ivf::read_directory(&mut self.file, &self.meta, ctl)?
                .into_iter()
                .map(|list| list.region)
                .collect()
        } else {
            vec![self.linear_region()]
        };
        let definition = &self.meta.stamp.definition;
        let width = definition.vector_storage.code_bytes(definition.dimensions);
        Self::scan(&mut self.file, width, &regions, ctl, |_| Ok(()), None)
    }

    pub(super) fn check_directory(&mut self, ctl: &GraphControl) -> Result<()> {
        if self.meta.directory_bytes.is_some() {
            ivf::read_directory(&mut self.file, &self.meta, ctl)?;
        }
        Ok(())
    }

    fn linear_region(&self) -> Region {
        Region {
            offset: HEADER as u64,
            bytes: self.meta.payload_bytes,
            rows: self.meta.rows,
            chain: self.meta.chain,
        }
    }

    fn scan(
        file: &mut File,
        width: usize,
        regions: &[Region],
        ctl: &GraphControl,
        mut visit: impl FnMut(Row<'_>) -> Result<()>,
        mut profile: Option<&mut frame::ScanStages>,
    ) -> Result<()> {
        let mut block = vec![0; BLOCK];
        for region in regions {
            region.scan(
                file,
                width,
                &mut block,
                &mut || ctl.check(),
                &mut visit,
                profile.as_deref_mut(),
            )?;
        }
        ctl.check()
    }
}

pub(super) fn allows(query: &SearchQuery) -> bool {
    let filter = &query.filter;
    matches!(query.mode, SearchMode::Auto)
        && !query.require_complete
        && query.min_recall.is_none()
        && query.text.is_none()
        && query.vector.is_some()
        && query.eligibility.is_none()
        && filter.ids.is_none()
        && filter.labels.is_empty()
        && filter.equal.is_empty()
        && filter.exclude.is_empty()
        && filter.ranges.is_empty()
}

pub(super) struct DiskHits {
    pub(super) ranked: Vec<SearchHit>,
    pub(super) eligible: usize,
    pub(super) candidates: usize,
    pub(super) scanned: usize,
    pub(super) plan: Option<DiskPlanDetails>,
}

fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1e3
}

fn profile_enabled() -> bool {
    static PROFILE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROFILE.get_or_init(|| {
        std::env::var_os("RELAYDB_VECTOR_PROFILE").is_some_and(|value| value == "1")
    })
}

impl Snapshot {
    fn linear_plan(&self, query: &SearchQuery, ctl: &GraphControl) -> Result<Vec<Region>> {
        if self.meta.rows <= query.rank_window
            || self.meta.rows > query.max_scan
            || self.meta.payload_bytes > io_budget(ctl)
        {
            return Err(Error::Overloaded);
        }
        Ok(vec![self.linear_region()])
    }

    pub(super) fn query<S: CatalogRead>(
        &mut self,
        view: &View<'_, S>,
        stamp: &Stamp,
        query: &SearchQuery,
        ctl: &GraphControl,
    ) -> Result<DiskHits> {
        debug_assert!(allows(query));
        let vector = query
            .vector
            .as_ref()
            .ok_or(Error::Invalid("vector required"))?;
        super::catalog::check_space(&stamp.definition, vector)?;
        let overlay = self.overlay.as_ref();
        let mut timing = (self.meta.directory_bytes.is_some() && profile_enabled())
            .then(|| Box::new(DiskPlanTiming::default()));
        let (regions, mut plan) = if self.meta.directory_bytes.is_some() {
            let (regions, plan) = ivf::plan(
                &mut self.file,
                &self.meta,
                overlay,
                query,
                vector,
                ctl,
                timing.as_deref_mut(),
            )?;
            (regions, Some(plan))
        } else {
            (self.linear_plan(query, ctl)?, None)
        };
        let scorer = ScalarQuery::new(&vector.embedding, vector.distance);
        let limit = query.ef.min(MAX_RERANK);
        let mut best = BinaryHeap::<Candidate>::with_capacity(limit);
        let mut eligible = 0;
        let codec = stamp.definition.vector_storage;
        let width = codec.code_bytes(stamp.definition.dimensions);
        let mut offer =
            |id: &str, version, score| offer_candidate(&mut best, limit, id, version, score);
        let mut scan = timing.as_ref().map(|_| frame::ScanStages::default());
        Self::scan(
            &mut self.file,
            width,
            &regions,
            ctl,
            |row| {
                if overlay.is_some_and(|o| o.changes.shadows(row.id))
                    || !visible(row.from, row.until, query.valid_at)
                {
                    return Ok(());
                }
                eligible += 1;
                if let Some(score) = scorer.score(codec, row.scale, row.code) {
                    offer(row.id, row.version, score);
                }
                Ok(())
            },
            scan.as_mut(),
        )?;
        if let (Some(timing), Some(scan)) = (timing.as_deref_mut(), scan) {
            timing.posting_read_ms = scan.read.as_secs_f64() * 1e3;
            timing.posting_integrity_ms = scan.integrity.as_secs_f64() * 1e3;
            timing.posting_decode_score_and_heap_ms = scan.candidates.as_secs_f64() * 1e3;
        }
        let overlay_start = timing.as_ref().map(|_| Instant::now());
        if let Some(overlay) = overlay {
            for id in overlay.changes.live() {
                ctl.check()?;
                let record =
                    vector_record(view, &stamp.definition, id)?.ok_or(Error::ResyncRequired)?;
                let (from, until) = validity(&record.properties)?;
                if !visible(from, until, query.valid_at) {
                    continue;
                }
                eligible += 1;
                let values = &record.embedding.values;
                if values.iter().any(|&value| value != 0.0) {
                    offer(
                        id,
                        record.version,
                        crate::memory::score(&vector.embedding, values, vector.distance),
                    );
                }
            }
        }
        if let (Some(timing), Some(started)) = (timing.as_deref_mut(), overlay_start) {
            timing.overlay_ms = elapsed_ms(started);
        }

        let rerank_start = timing.as_ref().map(|_| Instant::now());
        let candidates = best.len();
        let mut ranked = Vec::with_capacity(candidates);
        for candidate in best {
            ctl.check()?;
            let record = vector_record(view, &stamp.definition, &candidate.id)?
                .ok_or(Error::ResyncRequired)?;
            let (from, until) = validity(&record.properties)?;
            if record.version != candidate.version
                || !visible(from, until, query.valid_at)
                || matches!(vector.distance, Distance::Cosine)
                    && record.embedding.values.iter().all(|&n| n == 0.0)
            {
                return Err(Error::ResyncRequired);
            }
            let score =
                crate::memory::score(&vector.embedding, &record.embedding.values, vector.distance);
            ranked.push(SearchHit {
                id: candidate.id.clone(),
                version: record.version,
                created_at_ms: record.created_at_ms,
                modified_at_ms: record.modified_at_ms,
                valid_from: from,
                valid_until: until,
                evidence: record.embedding.metadata.get("evidence").cloned(),
                embedding_id: Some(candidate.id),
                vector_version: Some(candidate.version),
                score,
                vector_rank: None,
                vector_score: Some(score),
                text_rank: None,
                text_score: None,
            });
        }
        ranked.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        ranked.truncate(query.rank_window);
        if let (Some(timing), Some(started)) = (timing.as_deref_mut(), rerank_start) {
            timing.authoritative_rerank_ms = elapsed_ms(started);
        }
        if let Some(plan) = &mut plan {
            plan.timing = timing;
        }
        let scanned = plan.as_ref().map_or_else(
            || regions.iter().map(|region| region.rows).sum(),
            |plan| plan.rows_scanned,
        );
        Ok(DiskHits {
            ranked,
            eligible,
            candidates,
            scanned,
            plan,
        })
    }
}

fn io_budget(ctl: &GraphControl) -> u64 {
    frame::io_budget(ctl.deadline)
}

pub(super) fn response(
    disk: DiskHits,
    stamp: &Stamp,
    query: &SearchQuery,
    ctl: &GraphControl,
) -> Result<SearchResult> {
    let routing = disk.plan.as_ref().map_or(0, |plan| plan.lists_total);
    let next_offset =
        (query.offset + query.limit < disk.ranked.len()).then_some(query.offset + query.limit);
    let hits = disk
        .ranked
        .into_iter()
        .enumerate()
        .skip(query.offset)
        .take(query.limit)
        .map(|(i, mut hit)| {
            hit.vector_rank = Some(i + 1);
            hit
        })
        .collect();
    let result = SearchResult::Matches {
        hits,
        watermark: stamp.token(),
        plan: match stamp.definition.vector_storage {
            VectorStorage::DiskInt8 => "disk_int8_rerank",
            VectorStorage::DiskFloat16 => "disk_float16_rerank",
            VectorStorage::DiskIvfInt8 => "disk_ivf_int8_rerank",
            VectorStorage::Resident => unreachable!("a resident index has no disk response"),
        }
        .into(),
        plan_details: SearchPlanDetails {
            reason: PlanReason::DiskCandidates,
            candidates: CandidateSource::Collection,
            fallback: None,
            vector_candidates: Some(disk.candidates),
            estimated_score_components: Some(
                (disk.scanned + disk.candidates + routing) * stamp.definition.dimensions,
            ),
            disk: disk.plan,
        },
        model: stamp.definition.model.clone(),
        model_version: stamp.definition.model_version.clone(),
        dimensions: stamp.definition.dimensions,
        metric: stamp.definition.metric,
        approximate: true,
        incomplete: true,
        eligible: disk.eligible,
        next_offset,
        graph: None,
    };
    if crate::database::encoded_size(&result)? > query.max_result_bytes {
        return Err(Error::Overloaded);
    }
    ctl.check()?;
    Ok(result)
}
