//! Bounded ordered candidate postings over authoritative persistent memory records.
use super::diagnostic::millis;
use super::recall::tokens;
use super::store::{Pointer, State, hash, validate_after};
use super::*;
use crate::retrieval_text::tokenizer;
use crate::storage::DocumentSnapshot;
use crate::vector_quantized::{ScalarQuery, VectorStorage};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::time::Instant;

pub(super) const COVERAGE: &str = "candidate-coverage-v1";
const EXPIRY: &str = "candidate-expiry-v1";
const SCALAR_RESIDUAL: &str = "candidate-scalar-residual-v1";
const TEXT_RESIDUAL: &str = "candidate-text-residual-v1";
const MAX_POSTINGS: usize = 14;
const MAX_SCALARS: usize = 7;
const MAX_QUERY_TERMS: usize = 8;
const MAX_EXPANSIONS: usize = 8;
const SEMANTIC_GROUP_SLOTS: usize = 8;
const SEARCH_GENERATION: u8 = 3;
const HISTORY: &str = "candidate-history-v2";
const MAX_COORDINATES: usize = 4;
const COMPACT_MIN_TIMEOUT_MS: u64 = 1250;
const COMPACT_MAX_ROWS: usize = 100_000;
const COMPACT_MAX_BYTES: usize = 96 << 20;
const COMPACT_PAGE_ROWS: u32 = crate::storage::MAX_PAGE_ROWS;

pub(super) fn allows_disk_scan(query: &MemoryRecall) -> bool {
    query.timeout_ms >= 250
        && query.embedding.is_some()
        && query.text.is_none()
        && query.category.is_none()
        && query.key.is_none()
        && query.subject.is_none()
        && query.properties.is_empty()
        && query.identities.is_none()
        && query.valid_at_ms.is_none()
        && query.known_at_ms.is_none()
        && query.voice_fence.is_none()
        && query.conversation.is_none()
}

pub(super) fn allows_maintenance_scan(query: &MemoryRecall) -> bool {
    query.timeout_ms >= COMPACT_MIN_TIMEOUT_MS && allows_disk_scan(query)
}

fn lexical_terms(text: &str) -> Result<BTreeSet<String>> {
    let mut terms = tokens(text);
    terms.extend(tokenizer::tokens(text)?);
    Ok(terms)
}

#[derive(Deserialize, Serialize)]
pub(super) struct Coverage {
    after: Option<String>,
    complete: bool,
    #[serde(default)]
    generation: u8,
    #[serde(default)]
    base_complete: bool,
}

impl Coverage {
    pub(super) fn ready() -> Self {
        Self {
            after: None,
            complete: true,
            generation: SEARCH_GENERATION,
            base_complete: true,
        }
    }

    pub(super) fn base_ready(&self) -> bool {
        self.complete || self.base_complete
    }

    pub(super) fn has_scalar_projection(&self) -> bool {
        self.complete && self.generation == SEARCH_GENERATION
    }

    fn reply(self, indexed: usize) -> PersistentMemoryResult {
        PersistentMemoryResult::Reindexed {
            indexed,
            next_after: self.after,
            complete: self.complete,
        }
    }
}

fn bucket(kind: &str, values: &[&str]) -> String {
    format!("candidate-v1-{}", hash(kind, values))
}

pub(super) fn group_bucket(category: &str, key: &str) -> String {
    bucket("category-key", &[category, key])
}

fn property_bucket(name: &str, value: &Value) -> Result<String> {
    // JSON floating point equality treats negative zero as positive zero.
    let encoded = if matches!(value, Value::Number(number) if number.is_f64() && number.as_f64() == Some(0.0))
    {
        "0.0".to_owned()
    } else {
        serde_json::to_string(value)?
    };
    Ok(bucket("property", &[name, &encoded]))
}

pub(super) fn model_bucket(model: &str, version: &str, dimensions: usize) -> String {
    bucket("embedding", &[model, version, &dimensions.to_string()])
}

fn coordinate_bucket(embedding: &MemoryEmbedding, dimension: usize, positive: bool) -> String {
    bucket(
        "embedding-coordinate-v2",
        &[
            &embedding.model,
            &embedding.version,
            &embedding.values.len().to_string(),
            &dimension.to_string(),
            if positive { "+" } else { "-" },
        ],
    )
}

fn norm(embedding: &MemoryEmbedding) -> f64 {
    embedding
        .values
        .iter()
        .map(|&value| f64::from(value).powi(2))
        .sum::<f64>()
        .sqrt()
}

#[derive(PartialEq, Eq)]
struct VectorPosting {
    bucket: String,
    score: u32,
}

#[derive(PartialEq, Eq)]
struct ScalarPosting {
    bucket: String,
    code: String,
}

impl ScalarPosting {
    fn new(embedding: &MemoryEmbedding) -> Self {
        let mut code = Vec::with_capacity(embedding.values.len() + 4);
        VectorStorage::DiskInt8.append_code(&embedding.values, &mut code);
        Self {
            bucket: model_bucket(&embedding.model, &embedding.version, embedding.values.len()),
            code: hex::encode(code),
        }
    }
}

impl VectorPosting {
    fn new(embedding: &MemoryEmbedding) -> Option<Self> {
        let (dimension, value) = embedding
            .values
            .iter()
            .enumerate()
            .rev()
            .max_by(|(_, a), (_, b)| a.abs().total_cmp(&b.abs()))?;
        let magnitude = (f64::from(value.abs()) / norm(embedding)) as f32;
        (magnitude.is_finite() && magnitude > 0.0).then(|| Self {
            bucket: coordinate_bucket(embedding, dimension, value.is_sign_positive()),
            score: !magnitude.min(1.0).to_bits(),
        })
    }

    fn id(&self, order: &str) -> String {
        format!("{:08x}/{order}", self.score)
    }
}

#[derive(Default)]
pub(super) struct IndexKeys {
    buckets: BTreeSet<String>,
    expiry: Option<i64>,
    vector: Option<VectorPosting>,
    scalar: Option<ScalarPosting>,
    history: bool,
}

impl IndexKeys {
    pub(super) fn changes_projection(&self, next: &Self) -> bool {
        self.scalar != next.scalar
    }

    pub(super) fn from_indexed(state: &State) -> Result<Self> {
        let Some(current) = state.current.as_ref().filter(|_| state.indexed) else {
            return Ok(Self::default());
        };
        let record = &current.record;
        let mut buckets = BTreeSet::from([
            bucket("category", &[&record.category]),
            bucket("key", &[&record.key]),
            group_bucket(&record.category, &record.key),
        ]);
        if let Some(model) = &record.embedding_model {
            buckets.insert(model_bucket(&model.model, &model.version, model.dimensions));
        }
        let versions = std::iter::once(record).chain(state.history.iter().rev());
        let mut scalars = Vec::new();
        for revision in versions.clone() {
            if let Some(subject) = &revision.subject {
                let key = bucket("subject", &[subject]);
                if !scalars.contains(&key) {
                    scalars.push(key);
                }
            }
            for (name, value) in &revision.properties {
                let key = property_bucket(name, value)?;
                if !scalars.contains(&key) {
                    scalars.push(key);
                }
            }
        }
        if scalars.len() > MAX_SCALARS {
            buckets.insert(SCALAR_RESIDUAL.to_owned());
        }
        buckets.extend(scalars.into_iter().take(MAX_SCALARS));
        'versions: for revision in versions {
            for term in lexical_terms(&revision.text)? {
                let key = bucket("term", &[&term]);
                if buckets.contains(&key) {
                    continue;
                }
                // Reserve the last slot to identify a truncated term projection.
                if buckets.len() == MAX_POSTINGS - 1 {
                    buckets.insert(TEXT_RESIDUAL.to_owned());
                    break 'versions;
                }
                buckets.insert(key);
            }
        }
        let expiry = std::iter::once(record)
            .chain(&state.history)
            .filter_map(|record| record.retention_until_ms)
            .min();
        let vector = state
            .search_enriched
            .then_some(current.embedding.as_ref())
            .flatten()
            .and_then(VectorPosting::new);
        Ok(Self {
            buckets,
            expiry,
            vector,
            scalar: state
                .scalar_projection
                .then_some(current.embedding.as_ref())
                .flatten()
                .map(ScalarPosting::new),
            history: state.search_enriched && !state.history.is_empty(),
        })
    }
}

fn expiry_id(expiry: i64, order: &str) -> String {
    format!("{:016x}/{order}", expiry as u64)
}

fn expiry_cursor(id: &str) -> Result<(&str, i64)> {
    let Some((stamp, order)) = id.split_once('/') else {
        return Err(Error::Invalid("invalid memory expiry cursor"));
    };
    if stamp.len() != 16 {
        return Err(Error::Invalid("invalid memory expiry cursor"));
    }
    validate_after(Some(order))?;
    let expiry = i64::from_str_radix(stamp, 16)
        .map_err(|_| Error::Invalid("invalid memory expiry cursor"))?;
    Ok((order, expiry))
}

impl Store<'_, '_> {
    pub(super) async fn coverage(&self) -> Result<Option<(i64, Coverage)>> {
        self.load(COVERAGE, "index".to_owned()).await
    }

    pub(super) fn insert_coverage(&self, coverage: Coverage) -> Result<Mutation> {
        self.insert(COVERAGE, "index".to_owned(), coverage)
    }

    pub(super) fn change_postings(
        &self,
        before: &IndexKeys,
        after: &IndexKeys,
        id: &str,
        writes: &mut Vec<Mutation>,
    ) -> Result<()> {
        for kind in before.buckets.difference(&after.buckets) {
            writes.push(Mutation::Delete {
                collection: self.namespace(kind),
                id: id.to_owned(),
            });
        }
        for kind in after.buckets.difference(&before.buckets) {
            if let Some(posting) = after.scalar.as_ref().filter(|p| &p.bucket == kind) {
                writes.push(self.insert(
                    kind,
                    id.to_owned(),
                    serde_json::json!({ "code": posting.code }),
                )?);
            } else {
                writes.push(self.insert(kind, id.to_owned(), BTreeMap::<String, String>::new())?);
            }
        }
        if let Some(posting) = &after.scalar
            && before.scalar.as_ref() != Some(posting)
            && before.buckets.contains(&posting.bucket)
        {
            writes.push(Mutation::Upsert {
                collection: self.namespace(&posting.bucket),
                document: Document {
                    id: id.to_owned(),
                    body: serde_json::json!({ "code": posting.code }),
                },
            });
        }
        if before.vector != after.vector {
            if let Some(vector) = &before.vector {
                writes.push(Mutation::Delete {
                    collection: self.namespace(&vector.bucket),
                    id: vector.id(id),
                });
            }
            if let Some(vector) = &after.vector {
                writes.push(self.insert(
                    &vector.bucket,
                    vector.id(id),
                    BTreeMap::<String, String>::new(),
                )?);
            }
        }
        if before.history != after.history {
            writes.push(if after.history {
                self.insert(HISTORY, id.to_owned(), BTreeMap::<String, String>::new())?
            } else {
                Mutation::Delete {
                    collection: self.namespace(HISTORY),
                    id: id.to_owned(),
                }
            });
        }
        if before.expiry != after.expiry {
            if let Some(expiry) = before.expiry {
                writes.push(Mutation::Delete {
                    collection: self.namespace(EXPIRY),
                    id: expiry_id(expiry, id),
                });
            }
            if let Some(expiry) = after.expiry {
                writes.push(self.insert(
                    EXPIRY,
                    expiry_id(expiry, id),
                    BTreeMap::<String, String>::new(),
                )?);
            }
        }
        Ok(())
    }

    pub(super) async fn reindex(&self, after: Option<String>) -> Result<PersistentMemoryResult> {
        validate_after(after.as_deref())?;
        let _slot = self
            .tenant
            .db
            .search_permit(SearchWork::Maintenance, PermitWork::MemoryReindex)?;
        let checkpoint = self.coverage().await?;
        let (revision, cursor, base_complete) = match checkpoint {
            Some((_, state)) if state.generation == SEARCH_GENERATION && state.complete => {
                return Ok(state.reply(0));
            }
            Some((revision, state)) => {
                if after.is_some() && after != state.after {
                    return Err(Error::VersionConflict);
                }
                let base_complete = state.base_ready();
                let cursor = (state.generation == SEARCH_GENERATION)
                    .then_some(state.after)
                    .flatten();
                (Some(revision), cursor, base_complete)
            }
            None if after.is_some() => return Err(Error::VersionConflict),
            None => (None, None, false),
        };
        let rows = self.page(cursor.as_deref(), 5).await?;
        let count = rows.len();
        let mut seen = 0;
        let mut last = cursor;
        let mut indexed = 0;
        let mut writes = Vec::new();
        let mut changes_projection = false;
        for row in rows.into_iter().take(4) {
            let id = row.document.id;
            let mut state: State = serde_json::from_value(row.document.body)?;
            if !state.indexed || !state.search_enriched || !state.scalar_projection {
                let authorized = state
                    .current
                    .iter()
                    .map(|cur| &cur.record)
                    .chain(&state.history)
                    .all(|record| self.source_allowed(&record.source));
                let before = IndexKeys::from_indexed(&state)?;
                state.indexed = true;
                state.search_enriched = true;
                state.scalar_projection = true;
                let mut step = Vec::new();
                let next = IndexKeys::from_indexed(&state)?;
                self.change_postings(&before, &next, &id, &mut step)?;
                step.push(self.update(id.clone(), row.version, state)?);
                let changes = changes_projection || before.changes_projection(&next);
                // Reserve the progress and, when needed, projection entries.
                if writes.len() + step.len() + 1 + usize::from(changes) > 32 {
                    break;
                }
                changes_projection = changes;
                writes.extend(step);
                indexed += usize::from(authorized);
            }
            seen += 1;
            last = Some(id);
        }
        let progress = Coverage {
            after: if seen == count { None } else { last },
            complete: seen == count,
            generation: SEARCH_GENERATION,
            base_complete: base_complete || seen == count,
        };
        writes.push(match revision {
            Some(expected_version) => Mutation::CompareAndSwap {
                collection: self.namespace(COVERAGE),
                document: Document {
                    id: "index".to_owned(),
                    body: serde_json::to_value(&progress)?,
                },
                expected_version,
            },
            None => self.insert_coverage(Coverage {
                after: progress.after.clone(),
                complete: progress.complete,
                generation: progress.generation,
                base_complete: progress.base_complete,
            })?,
        });
        if changes_projection {
            writes.push(self.linear_generation());
        }
        self.commit(writes).await?;
        Ok(progress.reply(indexed))
    }
}

struct Candidates {
    ids: Vec<String>,
    complete: bool,
}

struct ScalarCandidate {
    order_key: String,
    similarity: f64,
}

impl Ord for ScalarCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        // The least relevant candidate is on top so a better one can evict it.
        other
            .similarity
            .total_cmp(&self.similarity)
            .then_with(|| self.order_key.cmp(&other.order_key))
    }
}
impl PartialOrd for ScalarCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for ScalarCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for ScalarCandidate {}

struct ScalarScan {
    candidates: Candidates,
    covered: bool,
}

impl Candidates {
    fn empty() -> Self {
        Self {
            ids: Vec::new(),
            complete: true,
        }
    }

    fn extend(&mut self, rows: Candidates) {
        self.complete &= rows.complete;
        for id in rows.ids {
            if self.ids.contains(&id) {
                continue;
            }
            if self.ids.len() == MAX_SCAN as usize {
                self.complete = false;
                break;
            }
            self.ids.push(id);
        }
    }

    fn cap(&mut self, limit: usize) {
        self.complete &= self.ids.len() <= limit;
        self.ids.truncate(limit);
    }
}

pub(super) struct DiscoveredMemory {
    pub rows: Vec<VersionedDocument>,
    pub complete: bool,
    pub membership: BTreeMap<String, u8>,
}

struct Discovery<'a> {
    view: &'a dyn DocumentSnapshot,
    prefix: &'a str,
    collection: &'a str,
    deadline: Instant,
    diagnostics: Option<&'a mut MemoryDiscoveryDiagnostics>,
    disk: Option<&'a linear::Query>,
}

impl Discovery<'_> {
    fn check(&self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(Error::GraphOverload(crate::GraphOverloadReason::Deadline));
        }
        Ok(())
    }

    fn namespace(&self, kind: &str) -> String {
        format!("{}/{kind}/{}", self.prefix, self.collection)
    }

    fn observe(&mut self, measure: impl FnOnce(&mut MemoryDiscoveryDiagnostics)) {
        if let Some(report) = self.diagnostics.as_deref_mut() {
            measure(report);
        }
    }

    fn list(&mut self, kind: &str, after: &str, limit: u32) -> Result<Vec<VersionedDocument>> {
        self.check()?;
        let started = self.diagnostics.as_ref().map(|_| Instant::now());
        let rows = self.view.list(&self.namespace(kind), after, limit)?;
        if let Some(started) = started {
            self.observe(|measure| {
                measure.storage_reads += 1;
                measure.storage_ms += millis(started);
                if kind != "records" {
                    measure.posting_lists += 1;
                    measure.posting_rows += rows.len();
                }
            });
        }
        Ok(rows)
    }

    fn get(&mut self, kind: &str, id: &str) -> Result<Option<VersionedDocument>> {
        self.check()?;
        let started = self.diagnostics.as_ref().map(|_| Instant::now());
        let row = self.view.get(&self.namespace(kind), id)?;
        if let Some(started) = started {
            self.observe(|measure| {
                measure.storage_reads += 1;
                measure.storage_ms += millis(started);
            });
        }
        Ok(row)
    }

    fn ids(&mut self, kind: &str) -> Result<Candidates> {
        let rows = self.list(kind, "", MAX_SCAN + 1)?;
        Ok(Candidates {
            complete: rows.len() <= MAX_SCAN as usize,
            ids: rows
                .into_iter()
                .take(MAX_SCAN as usize)
                .map(|row| row.document.id)
                .collect(),
        })
    }

    fn coverage(&mut self) -> Result<Option<Coverage>> {
        self.get(COVERAGE, "index")?
            .map(|row| serde_json::from_value(row.document.body))
            .transpose()
            .map_err(Into::into)
    }

    fn records(&mut self, ids: Vec<String>) -> Result<Vec<VersionedDocument>> {
        let started = self.diagnostics.as_ref().map(|_| Instant::now());
        let collection = self.namespace("records");
        let mut rows = Vec::with_capacity(ids.len());
        for batch in ids.chunks(crate::storage::SNAPSHOT_BATCH_KEYS) {
            self.check()?;
            let batch_start = self.diagnostics.as_ref().map(|_| Instant::now());
            let loaded = self
                .view
                .get_many(&collection, batch, &mut || self.check())?;
            if let Some(batch_start) = batch_start {
                self.observe(|measure| {
                    measure.storage_reads += 1;
                    measure.storage_ms += millis(batch_start);
                    measure.hydration_keys += batch.len();
                    measure.hydration_batches += 1;
                });
            }
            for row in loaded {
                rows.push(
                    row.ok_or_else(|| Error::Layout("missing indexed memory record".into()))?,
                );
            }
        }
        self.check()?;
        if let Some(started) = started {
            self.observe(|measure| measure.hydrate_ms += millis(started));
        }
        Ok(rows)
    }

    fn referenced_records(
        &mut self,
        identities: &[MemoryRevisionRef],
    ) -> Result<Vec<VersionedDocument>> {
        let mut orders = BTreeSet::new();
        for identity in identities {
            if let Some(row) = self.get("identity", &hash("id", &[&identity.id]))? {
                let pointer: Pointer = serde_json::from_value(row.document.body)?;
                orders.insert(pointer.order_key);
            }
        }
        self.records(orders.into_iter().collect())
    }

    fn structured(&mut self, query: &MemoryRecall) -> Result<Option<Candidates>> {
        let exact = match (&query.category, &query.key) {
            (Some(category), Some(key)) => Some(group_bucket(category, key)),
            (Some(category), None) => Some(bucket("category", &[category])),
            (None, Some(key)) => Some(bucket("key", &[key])),
            (None, None) => None,
        };
        let mut best = exact.as_deref().map(|key| self.ids(key)).transpose()?;
        if best.as_ref().is_some_and(|plan| plan.ids.is_empty()) {
            return Ok(best);
        }
        let mut approximate = Vec::new();
        if let Some(subject) = &query.subject {
            approximate.push(bucket("subject", &[subject]));
        }
        for (name, value) in &query.properties {
            approximate.push(property_bucket(name, value)?);
        }
        if !approximate.is_empty() {
            let residual = self.ids(SCALAR_RESIDUAL)?;
            if residual.complete {
                for key in approximate {
                    let mut indexed = self.ids(&key)?;
                    indexed.extend(Candidates {
                        ids: residual.ids.clone(),
                        complete: true,
                    });
                    if best.as_ref().is_none_or(|current| {
                        (indexed.complete, std::cmp::Reverse(indexed.ids.len()))
                            > (current.complete, std::cmp::Reverse(current.ids.len()))
                    }) {
                        best = Some(indexed);
                    }
                }
            } else if best.is_none() {
                let mut indexed = self.ids(&approximate[0])?;
                indexed.extend(residual);
                best = Some(indexed);
            }
        }
        Ok(best)
    }

    fn projected(&mut self, embedding: &MemoryEmbedding, limit: u32) -> Result<Candidates> {
        let mut dimensions: Vec<_> = embedding
            .values
            .iter()
            .enumerate()
            .filter(|(_, value)| **value != 0.0)
            .collect();
        dimensions.sort_by(|(_, left), (_, right)| right.abs().total_cmp(&left.abs()));
        dimensions.truncate(MAX_COORDINATES);
        self.observe(|measure| measure.coordinate_probes += dimensions.len());
        if dimensions.is_empty() {
            return Ok(Candidates {
                ids: vec![],
                complete: false,
            });
        }
        let per_coordinate = limit / dimensions.len() as u32;
        let mut proposals = Vec::with_capacity(limit as usize);
        for (dimension, value) in dimensions {
            let kind = coordinate_bucket(embedding, dimension, value.is_sign_positive());
            for row in self.list(&kind, "", per_coordinate)? {
                let (raw, order) = row
                    .document
                    .id
                    .split_once('/')
                    .ok_or_else(|| Error::Layout("invalid memory vector posting".into()))?;
                let magnitude = u32::from_str_radix(raw, 16)
                    .map(|bits| f32::from_bits(!bits))
                    .ok()
                    .filter(|score| raw.len() == 8 && *score > 0.0 && *score <= 1.0)
                    .ok_or_else(|| Error::Layout("invalid memory vector posting score".into()))?;
                proposals.push((
                    f64::from(value.abs()) * f64::from(magnitude),
                    validate_after(Some(order))?,
                ));
            }
        }
        proposals.sort_by(|(a, id_a), (b, id_b)| b.total_cmp(a).then_with(|| id_a.cmp(id_b)));
        self.observe(|measure| measure.projected_rows += proposals.len());
        Ok(Candidates {
            ids: proposals.into_iter().map(|(_, order)| order).collect(),
            complete: false,
        })
    }

    fn scan_scalar_postings(
        &mut self,
        kind: &str,
        query: &MemoryEmbedding,
        slots: usize,
    ) -> Result<Option<ScalarScan>> {
        let started = Instant::now();
        // Keep one quarter of the remaining request for fetching authoritative
        // rows, checking evidence and assembling the context.
        let stop = started + self.deadline.saturating_duration_since(started) * 3 / 4;
        let scorer = ScalarQuery::new(&query.values, crate::Distance::Cosine);
        let mut known = 0;
        let mut after = String::new();
        let mut code = vec![0u8; query.values.len() + 4];
        let max_rows = COMPACT_MAX_ROWS.min(COMPACT_MAX_BYTES / (2 * code.len()));
        let mut best = BinaryHeap::<ScalarCandidate>::with_capacity(slots);
        let mut covered = false;
        let mut cutoff = None;
        while Instant::now() < stop {
            let page_limit = ((max_rows - known) as u32).clamp(1, COMPACT_PAGE_ROWS);
            let page = self.list(kind, &after, page_limit)?;
            if page.is_empty() {
                covered = true;
                break;
            }
            if known == max_rows {
                cutoff = Some("row_or_byte_budget");
                break;
            }
            let length = page.len();
            after.clone_from(&page.last().expect("nonempty page").document.id);
            for row in page {
                let Some(raw) = row.document.body.get("code").and_then(Value::as_str) else {
                    // Mixed catalogs can result from recovery using an older
                    // writer. Keep the previously supported scoped plan.
                    cutoff = Some("missing_code");
                    break;
                };
                let Ok(()) = hex::decode_to_slice(raw, &mut code) else {
                    cutoff = Some("invalid_code");
                    break;
                };
                let (scalar, values) = code.split_at(4);
                let scale = f32::from_le_bytes(scalar.try_into().expect("four bytes"));
                if !scale.is_finite() || scale <= 0.0 {
                    cutoff = Some("invalid_code");
                    break;
                }
                let Some(similarity) = scorer.score(VectorStorage::DiskInt8, scale, values) else {
                    cutoff = Some("invalid_code");
                    break;
                };
                known += 1;
                let candidate = ScalarCandidate {
                    order_key: row.document.id,
                    similarity,
                };
                if best.len() < slots {
                    best.push(candidate);
                } else if let Some(mut weakest) = best.peek_mut()
                    && candidate < *weakest
                {
                    *weakest = candidate;
                }
            }
            if cutoff.is_some() {
                break;
            }
            if length < page_limit as usize {
                covered = true;
                break;
            }
        }
        self.observe(|measure| {
            measure.compact_rows_scored += known;
            measure.compact_encoded_bytes += known * code.len() * 2;
            measure.compact_covered = covered;
            measure.compact_cutoff = cutoff.or((!covered).then_some("time_budget"));
        });
        if matches!(cutoff, Some("missing_code" | "invalid_code")) {
            return Ok(None);
        }
        Ok(Some(ScalarScan {
            candidates: Candidates {
                ids: best
                    .into_sorted_vec()
                    .into_iter()
                    .map(|p| p.order_key)
                    .collect(),
                // Even a full scan chooses candidates at Int8 precision, and
                // authority, evidence and context limits are evaluated later.
                complete: false,
            },
            covered,
        }))
    }

    fn ranked(&mut self, query: &MemoryRecall, compact: bool) -> Result<Option<Candidates>> {
        if query.text.is_none() && query.embedding.is_none() {
            return Ok(None);
        }
        self.observe(|measure| measure.plan = "ranked_postings");
        let mut candidates = Candidates::empty();
        let mut lists = Vec::new();
        if let Some(text) = &query.text {
            let terms = lexical_terms(text)?;
            candidates.complete = terms.len() <= MAX_QUERY_TERMS;
            for term in terms.into_iter().take(MAX_QUERY_TERMS) {
                lists.push(self.ids(&bucket("term", &[&term]))?);
            }
        }
        if let Some(embedding) = &query.embedding {
            let kind = model_bucket(&embedding.model, &embedding.version, embedding.values.len());
            let compatible = self.ids(&kind)?;
            if !compatible.complete {
                self.observe(|measure| measure.plan = "coordinate_postings");
                let semantic_slots = MAX_SCAN as usize - SEMANTIC_GROUP_SLOTS;
                if let Some(access) = self.disk
                    && let Some(ids) = access.candidates(
                        self.view,
                        embedding,
                        self.deadline,
                        semantic_slots,
                        self.diagnostics.as_deref_mut(),
                    )?
                {
                    self.observe(|measure| measure.plan = "disk_int8");
                    return Ok(Some(Candidates {
                        ids,
                        complete: false,
                    }));
                }
                if compact
                    && let Some(mut scan) =
                        self.scan_scalar_postings(&kind, embedding, semantic_slots)?
                {
                    if scan.covered {
                        self.observe(|measure| measure.plan = "compact_model_scan");
                        return Ok(Some(scan.candidates));
                    }
                    // Retain some coverage of regions outside a partial
                    // linear scan through the incumbent coordinate index.
                    scan.candidates.ids.truncate(semantic_slots / 2);
                    if !scan.candidates.ids.is_empty() {
                        self.observe(|measure| measure.plan = "compact_and_coordinate");
                    }
                    candidates.extend(scan.candidates);
                }
                let budget = if query.text.is_some() {
                    MAX_SCAN / 2
                } else {
                    MAX_SCAN
                };
                candidates.extend(self.projected(embedding, budget)?);
            }
            lists.push(compatible);
        }
        lists.sort_by_key(|list| (!list.complete, list.ids.len()));
        for list in lists {
            candidates.extend(list);
        }
        if query.text.is_some() {
            candidates.extend(self.ids(TEXT_RESIDUAL)?);
        }
        Ok(Some(candidates))
    }

    fn expand_groups(
        &mut self,
        candidates: &mut Candidates,
        rows: &[VersionedDocument],
    ) -> Result<()> {
        if !candidates.complete && candidates.ids.len() == MAX_SCAN as usize {
            return Ok(());
        }
        let mut groups = Vec::new();
        for row in rows {
            let state: State = serde_json::from_value(row.document.body.clone())?;
            if let Some(current) = state.current {
                let key = group_bucket(&current.record.category, &current.record.key);
                if !groups.contains(&key) {
                    groups.push(key);
                }
            }
        }
        candidates.complete &= groups.len() <= MAX_EXPANSIONS;
        for key in groups.into_iter().take(MAX_EXPANSIONS) {
            candidates.extend(self.ids(&key)?);
        }
        Ok(())
    }

    fn resolve(
        &mut self,
        query: &MemoryRecall,
        allow_compact: bool,
        limit: usize,
    ) -> Result<(Vec<VersionedDocument>, bool)> {
        if let Some(identities) = &query.identities {
            self.observe(|measure| measure.plan = "identities");
            return Ok((self.referenced_records(identities)?, true));
        }
        let explicit_time = query.valid_at_ms.is_some() || query.known_at_ms.is_some();
        let unfiltered = query.category.is_none()
            && query.key.is_none()
            && query.subject.is_none()
            && query.properties.is_empty()
            && query.text.is_none()
            && query.embedding.is_none()
            && !explicit_time;
        let coverage = if unfiltered { None } else { self.coverage()? };
        let ready = coverage.as_ref().is_some_and(Coverage::base_ready);
        let legacy = if ready {
            None
        } else {
            let mut rows = self.list("records", "", limit as u32 + 1)?;
            let complete = rows.len() <= limit;
            if complete || unfiltered {
                self.observe(|measure| measure.plan = "record_range");
                rows.truncate(limit);
                return Ok((rows, complete));
            }
            Some(Candidates {
                ids: rows.into_iter().map(|row| row.document.id).collect(),
                complete: false,
            })
        };

        let structured = self.structured(query)?;
        if let Some(plan) = structured.as_ref()
            && plan.complete
            && ready
        {
            self.observe(|measure| measure.plan = "structured_postings");
            let ids = plan.ids.iter().take(limit).cloned().collect();
            return Ok((self.records(ids)?, plan.ids.len() <= limit));
        }
        self.observe(|measure| measure.plan = "bounded_posting_range");
        let projection_ready = coverage
            .as_ref()
            .is_some_and(Coverage::has_scalar_projection);
        if !projection_ready {
            self.disk = None;
        }
        let compact = allow_compact && projection_ready;
        let ranked = self.ranked(query, compact)?;
        let expand_groups = ranked.is_some();
        let fallback = match ranked.or(structured) {
            Some(plan) => plan,
            None => self.ids("records")?,
        };
        let mut plan = Candidates::empty();
        if explicit_time && !expand_groups && !fallback.complete {
            plan.extend(self.ids(HISTORY)?);
        }
        plan.extend(fallback);
        if let Some(legacy) = legacy {
            plan.extend(legacy);
        }
        plan.cap(limit);
        if !plan.complete && query.embedding.is_some() {
            // Reserve part of the same read budget for active conflicts whose
            // records may not carry compatible embeddings.
            plan.ids
                .truncate(limit.saturating_sub(SEMANTIC_GROUP_SLOTS.min(limit / 2)));
        }
        let mut records = self.records(plan.ids.clone())?;
        if expand_groups {
            let initial_count = plan.ids.len();
            self.expand_groups(&mut plan, &records)?;
            plan.cap(limit);
            records.extend(self.records(plan.ids.split_off(initial_count))?);
        }
        Ok((records, plan.complete))
    }

    fn shared_context_range(&mut self, query: &MemoryRecall) -> Result<Option<Candidates>> {
        if (query.category.is_none()
            && query.key.is_none()
            && query.subject.is_none()
            && query.properties.is_empty())
            || !self
                .coverage()?
                .is_some_and(|coverage| coverage.base_ready())
        {
            return Ok(None);
        }
        Ok(self.structured(query)?.filter(|range| range.complete))
    }

    fn resolve_context(
        &mut self,
        query: &MemoryRecall,
        allow_compact: bool,
        context: &ContextRecallPlan,
    ) -> Result<DiscoveredMemory> {
        use ContextCandidateSource::*;
        let sources = context.source_budgets(query);
        let mut by_key: BTreeMap<_, (VersionedDocument, u8)> = BTreeMap::new();
        let mut complete = true;
        let memory_sources = &sources[usize::from(context.graph.is_some())..];
        let mut shared = None;
        let mut shared_ms = 0.0;
        if context.adaptive && memory_sources.len() > 1 {
            let started = Instant::now();
            if let Some(mut range) = self.shared_context_range(query)? {
                shared = Some(range.ids.len());
                // Each source keeps its original cutoff and ranking signal.
                // Fetch their common ordered prefix once within this snapshot.
                let largest = memory_sources
                    .iter()
                    .map(|(_, budget)| *budget)
                    .max()
                    .unwrap_or(0);
                range.ids.truncate(largest);
                for (position, row) in self.records(range.ids)?.into_iter().enumerate() {
                    let modes = memory_sources
                        .iter()
                        .filter(|(_, quota)| position < *quota)
                        .fold(0, |bits, (source, _)| bits | source.bit());
                    by_key.insert(row.document.id.clone(), (row, modes));
                }
                shared_ms = millis(started);
            }
        }
        for (source, budget) in sources {
            let started = Instant::now();
            if source != Graph
                && let Some(cardinality) = shared
            {
                let discovered = cardinality <= budget;
                complete &= discovered;
                self.observe(|measure| {
                    measure.context_sources.push(ContextSourceDiagnostics {
                        source,
                        plan: "shared_structured_postings".into(),
                        candidate_budget: budget,
                        eligible_candidates: 0,
                        discovery_complete: discovered,
                        discovery_ms: std::mem::take(&mut shared_ms),
                    });
                });
                continue;
            }
            let mut input = query.clone();
            if source != Semantic {
                input.embedding = None;
            }
            if source != Lexical {
                input.text = None;
            }
            let (rows, discovered) = if source == Graph {
                let references = context.graph.as_deref().unwrap_or_default();
                self.observe(|measure| measure.plan = "identities");
                (
                    self.referenced_records(&references[..references.len().min(budget)])?,
                    references.len() <= budget,
                )
            } else {
                self.resolve(&input, allow_compact, budget)?
            };
            complete &= discovered;
            self.observe(|measure| {
                measure.context_sources.push(ContextSourceDiagnostics {
                    source,
                    plan: measure.plan.to_owned(),
                    candidate_budget: budget,
                    eligible_candidates: 0,
                    discovery_complete: discovered,
                    discovery_ms: millis(started),
                });
            });
            for row in rows {
                by_key
                    .entry(row.document.id.clone())
                    .and_modify(|(_, modes)| *modes |= source.bit())
                    .or_insert((row, source.bit()));
            }
        }
        let mut rows = Vec::with_capacity(by_key.len());
        let mut membership = BTreeMap::new();
        for (key, (row, modes)) in by_key {
            rows.push(row);
            membership.insert(key, modes);
        }
        Ok(DiscoveredMemory {
            rows,
            complete,
            membership,
        })
    }
}

type ExpiringRows = (Vec<(String, VersionedDocument)>, bool);

impl Store<'_, '_> {
    pub(super) async fn candidates(
        &self,
        query: &MemoryRecall,
        deadline: Instant,
        projection: Option<Arc<TrackedPermit<tokio::sync::OwnedSemaphorePermit>>>,
        diagnostic: Option<&mut MemoryDiscoveryDiagnostics>,
    ) -> Result<DiscoveredMemory> {
        let scope = self.tenant.scope.clone();
        let prefix = format!("{NAMESPACE}{}", self.owner);
        let collection = self.collection.to_owned();
        let query = query.clone();
        let context_plan = self.context_plan.clone();
        let (send, receive) = if diagnostic.is_some() {
            let (send, receive) = tokio::sync::oneshot::channel();
            (Some(send), Some(receive))
        } else {
            (None, None)
        };
        let access = (projection.is_some()
            && linear::full_source_access(self.tenant, self.authority))
        .then(|| linear::Query::new(self));
        let lease = self.tenant.lease().await?;
        // Long scans share the index-maintenance worker in multimodel builds.
        // SQLite-only builds already have a general reader pool. Keep the
        // dedicated foreground memory worker available in both configurations.
        let worker = if projection.is_some() {
            #[cfg(feature = "native-multimodel")]
            {
                &lease.index_reader
            }
            #[cfg(not(feature = "native-multimodel"))]
            {
                lease.reader()
            }
        } else {
            &lease.memory_reader
        };
        let allow_compact = projection.is_some() && allows_maintenance_scan(&query);
        let queued = send.as_ref().map(|_| Instant::now());
        let result = worker
            .call(move |reader| {
                let _projection = projection;
                let mut observation = queued.map(|queued| MemoryDiscoveryDiagnostics {
                    worker_queue_ms: millis(queued),
                    ..Default::default()
                });
                let snapshot = observation.as_ref().map(|_| Instant::now());
                let mut membership = BTreeMap::new();
                let result = reader.memory_snapshot(
                    &scope,
                    Box::new(|view| {
                        let discover = snapshot.map(|started| {
                            if let Some(report) = observation.as_mut() {
                                report.snapshot_open_ms = millis(started);
                            }
                            Instant::now()
                        });
                        let mut discovery = Discovery {
                            view,
                            prefix: &prefix,
                            collection: &collection,
                            deadline,
                            diagnostics: observation.as_mut(),
                            disk: access.as_ref(),
                        };
                        let result = if let Some(context) = &context_plan {
                            discovery.resolve_context(&query, allow_compact, context)
                        } else {
                            discovery
                                .resolve(&query, allow_compact, MAX_SCAN as usize)
                                .map(|(rows, complete)| DiscoveredMemory {
                                    rows,
                                    complete,
                                    membership: BTreeMap::new(),
                                })
                        };
                        if let (Some(report), Some(discover)) = (observation.as_mut(), discover) {
                            report.discovery_ms = millis(discover);
                            if let Ok(found) = &result {
                                report.hydrated_rows = found.rows.len();
                            }
                        }
                        result.map(|found| {
                            membership = found.membership;
                            (found.rows, found.complete)
                        })
                    }),
                );
                if let (Some(send), Some(report)) = (send, observation) {
                    let _ = send.send(report);
                }
                result.map(|(rows, complete)| DiscoveredMemory {
                    rows,
                    complete,
                    membership,
                })
            })
            .await;
        if let (Some(diagnostic), Some(receive)) = (diagnostic, receive)
            && let Ok(report) = receive.await
        {
            *diagnostic = report;
        }
        result
    }

    pub(super) async fn expiring_rows(
        &self,
        after: Option<&str>,
        limit: usize,
        now: i64,
    ) -> Result<ExpiringRows> {
        let indexed = after.is_none_or(|id| id.contains('/'))
            && self
                .coverage()
                .await?
                .is_some_and(|(_, state)| state.base_ready());
        if !indexed {
            let rows = self.page(after, limit as u32 + 1).await?;
            let complete = rows.len() <= limit;
            return Ok((
                rows.into_iter()
                    .take(limit)
                    .map(|row| (row.document.id.clone(), row))
                    .collect(),
                complete,
            ));
        }
        if let Some(after) = after {
            expiry_cursor(after)?;
        }
        let after = after.unwrap_or_default().to_owned();
        let scope = self.tenant.scope.clone();
        let expiry = self.namespace(EXPIRY);
        let records = self.namespace("records");
        self.tenant
            .lease()
            .await?
            .memory_reader
            .call(move |reader| {
                let mut due = Vec::new();
                for row in reader
                    .list(&scope, &expiry, &after, limit as u32 + 1)?
                    .take()
                {
                    let cursor = row.document.id;
                    let (order, expires) = expiry_cursor(&cursor)?;
                    if expires > now {
                        break;
                    }
                    if due.len() == limit {
                        return Ok((due, false));
                    }
                    if let Some(state) = reader.get(&scope, &records, order)?.take() {
                        due.push((cursor, state));
                    }
                }
                Ok((due, true))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn long_semantic_scan_excludes_fenced_voice_and_conversation() {
        let mut query = MemoryRecall {
            timeout_ms: 2000,
            embedding: Some(MemoryEmbedding {
                model: "test".into(),
                version: "1".into(),
                values: vec![1.0],
            }),
            ..MemoryRecall::default()
        };
        assert!(allows_disk_scan(&query));
        query.voice_fence = Some(SessionFence {
            session_id: "session".into(),
            generation: "generation".into(),
            turn_epoch: 1,
        });
        assert!(!allows_disk_scan(&query));
        query.voice_fence = None;
        query.conversation = Some(MemoryConversation {
            budget_bytes: 1024,
            query_embedding: None,
        });
        assert!(!allows_disk_scan(&query));
    }

    #[tokio::test]
    async fn backfill_resumes_after_reopen_and_indexes_an_old_scope() {
        let temp = tempfile::tempdir().unwrap();
        let options = Options::new(temp.path());
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("legacy-memory".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let store = Store::new(
            &tenant,
            "legacy",
            MemoryScope::Private,
            MemoryAuthority::default(),
        );
        // A Phase 12 collection has no coverage marker and no `indexed` state field.
        let row = |position: u32| {
            let (id, key, text) = if position == 66 {
                ("last", "marker", "needle report")
            } else {
                ("fixture", "filler", "irrelevant note")
            };
            store
                .insert(
                    "records",
                    format!("{position:032x}"),
                    json!({"version":1,"history":[],"current":{"record":{
                        "id":id,"version":1,"category":"notes","key":key,"text":text,
                        "classification":"explicit","polarity":"neutral","valid_from_ms":0,
                        "recorded_at_ms":1,"source":{"kind":"user","reference":"fixture"},
                        "source_verification":"supplied","revision_reason":"remembered"
                    },"embedding":null}}),
                )
                .unwrap()
        };
        for range in [1..=25, 26..=50, 51..=66] {
            store.commit(range.map(row).collect()).await.unwrap();
        }
        let query = || PersistentMemoryRequest::Recall {
            query: Box::new(MemoryRecall {
                category: Some("notes".into()),
                key: Some("marker".into()),
                timeout_ms: 1000,
                ..MemoryRecall::default()
            }),
        };
        let PersistentMemoryResult::Context { context } =
            store.run(query(), None, None).await.unwrap()
        else {
            panic!("expected context");
        };
        assert!(context.records.is_empty());
        assert!(!context.complete);
        let PersistentMemoryResult::Reindexed {
            next_after: Some(cursor),
            complete: false,
            ..
        } = store.reindex(None).await.unwrap()
        else {
            panic!("expected bounded reindex step");
        };
        let stale = format!("{:032x}", 66);
        assert!(matches!(
            store.reindex(Some(stale)).await,
            Err(Error::VersionConflict)
        ));
        db.close().await.unwrap();

        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let store = Store::new(
            &tenant,
            "legacy",
            MemoryScope::Private,
            MemoryAuthority::default(),
        );
        let mut after = Some(cursor);
        let mut complete = false;
        for _ in 0..70 {
            let PersistentMemoryResult::Reindexed {
                next_after,
                complete: done,
                ..
            } = store.reindex(after).await.unwrap()
            else {
                panic!("expected reindex result");
            };
            after = next_after;
            if done {
                complete = true;
                break;
            }
        }
        assert!(complete);
        assert!(after.is_none());
        let PersistentMemoryResult::Context { context } =
            store.run(query(), None, None).await.unwrap()
        else {
            panic!("expected context");
        };
        assert!(context.complete);
        assert_eq!(context.records.len(), 1);
        assert_eq!(context.records[0].record.id, "last");
        assert_eq!(context.records[0].record.version, 1);
        db.close().await.unwrap();
    }
}
