use super::journal::{Dirty, Stamp};
use super::*;
use crate::{
    graph_query::GraphControl,
    graph_store::{GraphSnapshot, ReadStore, View},
    native_adapter::models::{NODE, VECTOR},
    retrieval_text::{TextIndex, allocation},
    retrieval_vector::{HnswIndex, VectorHit},
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) trait CatalogRead: ReadStore {
    fn ids(&self, kind: &str, after: &str, limit: usize) -> Result<Vec<String>>;
}
type Catalogs = HashMap<(crate::storage::Scope, String), Arc<Mutex<Catalog>>>;
pub(crate) struct Registry {
    entries: Mutex<Catalogs>,
    root: PathBuf,
    pool: Arc<Semaphore>,
    disk_headroom: Option<Arc<crate::disk_headroom::Headroom>>,
    native: Option<Arc<relay_storage_native::MemoryBudget>>,
}
impl Registry {
    pub(crate) fn new(
        root: PathBuf,
        pool: Arc<Semaphore>,
        disk_headroom: Option<Arc<crate::disk_headroom::Headroom>>,
        native: Option<Arc<relay_storage_native::MemoryBudget>>,
    ) -> Self {
        Self {
            entries: Default::default(),
            root,
            pool,
            disk_headroom,
            native,
        }
    }
    pub(crate) fn clear_tenant(&self, tenant: &str) {
        self.entries
            .lock()
            .expect("retrieval registry mutex poisoned")
            .retain(|(scope, _), _| scope.tenant != tenant);
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<Charges> {
        let local = self
            .pool
            .clone()
            .try_acquire_many_owned(bytes.try_into().map_err(|_| Error::Overloaded)?)
            .map_err(|_| Error::Overloaded)?;
        let native = self
            .native
            .as_ref()
            .map(|b| b.reserve_class(relay_storage_native::MemoryClass::IndexWork, bytes))
            .transpose()
            .map_err(crate::native_adapter::map_native)?;
        Ok(Charges {
            _local: local,
            _native: native,
        })
    }
}
pub(crate) struct Charges {
    _local: OwnedSemaphorePermit,
    _native: Option<relay_storage_native::MemoryReservation>,
}
pub(super) struct Item {
    pub id: String,
    pub version: i64,
    pub created: Option<i64>,
    pub modified: Option<i64>,
    pub from: Option<i64>,
    pub until: Option<i64>,
    pub evidence: Option<String>,
    pub labels: Vec<String>,
    properties: Box<[(String, Value)]>,
    pub vector_id: Option<String>,
    pub vector_version: Option<i64>,
    pub slot: Option<u32>,
    fingerprint: [u8; 32],
    charge: usize,
}
impl Item {
    pub(super) fn property(&self, key: &str) -> Option<&Value> {
        self.properties
            .binary_search_by(|(name, _)| name.as_str().cmp(key))
            .ok()
            .map(|i| &self.properties[i].1)
    }
}
pub(super) struct Input {
    pub row: Item,
    pub vector: Option<Vec<f32>>,
    text: String,
    identifiers: Vec<String>,
}
pub(super) enum Vectors {
    Graph(HnswIndex),
    DeferredGraph { capacity: usize, bytes: usize },
    Scan(Vec<Vec<f32>>),
}
pub(super) struct Catalog {
    pub rows: BTreeMap<String, Item>,
    pub ids: Vec<String>,
    pub vectors: Vectors,
    pub text: TextIndex,
    pub stamp: Stamp,
    pub latest_start: i64,
    pub earliest_end: Option<i64>,
    valid: bool,
    metadata_bytes: usize,
    nonvector_budget: usize,
    _charges: Charges,
}
impl Catalog {
    fn new(stamp: &Stamp, registry: &Registry, cold: bool) -> Result<Self> {
        let spec = &stamp.definition;
        let cap = if cold {
            spec.max_records.min(128)
        } else {
            spec.max_records
                .saturating_add(spec.max_records.div_ceil(8).min(128))
                .min(1_000_000)
        };
        let graph_bytes = if cold {
            cap * (spec.dimensions * 4 + 64)
        } else {
            HnswIndex::estimated_bytes(spec.dimensions, spec.hnsw, cap)?
        };
        let defer_graph = !cold && matches!(spec.source, SearchSource::Documents);
        let available = if cold {
            spec.max_index_bytes.min(4 << 20)
        } else {
            spec.max_index_bytes
        };
        let vector_charge = if defer_graph { 0 } else { graph_bytes };
        let other = available
            .checked_sub(vector_charge + cap * 2 * size_of::<String>() + 1024)
            .ok_or(Error::Overloaded)?;
        let charges = registry.reserve(available)?;
        let vectors = if cold {
            Vectors::Scan(Vec::new())
        } else if defer_graph {
            Vectors::DeferredGraph {
                capacity: cap,
                bytes: graph_bytes,
            }
        } else {
            Vectors::Graph(HnswIndex::new(
                spec.dimensions,
                spec.metric,
                spec.hnsw,
                cap,
                graph_bytes,
            )?)
        };
        Ok(Self {
            rows: BTreeMap::new(),
            ids: Vec::new(),
            text: TextIndex::new(other),
            vectors,
            stamp: stamp.clone(),
            latest_start: i64::MIN,
            earliest_end: None,
            valid: true,
            metadata_bytes: 0,
            nonvector_budget: other,
            _charges: charges,
        })
    }
    pub(super) fn retained(&self) -> usize {
        self.metadata_bytes
            + self.text.memory_bytes()
            + match &self.vectors {
                Vectors::Graph(x) => x.retained_bytes(),
                Vectors::DeferredGraph { .. } => 0,
                Vectors::Scan(v) => v.iter().map(|r| r.capacity() * 4 + 24).sum(),
            }
    }
    fn state(&self, stamp: &Stamp) -> SearchState {
        SearchState {
            definition: stamp.definition.clone(),
            source_watermark: stamp.token(),
            indexed_watermark: self.valid.then(|| self.stamp.token()),
            ready: self.valid && self.stamp.epoch == stamp.epoch && self.stamp.head == stamp.head,
            records: self.rows.len(),
            vectors: match &self.vectors {
                Vectors::Graph(g) => g.len(),
                Vectors::DeferredGraph { .. } => 0,
                Vectors::Scan(v) => v.len(),
            },
            retained_bytes: self.retained(),
            persistent_bytes: None,
        }
    }
    fn remove(&mut self, id: &str) -> Result<()> {
        if let Some(old) = self.rows.remove(id) {
            if let Some(slot) = old.slot {
                if let Vectors::Graph(g) = &mut self.vectors {
                    g.delete(slot)?
                }
                self.ids[slot as usize] = String::new();
            }
            self.metadata_bytes -= old.charge;
            self.text.remove(id);
        }
        Ok(())
    }
    fn add(&mut self, mut input: Input, ctl: &GraphControl) -> Result<()> {
        let row = &mut input.row;
        let spec = &self.stamp.definition;
        let vector = input
            .vector
            .filter(|v| !(matches!(spec.metric, Distance::Cosine) && v.iter().all(|&n| n == 0.)));
        let deferred = match self.vectors {
            Vectors::DeferredGraph { capacity, bytes } if vector.is_some() => {
                Some((capacity, bytes))
            }
            _ => None,
        };
        let nonvector_budget = self
            .nonvector_budget
            .checked_sub(deferred.map_or(0, |(_, bytes)| bytes))
            .ok_or(Error::Overloaded)?;
        let metadata_bytes = self.metadata_bytes.saturating_add(row.charge);
        if self.rows.len() >= spec.max_records || metadata_bytes > nonvector_budget {
            return Err(Error::Overloaded);
        }
        // The catalog reservation covers metadata and lexical allocations together.
        // A fixed 50/50 split refused text-heavy collections with spare metadata budget.
        self.text.upsert_checked_in(
            &row.id,
            &input.text,
            &input.identifiers,
            nonvector_budget - metadata_bytes,
            || ctl.check(),
        )?;
        // Text admission above leaves enough of the fixed collection charge
        // for the full graph and its insertion scratch before it is allocated.
        if let Some((capacity, bytes)) = deferred {
            self.vectors = Vectors::Graph(HnswIndex::new(
                spec.dimensions,
                spec.metric,
                spec.hnsw,
                capacity,
                bytes,
            )?);
            self.nonvector_budget = nonvector_budget;
        }
        if let Some(v) = vector {
            let slot = match &mut self.vectors {
                Vectors::Graph(g) => g.insert(&v, &mut || ctl.check())?,
                Vectors::Scan(flat) => {
                    let i = flat.len() as u32;
                    flat.push(v);
                    i
                }
                Vectors::DeferredGraph { .. } => unreachable!("initialized before insertion"),
            };
            self.ids.push(row.id.clone());
            row.slot = Some(slot);
        }
        self.latest_start = self.latest_start.max(row.from.unwrap_or(i64::MIN));
        if let Some(until) = row.until {
            self.earliest_end = Some(self.earliest_end.map_or(until, |t| t.min(until)));
        }
        self.metadata_bytes += row.charge;
        self.rows.insert(row.id.clone(), input.row);
        Ok(())
    }
    fn load<S: CatalogRead>(
        &mut self,
        v: &View<'_, S>,
        ctl: &GraphControl,
        max_records: usize,
    ) -> Result<()> {
        let limit = self.stamp.definition.max_records.min(max_records);
        let mut after = String::new();
        let mut seen = 0;
        loop {
            ctl.check()?;
            let kind = match self.stamp.definition.source {
                SearchSource::Nodes => NODE,
                SearchSource::Vectors => VECTOR,
                SearchSource::Documents => "",
            };
            let page = v.store.ids(kind, &after, 8)?;
            if page.is_empty() {
                break;
            }
            after = page.last().unwrap().clone();
            for id in page {
                seen += 1;
                if seen > limit {
                    return Err(Error::Overloaded);
                }
                if let Some(input) = input(v, &self.stamp.definition, &id, ctl)? {
                    self.add(input, ctl)?;
                }
            }
        }
        Ok(())
    }
    // Failed or interrupted maintenance makes the entire mutable generation unavailable.
    fn refresh<S: CatalogRead>(
        &mut self,
        v: &View<'_, S>,
        stamp: &Stamp,
        ctl: &GraphControl,
    ) -> Result<()> {
        if self.stamp.epoch != stamp.epoch
            || !self.valid
            || self.stamp.head > stamp.head
            || stamp.head - self.stamp.head > journal::HISTORY
        {
            return Err(Error::ResyncRequired);
        }
        if self.stamp.head == stamp.head {
            return Ok(());
        }
        let mut ids = BTreeSet::new();
        let mut vectors = BTreeSet::new();
        for n in self.stamp.head + 1..=stamp.head {
            ctl.check()?;
            v.read_allowance(SCRATCH);
            let raw = v
                .store
                .key(
                    &v.space
                        .key(journal::JOURNAL, &[&(n % journal::HISTORY).to_string()]),
                )?
                .ok_or(Error::ResyncRequired)?;
            let dirty: Dirty = serde_json::from_slice(&raw)?;
            if dirty.vector {
                vectors.insert(dirty.id.clone());
            }
            if dirty.row {
                ids.insert(dirty.id);
            }
        }
        if !vectors.is_empty() && !matches!(stamp.definition.source, SearchSource::Vectors) {
            for (i, row) in self.rows.values().enumerate() {
                if i % 32 == 0 {
                    ctl.check()?;
                }
                if row
                    .vector_id
                    .as_ref()
                    .is_some_and(|id| vectors.contains(id))
                {
                    ids.insert(row.id.clone());
                }
                if ids.len() > 256 {
                    return Err(Error::ResyncRequired);
                }
            }
        }
        self.valid = false;
        let mut rebuild_time_bounds = false;
        for id in ids {
            let next = input(v, &stamp.definition, &id, ctl)?;
            if let Some(old) = self.rows.get(&id) {
                let new_bounds = next.as_ref().map(|row| (row.row.from, row.row.until));
                rebuild_time_bounds |= new_bounds != Some((old.from, old.until))
                    && (old.from.is_some_and(|from| from == self.latest_start)
                        || old.until.is_some() && old.until == self.earliest_end);
            }
            let Some(mut next) = next else {
                self.remove(&id)?;
                continue;
            };
            if let Some(old) = self.rows.get_mut(&id) {
                if old.fingerprint == next.row.fingerprint {
                    continue;
                }
                // Updating only searchable text or metadata preserves the graph slot.
                if old.vector_id == next.row.vector_id
                    && old.vector_version == next.row.vector_version
                    && !old
                        .vector_id
                        .as_ref()
                        .is_some_and(|id| vectors.contains(id))
                {
                    next.row.slot = old.slot.take();
                    next.vector = None;
                }
            }
            self.remove(&id)?;
            self.add(next, ctl)?;
        }
        if rebuild_time_bounds {
            self.latest_start = i64::MIN;
            self.earliest_end = None;
            for (i, row) in self.rows.values().enumerate() {
                if i % 32 == 0 {
                    ctl.check()?;
                }
                self.latest_start = self.latest_start.max(row.from.unwrap_or(i64::MIN));
                if let Some(until) = row.until {
                    self.earliest_end =
                        Some(self.earliest_end.map_or(until, |prior| prior.min(until)));
                }
            }
        }
        self.stamp = stamp.clone();
        self.valid = true;
        Ok(())
    }
    pub(super) fn search_broad(
        &self,
        vec: &GraphVectorQuery,
        q: &SearchQuery,
        mode: SearchMode,
        allowed: impl Fn(u32) -> bool,
        ctl: &GraphControl,
    ) -> Result<(Vec<VectorHit>, bool)> {
        check_space(&self.stamp.definition, vec)?;
        match &self.vectors {
            Vectors::Graph(g) if matches!(mode, SearchMode::Hnsw) => Ok((
                g.search(&vec.embedding, q.rank_window, q.ef, allowed, &mut || {
                    ctl.check()
                })?,
                true,
            )),
            Vectors::Graph(g) if g.slots() <= q.max_scan => Ok((
                self.exact(
                    vec,
                    q.rank_window,
                    (0..g.slots() as u32).filter(|s| allowed(*s)),
                    ctl,
                )?,
                false,
            )),
            Vectors::Graph(_) => Err(Error::Overloaded),
            Vectors::DeferredGraph { .. } => Ok((Vec::new(), false)),
            Vectors::Scan(flat) => self.search_vector(
                vec,
                SearchMode::Exact,
                &(0..flat.len() as u32)
                    .filter(|i| allowed(*i))
                    .collect::<Vec<_>>(),
                q.rank_window,
                q.ef,
                ctl,
            ),
        }
    }
    fn exact(
        &self,
        q: &GraphVectorQuery,
        k: usize,
        slots: impl Iterator<Item = u32>,
        ctl: &GraphControl,
    ) -> Result<Vec<VectorHit>> {
        let scorer = match &self.vectors {
            Vectors::Graph(g) => Some(g.exact_scorer(&q.embedding)?),
            _ => None,
        };
        let mut best = Vec::<VectorHit>::with_capacity(k + 1);
        for (i, slot) in slots.enumerate() {
            if i % 32 == 0 {
                ctl.check()?
            }
            let score = match (&self.vectors, &scorer) {
                (_, Some(s)) => s.score(slot)?,
                (Vectors::Scan(v), _) => {
                    crate::memory::score(&q.embedding, &v[slot as usize], q.distance)
                }
                _ => unreachable!(),
            };
            let pos = best.partition_point(|h| {
                h.score > score
                    || h.score == score && self.ids[h.slot as usize] < self.ids[slot as usize]
            });
            if pos < k {
                best.insert(pos, VectorHit { slot, score });
                best.truncate(k);
            }
        }
        Ok(best)
    }
    pub(super) fn search_vector(
        &self,
        query: &GraphVectorQuery,
        mode: SearchMode,
        slots: &[u32],
        k: usize,
        ef: usize,
        ctl: &GraphControl,
    ) -> Result<(Vec<VectorHit>, bool)> {
        check_space(&self.stamp.definition, query)?;
        match &self.vectors {
            Vectors::Graph(g) if matches!(mode, SearchMode::Hnsw) => Ok((
                g.search(
                    &query.embedding,
                    k,
                    ef,
                    |i| slots.binary_search(&i).is_ok(),
                    &mut || ctl.check(),
                )?,
                true,
            )),
            _ => Ok((self.exact(query, k, slots.iter().copied(), ctl)?, false)),
        }
    }
}

impl Stamp {
    pub(super) fn token(&self) -> String {
        format!("{}-{}", self.epoch, self.head)
    }
}

fn validate_stored_space(embedding: &crate::Embedding, spec: &SearchDefinition) -> Result<()> {
    if embedding.metadata.get("model") != Some(&spec.model)
        || embedding.metadata.get("model_version") != Some(&spec.model_version)
        || embedding.values.len() != spec.dimensions
    {
        return Err(Error::Invalid(
            "stored vector differs from index embedding space",
        ));
    }
    if let Some(evidence) = embedding.metadata.get("evidence") {
        crate::graph_store::evidence(evidence)?;
    }
    crate::native_adapter::models::vector_valid(&embedding.values)
}

pub(super) fn vector_record<S: CatalogRead>(
    v: &View<'_, S>,
    spec: &SearchDefinition,
    id: &str,
) -> Result<Option<VectorRecord>> {
    v.read_allowance(SCRATCH);
    let Some((version, mut body)) = v.store.primary(VECTOR, id)? else {
        return Ok(None);
    };
    let embedding = crate::graph_store::decode_embedding(id, &body)?;
    validate_stored_space(&embedding, spec)?;
    let properties = match body.as_object_mut().and_then(|m| m.remove("properties")) {
        Some(props) => {
            crate::native_adapter::models::validate_vector_properties(&embedding.metadata, &props)?;
            props
        }
        None => Value::Object(Default::default()),
    };
    let time: Option<(Option<i64>, i64)> = v
        .store
        .key(&v.space.key(journal::TIMES, &[id]))?
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()?;
    Ok(Some(VectorRecord {
        embedding,
        properties,
        version,
        created_at_ms: time.and_then(|t| t.0),
        modified_at_ms: time.map(|t| t.1),
    }))
}

pub(super) fn input<S: CatalogRead>(
    v: &View<'_, S>,
    spec: &SearchDefinition,
    id: &str,
    ctl: &GraphControl,
) -> Result<Option<Input>> {
    ctl.check()?;
    v.read_allowance(SCRATCH);
    let (
        version,
        created,
        modified,
        from,
        until,
        evidence,
        labels,
        mut properties,
        vector_id,
        mut vector,
    ) = match spec.source {
        SearchSource::Nodes => {
            let Some(node) = v.node(id, None)? else {
                return Ok(None);
            };
            let vid = node.node.properties["embedding_id"]
                .as_str()
                .map(str::to_owned);
            (
                node.version,
                node.created_at_ms,
                node.modified_at_ms,
                Some(node.node.fact.valid_from),
                node.node.fact.valid_until,
                Some(node.node.fact.evidence),
                node.labels,
                node.node.properties,
                vid,
                None,
            )
        }
        SearchSource::Documents => {
            let Some((ver, body)) = v.store.primary("", id)? else {
                return Ok(None);
            };
            let (from, until) = journal::document_fields(&body)?;
            let vid = body["embedding_id"].as_str().map(str::to_owned);
            (
                ver,
                None,
                None,
                from,
                until,
                body["evidence"].as_str().map(str::to_owned),
                vec![],
                body,
                vid,
                None,
            )
        }
        SearchSource::Vectors => {
            let Some(record) = vector_record(v, spec, id)? else {
                return Ok(None);
            };
            let emb = record.embedding;
            let mut properties = record.properties;
            let (from, until) = validity(&properties)?;
            properties
                .as_object_mut()
                .expect("validated properties")
                .extend(
                    emb.metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), Value::String(v.clone()))),
                );
            (
                record.version,
                record.created_at_ms,
                record.modified_at_ms,
                from,
                until,
                emb.metadata.get("evidence").cloned(),
                vec![],
                properties,
                Some(id.to_owned()),
                Some(emb),
            )
        }
    };
    // Retain a document's dependency even while its embedding is absent. A later
    // insertion must invalidate this row without rewriting the document.
    if let Some(id) = &vector_id {
        crate::native_adapter::models::name(id)?;
    }
    let mut vector_version = vector.is_some().then_some(version);
    if vector.is_none()
        && let Some(vid) = &vector_id
    {
        v.read_allowance(SCRATCH);
        if let Some((revision, body)) = v.store.primary(VECTOR, vid)? {
            let embedding = crate::graph_store::decode_embedding(vid, &body)?;
            validate_stored_space(&embedding, spec)?;
            vector = Some(embedding);
            vector_version = Some(revision);
        }
    }
    let extract = |v: &Value| {
        v.as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let text = properties["text"].as_str().unwrap_or_default().to_owned();
    let identifiers = extract(&properties["identifiers"]);
    if let Some(fields) = properties.as_object_mut() {
        // Keep every value a hard filter can compare, including short searchable text.
        fields.retain(|_, v| {
            !v.is_array() && !v.is_object() && v.as_str().is_none_or(|s| s.len() <= 256)
        });
    }
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(&(
        id,
        version,
        created,
        modified,
        from,
        until,
        &evidence,
        &labels,
        &properties,
        &vector_id,
        vector_version,
        &text,
        &identifiers,
    ))?);
    if let Some(v) = &vector {
        for value in &v.values {
            hash.update(value.to_le_bytes());
        }
    }
    // Retain the exact scalar values used by hard filters. Per-document JSON
    // maps otherwise reserve a tree node even for an empty or tiny projection.
    let mut fields: Vec<_> = match properties {
        Value::Object(fields) => fields.into_iter().collect(),
        _ => Vec::new(),
    };
    fields.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    let properties = fields.into_boxed_slice();
    let charge = 1024
        + id.len() * 4
        + allocation(size_of_val(properties.as_ref()))
        + properties
            .iter()
            .map(|(key, value)| {
                allocation(key.capacity())
                    + match value {
                        Value::String(value) => allocation(value.capacity()),
                        _ => 0,
                    }
            })
            .sum::<usize>()
        + vector_id.as_ref().map_or(0, String::capacity)
        + evidence.as_ref().map_or(0, String::capacity)
        + labels.iter().map(|v| 64 + v.capacity()).sum::<usize>();
    Ok(Some(Input {
        row: Item {
            fingerprint: hash.finalize().into(),
            id: id.to_owned(),
            version,
            created,
            modified,
            from,
            until,
            evidence,
            labels,
            properties,
            vector_id,
            vector_version,
            slot: None,
            charge,
        },
        text,
        identifiers,
        vector: vector.map(|e| e.values),
    }))
}

pub(crate) fn handle<S: CatalogRead>(
    v: &View<'_, S>,
    reg: &Registry,
    request: &SearchRequest,
    ctl: &GraphControl,
) -> Result<SearchResult> {
    ctl.check()?;
    v.read_allowance(SCRATCH);
    let raw = v
        .store
        .key(&v.space.key(journal::STATE, &[]))?
        .ok_or(Error::NotFound)?;
    let stamp: Stamp = serde_json::from_slice(&raw)?;
    stamp.definition.validate()?;
    let key = (v.space.scope.clone(), v.space.collection.to_owned());
    let current = reg
        .entries
        .lock()
        .map_err(|_| Error::WorkerStopped)?
        .get(&key)
        .cloned();
    let empty = || SearchState {
        definition: stamp.definition.clone(),
        source_watermark: stamp.token(),
        indexed_watermark: None,
        ready: false,
        records: 0,
        vectors: 0,
        retained_bytes: 0,
        persistent_bytes: None,
    };
    match request {
        SearchRequest::GetVector { id } => {
            let spec = &stamp.definition;
            let record = vector_record(v, spec, id)?.ok_or(Error::NotFound)?;
            ctl.check()?;
            Ok(SearchResult::Vector {
                tenant_id: v.space.scope.tenant.clone(),
                partition_id: v.space.scope.partition.clone(),
                collection: v.space.collection.to_owned(),
                model: spec.model.clone(),
                model_version: spec.model_version.clone(),
                dimensions: spec.dimensions,
                metric: spec.metric,
                watermark: stamp.token(),
                record: Box::new(record),
            })
        }
        SearchRequest::IndexTurn { .. } => Err(Error::Invalid(
            "finalized turn indexing requires authenticated writer",
        )),
        SearchRequest::Status => Ok(SearchResult::Index {
            state: if stamp.definition.vector_storage.is_resident() {
                match current {
                    Some(c) => c.try_lock().map_err(|_| Error::Overloaded)?.state(&stamp),
                    None => empty(),
                }
            } else {
                let disk_state = || {
                    let _charge = disk_charge(reg, &stamp, false)?;
                    let mut snapshot = disk::Snapshot::open(&reg.root, v, &stamp, None, || {
                        delta_charge(reg, &stamp)
                    })?
                    .ok_or(Error::ResyncRequired)?;
                    snapshot.check_directory(ctl)?;
                    Ok::<_, Error>(snapshot.state(&stamp))
                };
                disk_state().unwrap_or_else(|_| empty())
            },
        }),
        SearchRequest::Release => {
            disk::release(&reg.root, v)?;
            reg.entries
                .lock()
                .map_err(|_| Error::WorkerStopped)?
                .remove(&key);
            Ok(SearchResult::Index { state: empty() })
        }
        SearchRequest::Rebuild { .. } => {
            if !stamp.definition.vector_storage.is_resident() {
                let snapshot = rebuild_disk(reg, v, &stamp, ctl)?;
                reg.entries
                    .lock()
                    .map_err(|_| Error::WorkerStopped)?
                    .remove(&key);
                return Ok(SearchResult::Index {
                    state: snapshot.state(&stamp),
                });
            }
            let mut index = Catalog::new(&stamp, reg, false)?;
            index.load(v, ctl, stamp.definition.max_records)?;
            ctl.check()?;
            let state = index.state(&stamp);
            reg.entries
                .lock()
                .map_err(|_| Error::WorkerStopped)?
                .insert(key, Arc::new(Mutex::new(index)));
            Ok(SearchResult::Index { state })
        }
        SearchRequest::Verify => {
            if !stamp.definition.vector_storage.is_resident() {
                let _charge = disk_charge(reg, &stamp, false)?;
                let mut snapshot =
                    disk::Snapshot::open(&reg.root, v, &stamp, None, || delta_charge(reg, &stamp))?
                        .ok_or(Error::ResyncRequired)?;
                snapshot.verify(ctl)?;
                return Ok(SearchResult::Index {
                    state: snapshot.state(&stamp),
                });
            }
            let c = current.ok_or(Error::ResyncRequired)?;
            let index = c.try_lock().map_err(|_| Error::Overloaded)?;
            if !index.state(&stamp).ready {
                return Err(Error::ResyncRequired);
            }
            index.text.verify_checked(|| ctl.check())?;
            if let Vectors::Graph(graph) = &index.vectors {
                graph.verify(&mut || ctl.check())?;
            }
            verify_contents(v, &index, ctl)?;
            Ok(SearchResult::Index {
                state: index.state(&stamp),
            })
        }
        SearchRequest::Query { query } => {
            if query
                .expected_watermark
                .as_ref()
                .is_some_and(|x| x != &stamp.token())
            {
                return Err(Error::ResyncRequired);
            }
            let mut fallback = SearchFallback::IndexUnavailable;
            if !stamp.definition.vector_storage.is_resident() && disk::allows(query) {
                fallback = match disk::Snapshot::open(&reg.root, v, &stamp, Some(ctl), || {
                    delta_charge(reg, &stamp)
                }) {
                    Ok(Some(mut snapshot)) => {
                        if let Ok(_charge) = disk_charge(reg, &stamp, false) {
                            match snapshot.query(v, &stamp, query, ctl) {
                                Ok(hits) => return disk::response(hits, &stamp, query, ctl),
                                Err(e @ Error::Invalid(_)) => return Err(e),
                                Err(Error::Overloaded) => {
                                    ctl.check()?;
                                    SearchFallback::DiskScanBudget
                                }
                                Err(_) => {
                                    ctl.check()?;
                                    SearchFallback::DiskUnavailable
                                }
                            }
                        } else {
                            SearchFallback::DiskScanBudget
                        }
                    }
                    Err(Error::ResyncRequired) => SearchFallback::IndexRefreshRequired,
                    Err(Error::Overloaded) => SearchFallback::DiskScanBudget,
                    _ => SearchFallback::DiskUnavailable,
                };
            }
            if stamp.definition.vector_storage.is_resident()
                && let Some(c) = current
            {
                let mut index = c.try_lock().map_err(|_| Error::Overloaded)?;
                match index.refresh(v, &stamp, ctl) {
                    Ok(()) => return super::query::rank(v, &index, query, ctl, None),
                    Err(Error::ResyncRequired | Error::Overloaded) => {
                        fallback = SearchFallback::IndexRefreshRequired;
                    }
                    Err(e) => return Err(e),
                }
            }
            if query.text.is_none() {
                return super::query::stream_exact(v, &stamp, query, ctl, fallback);
            }
            let mut index = Catalog::new(&stamp, reg, true)?;
            index.load(v, ctl, query.max_scan.min(128))?;
            super::query::rank(v, &index, query, ctl, Some(fallback))
        }
    }
}

fn rebuild_disk<S: CatalogRead>(
    registry: &Registry,
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
) -> Result<disk::Snapshot> {
    if let Ok(_charge) = disk_charge(registry, stamp, false) {
        if let Ok(Some(mut snapshot)) =
            disk::Snapshot::open(&registry.root, view, stamp, None, || {
                delta_charge(registry, stamp)
            })
            && snapshot.verify(ctl).is_ok()
        {
            disk::clean_staging(&registry.root, view)?;
            ctl.check()?;
            return Ok(snapshot);
        }
        if stamp.definition.vector_storage.is_ivf()
            && let Ok(charge) = delta_charge(registry, stamp)
        {
            let _space = registry
                .disk_headroom
                .as_ref()
                .map(|space| space.derived(128 << 10))
                .transpose()?;
            match disk::extend_ivf(&registry.root, view, stamp, ctl, charge)
                .map_err(crate::disk_headroom::storage_full)
            {
                Ok(Some(snapshot)) => return Ok(snapshot),
                Err(Error::StorageFull) => return Err(Error::StorageFull),
                _ => {}
            }
        }
    }
    ctl.check()?;
    let _charge = disk_charge(registry, stamp, true)?;
    let estimated = disk::growth_estimate(&stamp.definition);
    let _space = registry
        .disk_headroom
        .as_ref()
        .map(|space| space.derived(estimated))
        .transpose()?;
    disk::build(&registry.root, view, stamp, ctl).map_err(crate::disk_headroom::storage_full)
}

fn delta_charge(registry: &Registry, stamp: &Stamp) -> Result<Charges> {
    let total = disk::work_bytes(&stamp.definition, false) + disk::DELTA_WORK_BYTES;
    if stamp.definition.max_index_bytes < total {
        return Err(Error::Overloaded);
    }
    registry.reserve(disk::DELTA_WORK_BYTES)
}

fn disk_charge(registry: &Registry, stamp: &Stamp, building: bool) -> Result<Charges> {
    let bytes = disk::work_bytes(&stamp.definition, building);
    if stamp.definition.max_index_bytes < bytes {
        return Err(Error::Overloaded);
    }
    registry.reserve(bytes)
}

pub(super) fn check_space(spec: &SearchDefinition, q: &GraphVectorQuery) -> Result<()> {
    if q.model != spec.model
        || q.model_version != spec.model_version
        || std::mem::discriminant(&q.distance) != std::mem::discriminant(&spec.metric)
    {
        return Err(Error::Invalid("incompatible query embedding space"));
    }
    crate::retrieval_vector::validate_values(&q.embedding, spec.dimensions, spec.metric)
}

fn verify_contents<S: CatalogRead>(
    v: &View<'_, S>,
    index: &Catalog,
    ctl: &GraphControl,
) -> Result<()> {
    let spec = &index.stamp.definition;
    let kind = match spec.source {
        SearchSource::Nodes => NODE,
        SearchSource::Documents => "",
        SearchSource::Vectors => VECTOR,
    };
    let mut after = String::new();
    let mut count = 0;
    loop {
        ctl.check()?;
        let ids = v.store.ids(kind, &after, 8)?;
        if ids.is_empty() {
            break;
        }
        after = ids.last().unwrap().clone();
        for id in ids {
            count += 1;
            if count > spec.max_records {
                return Err(Error::Overloaded);
            }
            let restored = input(v, spec, &id, ctl)?.ok_or(Error::ResyncRequired)?;
            if index
                .rows
                .get(&id)
                .is_none_or(|r| r.fingerprint != restored.row.fingerprint)
            {
                return Err(Error::ResyncRequired);
            }
        }
    }
    if count != index.rows.len() {
        return Err(Error::ResyncRequired);
    }
    Ok(())
}

#[cfg(test)]
mod lexical_capacity_tests;
