//! Transactional graph indexes over the shard document store. The two adapters
//! share native key encodings and the same write planner.
use crate::{
    Direction, Edge, Embedding, Error, Node, Result,
    native_adapter::{
        models::{self, EDGE, NODE, VECTOR},
        prefix_end, push_text, scoped,
    },
    storage::Scope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

mod audit;
mod current;
mod write;
pub(crate) use audit::AuditIndex;
pub use audit::{IdentityAuditAction, IdentityAuditEntry};
pub(crate) use write::{Change, backfill, preparation_bytes, stage};

pub(crate) const ALIAS: &str = "\0alias/";
pub(crate) const MERGE: &str = "\0merge/";
// 0x41/42 are the Phase 8.3 adjacency keys.
const META: u8 = 0x43;
const HISTORY: u8 = 0x44;
const HIST_OUT: u8 = 0x45;
const HIST_IN: u8 = 0x46;
const LABEL: u8 = 0x47;
const PROPERTY: u8 = 0x48;
const DEPENDENTS: u8 = 0x49;
const REDIRECTS_IN: u8 = 0x4a;
const CLOCK: u8 = 0x4b;
const ADJACENCY_FRONTIER: u8 = 0x4c;
const MAX_HISTORY: usize = 16;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GraphNodeRecord {
    pub tenant_id: String,
    pub partition_id: String,
    pub node: Node,
    pub labels: Vec<String>,
    pub version: i64,
    pub created_at_ms: Option<i64>,
    pub modified_at_ms: Option<i64>,
    pub superseded_at_ms: Option<i64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GraphEdgeRecord {
    pub tenant_id: String,
    pub partition_id: String,
    pub edge: Edge,
    pub properties: Value,
    pub confidence: Option<f64>,
    pub version: i64,
    pub created_at_ms: Option<i64>,
    pub modified_at_ms: Option<i64>,
    pub superseded_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphResolution {
    pub canonical_id: String,
    pub source_id: String,
    pub alias_evidence: Option<String>,
    pub merge_evidence: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) enum HistoryKind {
    Node,
    Edge,
}

pub(crate) struct RecordingInterval {
    pub from: Option<i64>,
    pub until: Option<i64>,
}
#[derive(Default)]
pub(crate) struct HistoryPage {
    pub intervals: Vec<RecordingInterval>,
    pub next_before: Option<i64>,
    pub truncated: bool,
    pub creation_unknown: bool,
}

pub(crate) trait GraphSnapshot {
    fn read_allowance(&self, bytes: usize);
    fn node(&self, id: &str, recorded_at: Option<i64>) -> Result<Option<GraphNodeRecord>>;
    fn edge(&self, id: &str, recorded_at: Option<i64>) -> Result<Option<GraphEdgeRecord>>;
    fn audit_index(&self, id: &str, cutoff: Option<i64>) -> Result<AuditIndex>;
    fn audit_entry(&self, id: &str) -> Result<IdentityAuditEntry>;
    fn history(
        &self,
        kind: HistoryKind,
        id: &str,
        cutoff: Option<i64>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<HistoryPage>;
    fn adjacent(
        &self,
        vertex: &str,
        direction: Direction,
        relationship: Option<&str>,
        recorded_at: Option<i64>,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, String)>>;
    fn nodes_by_label(&self, label: &str, after: Option<&str>, limit: usize)
    -> Result<Vec<String>>;
    fn nodes_by_property(
        &self,
        name: &str,
        value: &Value,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>>;
    fn merged_sources(&self, target: &str, limit: usize) -> Result<Vec<String>>;
    fn merge_binding(&self, id: &str) -> Result<Option<GraphResolution>>;
    fn resolve_details(&self, namespace: &str, identifier: &str)
    -> Result<Option<GraphResolution>>;
    fn embedding(&self, id: &str) -> Result<Option<Embedding>>;
}

pub(crate) fn alias_id(namespace: &str, identifier: &str) -> Result<String> {
    models::name(namespace)?;
    models::name(identifier)?;
    if namespace == "id" {
        return Err(Error::Invalid("id is the canonical identifier namespace"));
    }
    let normalized = if namespace == "alias" {
        identifier
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase()
    } else {
        identifier.to_owned()
    };
    models::name(&normalized)?;
    let mut digest = Sha256::new();
    digest.update(namespace.as_bytes());
    digest.update([0]);
    digest.update(normalized.as_bytes());
    Ok(hex::encode(digest.finalize()))
}
pub(crate) fn evidence(source: &str) -> Result<()> {
    if source.starts_with("relaydb:voice-turn:") {
        return Err(Error::Invalid(
            "verified turn evidence requires voice ingestion",
        ));
    }
    if source.trim().is_empty() || source.len() > 1024 {
        return Err(Error::Invalid("expected 1 to 1024 bytes of evidence"));
    }
    Ok(())
}
pub(crate) fn validate_properties(properties: &Value) -> Result<()> {
    let object = properties
        .as_object()
        .ok_or(Error::Invalid("expected graph property object"))?;
    if object.len() > 32 {
        return Err(Error::Invalid("at most 32 graph properties"));
    }
    for field in object.keys() {
        models::name(field)?;
    }
    if let Some(id) = object.get("embedding_id") {
        models::name(
            id.as_str()
                .ok_or(Error::Invalid("embedding_id must name a stored vector"))?,
        )?;
    }
    Ok(())
}

type Keys = BTreeSet<Vec<u8>>;
#[derive(Default)]
pub(crate) struct Changes {
    keys: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    // Per-transaction negative lookups prevent one index-definition read per mutation.
    pub(crate) unindexed: BTreeSet<String>,
}
impl Changes {
    pub(crate) fn new() -> Self {
        Self::default()
    }
    pub(crate) fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.keys.get(key)
    }
    pub(crate) fn insert(
        &mut self,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Option<Option<Vec<u8>>> {
        self.keys.insert(key, value)
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}
impl IntoIterator for Changes {
    type Item = (Vec<u8>, Option<Vec<u8>>);
    type IntoIter = std::collections::btree_map::IntoIter<Vec<u8>, Option<Vec<u8>>>;
    fn into_iter(self) -> Self::IntoIter {
        self.keys.into_iter()
    }
}
pub(crate) type GraphRows = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone, Copy)]
pub(crate) struct Space<'a> {
    pub scope: &'a Scope,
    pub collection: &'a str,
}
impl Space<'_> {
    pub(crate) fn key(&self, tag: u8, parts: &[&str]) -> Vec<u8> {
        let mut key = scoped(tag, self.scope);
        push_text(&mut key, self.collection);
        for part in parts {
            push_text(&mut key, part);
        }
        key
    }
    fn adjacency(&self, tag: u8, vertex: &str, kind: Option<&str>) -> Vec<u8> {
        let mut prefix = self.key(tag, &[vertex]);
        if let Some(kind) = kind {
            push_text(&mut prefix, kind);
        }
        prefix
    }
    fn edge_keys(&self, id: &str, edge: &Endpoints, historical: bool) -> Keys {
        [
            (if historical { HIST_OUT } else { models::OUT }, &edge.from),
            (if historical { HIST_IN } else { models::IN }, &edge.to),
        ]
        .into_iter()
        .map(|(tag, node)| {
            let mut key = self.adjacency(tag, node, Some(&edge.relationship));
            key.extend_from_slice(id.as_bytes());
            key
        })
        .collect()
    }
    fn indexed_nodes(&self, id: &str, body: &Value) -> Result<Keys> {
        let mut keys = Keys::new();
        for label in labels(body)? {
            let mut key = self.key(LABEL, &[&label]);
            key.extend_from_slice(id.as_bytes());
            keys.insert(key);
        }
        if let Some(props) = body["properties"].as_object() {
            for (field, value) in props {
                if models::name(field).is_err() {
                    continue;
                }
                if let Some(value) = index_value(value)? {
                    let mut key = self.key(PROPERTY, &[field, &value]);
                    key.extend_from_slice(id.as_bytes());
                    keys.insert(key);
                }
            }
        }
        Ok(keys)
    }
    fn revision_key(&self, kind: &str, id: &str, version: i64) -> Vec<u8> {
        let mut k = self.key(HISTORY, &[kind, id]);
        k.extend_from_slice(&version.to_be_bytes());
        k
    }
}

fn is_indexable_property(value: &Value) -> bool {
    !value.is_object() && !value.is_array() && value.as_str().is_none_or(|s| s.len() <= 256)
}

pub(crate) fn can_probe_property_equality(value: &Value) -> bool {
    // Serialized keys distinguish the two floating zeros even though typed equality accepts both.
    is_indexable_property(value) && !(value.is_f64() && value.as_f64() == Some(0.0))
}

fn index_value(v: &Value) -> Result<Option<String>> {
    if !is_indexable_property(v) {
        return Ok(None);
    }
    Ok(Some(serde_json::to_string(v)?))
}
fn labels(body: &Value) -> Result<Vec<String>> {
    // The pre-Phase-9 shape carries no explicit labels.
    body.get("labels")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map(|v| v.unwrap_or_else(|| vec!["Node".to_owned()]))
        .map_err(Into::into)
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Endpoints {
    from: String,
    to: String,
    relationship: String,
}
fn endpoints(body: &Value) -> Result<Endpoints> {
    Ok(serde_json::from_value(body.clone())?)
}

#[derive(Serialize, Deserialize)]
struct HistoricalVersion {
    version: i64,
    from: i64,
    until: i64,
    endpoints: Option<Endpoints>,
    #[serde(default)]
    vector: Option<String>,
}
#[derive(Default, Serialize, Deserialize)]
struct RecordMetadata<H> {
    #[serde(default)]
    current_vector: Option<String>,
    created: Option<i64>,
    modified: Option<i64>,
    history: H,
    discarded_through: Option<i64>,
}
type Metadata = RecordMetadata<Vec<HistoricalVersion>>;

fn decode_counter(v: Option<Vec<u8>>) -> Result<Option<u64>> {
    v.map(|v| {
        v.try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| Error::Layout("invalid graph counter".into()))
    })
    .transpose()
}
pub(crate) trait ReadStore {
    fn scratch(&self) -> Option<&crate::graph_query::ReadScratch<'_>> {
        None
    }
    fn primary(&self, kind: &str, id: &str) -> Result<Option<(i64, Value)>>;
    fn key(&self, k: &[u8]) -> Result<Option<Vec<u8>>>;
    fn range(&self, from: &[u8], until: &[u8], limit: usize) -> Result<GraphRows>;
}
pub(crate) struct View<'a, S> {
    pub space: Space<'a>,
    pub store: S,
}
struct AtVersion {
    body: Value,
    version: i64,
    created: Option<i64>,
    modified: Option<i64>,
}

impl<S: ReadStore> View<'_, S> {
    fn metadata(&self, kind: &str, id: &str) -> Result<Option<Metadata>> {
        self.store
            .key(&self.space.key(META, &[kind, id]))?
            .map(|raw| {
                if let Some(s) = self.store.scratch() {
                    s.json(&raw)?;
                }
                Ok(serde_json::from_slice(&raw)?)
            })
            .transpose()
    }
    fn at(&self, kind: &str, id: &str, t: Option<i64>) -> Result<Option<AtVersion>> {
        let Some((version, current)) = self.store.primary(kind, id)? else {
            return Ok(None);
        };
        let Some(t) = t else {
            let (created, modified) = self.current_times(kind, id)?;
            return Ok(Some(AtVersion {
                body: current,
                version,
                created,
                modified,
            }));
        };
        let meta = self.metadata(kind, id)?.unwrap_or_default();
        if meta.created.is_some_and(|c| t < c) {
            return Ok(None);
        }
        if meta.discarded_through.is_some_and(|frontier| t < frontier) {
            return Err(Error::ResyncRequired);
        }
        if meta.modified.is_none_or(|n| n > t) {
            if let Some(h) = meta
                .history
                .iter()
                .rev()
                .find(|h| h.from <= t && t < h.until)
            {
                let raw = self
                    .store
                    .key(&self.space.revision_key(kind, id, h.version))?
                    .ok_or_else(|| Error::Layout("missing graph history image".into()))?;
                if let Some(s) = self.store.scratch() {
                    s.json(&raw)?;
                }
                return Ok(Some(AtVersion {
                    body: serde_json::from_slice(&raw)?,
                    version: h.version,
                    created: meta.created,
                    modified: Some(h.from),
                }));
            }
            if meta.created.is_none() {
                return Err(Error::ResyncRequired);
            }
            return Ok(None);
        }
        Ok(Some(AtVersion {
            body: current,
            version,
            created: meta.created,
            modified: meta.modified,
        }))
    }
    fn rows(
        &self,
        prefix: Vec<u8>,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, String)>> {
        if limit == 0 || limit > 4096 {
            return Err(Error::Invalid("invalid graph index page size"));
        }
        let from = match after {
            Some(cursor) if cursor.starts_with(&prefix) => {
                let mut k = cursor.to_vec();
                k.push(0);
                k
            }
            Some(_) => return Err(Error::Invalid("invalid adjacency cursor")),
            None => prefix.clone(),
        };
        let until = prefix_end(&prefix).ok_or(Error::Invalid("invalid graph prefix"))?;
        self.store
            .range(&from, &until, limit)?
            .into_iter()
            .map(|(k, v)| {
                if !k.starts_with(&prefix)
                    || v.is_empty()
                    || v.len() > 128
                    || v.contains(&0)
                    || !k.ends_with(&v)
                {
                    return Err(Error::Layout(
                        "graph index identity differs from its key".into(),
                    ));
                }
                Ok((
                    k,
                    String::from_utf8(v)
                        .map_err(|_| Error::Layout("invalid graph index identifier".into()))?,
                ))
            })
            .collect()
    }
    fn node_ids(&self, prefix: Vec<u8>, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        let cursor = after.map(|id| [prefix.as_slice(), id.as_bytes()].concat());
        let prefix_len = prefix.len();
        self.rows(prefix, cursor.as_deref(), limit)?
            .into_iter()
            .map(|(k, id)| {
                if k.len() == prefix_len + id.len() {
                    Ok(id)
                } else {
                    Err(Error::Layout("invalid graph node index suffix".into()))
                }
            })
            .collect()
    }
}
impl<S: ReadStore> GraphSnapshot for View<'_, S> {
    fn audit_index(&self, id: &str, cutoff: Option<i64>) -> Result<AuditIndex> {
        audit::read_index(&self.store, self.space, id, cutoff)
    }
    fn audit_entry(&self, id: &str) -> Result<IdentityAuditEntry> {
        audit::read_entry(&self.store, self.space, id)
    }
    fn read_allowance(&self, bytes: usize) {
        if let Some(s) = self.store.scratch() {
            s.reset(bytes);
        }
    }
    fn history(
        &self,
        kind: HistoryKind,
        id: &str,
        cutoff: Option<i64>,
        before: Option<i64>,
        limit: usize,
    ) -> Result<HistoryPage> {
        let kind = match kind {
            HistoryKind::Node => NODE,
            HistoryKind::Edge => EDGE,
        };
        let Some(meta) = self.metadata(kind, id)? else {
            if self.store.primary(kind, id)?.is_none() {
                return Ok(HistoryPage::default());
            }
            // Untimestamped records have no justified ordering against a cutoff.
            if cutoff.is_some() || before.is_some() {
                return Err(Error::ResyncRequired);
            }
            return Ok(HistoryPage {
                intervals: vec![RecordingInterval {
                    from: None,
                    until: None,
                }],
                creation_unknown: true,
                ..Default::default()
            });
        };
        if cutoff.is_some_and(|at| meta.created.is_some_and(|created| at < created)) {
            return Ok(HistoryPage::default());
        }
        if let Some(at) = cutoff
            && (meta.discarded_through.is_some_and(|until| at < until)
                || meta.created.is_none()
                    && meta
                        .history
                        .first()
                        .map(|v| v.from)
                        .or(meta.modified)
                        .is_none_or(|first| at < first))
        {
            return Err(Error::ResyncRequired);
        }
        let mut intervals = meta
            .modified
            .into_iter()
            .map(|from| (from, None))
            .chain(meta.history.iter().rev().map(|h| (h.from, Some(h.until))))
            .filter(|(from, _)| {
                cutoff.is_none_or(|at| *from <= at)
                    && before.is_none_or(|exclusive| *from < exclusive)
            })
            .map(|(from, until)| RecordingInterval {
                from: Some(from),
                until: until.filter(|end| cutoff.is_none_or(|at| *end <= at)),
            });
        let page = intervals.by_ref().take(limit).collect::<Vec<_>>();
        let next_before = if intervals.next().is_some() {
            page.last().and_then(|window| window.from)
        } else {
            None
        };
        Ok(HistoryPage {
            intervals: page,
            next_before,
            truncated: meta.discarded_through.is_some(),
            creation_unknown: meta.created.is_none(),
        })
    }
    fn node(&self, id: &str, t: Option<i64>) -> Result<Option<GraphNodeRecord>> {
        self.at(NODE, id, t)?
            .map(|r| {
                Ok(GraphNodeRecord {
                    tenant_id: self.space.scope.tenant.clone(),
                    partition_id: self.space.scope.partition.clone(),
                    labels: labels(&r.body)?,
                    node: models::decode_node(r.body)?,
                    version: r.version,
                    created_at_ms: r.created,
                    modified_at_ms: r.modified,
                    superseded_at_ms: None,
                })
            })
            .transpose()
    }
    fn edge(&self, id: &str, t: Option<i64>) -> Result<Option<GraphEdgeRecord>> {
        self.at(EDGE, id, t)?
            .map(|r| {
                Ok(GraphEdgeRecord {
                    tenant_id: self.space.scope.tenant.clone(),
                    partition_id: self.space.scope.partition.clone(),
                    properties: r
                        .body
                        .get("properties")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({})),
                    confidence: r.body.get("confidence").and_then(Value::as_f64),
                    edge: models::decode_edge(r.body)?,
                    version: r.version,
                    created_at_ms: r.created,
                    modified_at_ms: r.modified,
                    superseded_at_ms: None,
                })
            })
            .transpose()
    }
    fn adjacent(
        &self,
        vertex: &str,
        direction: Direction,
        relationship: Option<&str>,
        recorded_at: Option<i64>,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, String)>> {
        if let Some(t) = recorded_at
            && decode_counter(self.store.key(&self.space.key(ADJACENCY_FRONTIER, &[]))?)?
                .is_some_and(|frontier| i128::from(t) < i128::from(frontier))
        {
            return Err(Error::ResyncRequired);
        }
        let tag = match (direction, recorded_at.is_some()) {
            (Direction::Incoming, false) => models::IN,
            (Direction::Outgoing, false) => models::OUT,
            (Direction::Incoming, true) => HIST_IN,
            (Direction::Outgoing, true) => HIST_OUT,
        };
        self.rows(
            self.space.adjacency(tag, vertex, relationship),
            after,
            limit,
        )
    }
    fn nodes_by_label(
        &self,
        label: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.node_ids(self.space.key(LABEL, &[label]), after, limit)
    }
    fn nodes_by_property(
        &self,
        name: &str,
        value: &Value,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let value = index_value(value)?.ok_or(Error::Invalid(
            "property lookup requires an indexed scalar of at most 256 string bytes",
        ))?;
        self.node_ids(self.space.key(PROPERTY, &[name, &value]), after, limit)
    }
    fn merged_sources(&self, target: &str, limit: usize) -> Result<Vec<String>> {
        let prefix = self.space.key(REDIRECTS_IN, &[target]);
        let count = decode_counter(self.store.key(&prefix)?)?.unwrap_or(0);
        if count == 0 {
            return Ok(Vec::new());
        }
        if count >= limit as u64 {
            return Err(Error::GraphOverload(
                crate::GraphOverloadReason::VisitedNodes,
            ));
        }
        let ids = self.node_ids(
            self.space.key(REDIRECTS_IN, &[target, "members"]),
            None,
            count as usize + 1,
        )?;
        if ids.len() != count as usize {
            return Err(Error::Layout(
                "incomplete canonical entity membership".into(),
            ));
        }
        Ok(ids)
    }
    fn merge_binding(&self, id: &str) -> Result<Option<GraphResolution>> {
        let Some((_, record)) = self.store.primary(MERGE, id)? else {
            return Ok(None);
        };
        let text = |key: &str| {
            record[key]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::Layout("invalid stored entity merge".into()))
        };
        Ok(Some(GraphResolution {
            source_id: id.to_owned(),
            canonical_id: text("target")?,
            alias_evidence: None,
            merge_evidence: Some(text("evidence")?),
        }))
    }

    fn resolve_details(
        &self,
        namespace: &str,
        identifier: &str,
    ) -> Result<Option<GraphResolution>> {
        fn field(record: &Value, name: &str) -> Result<String> {
            record[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::Layout("invalid stored entity binding".into()))
        }
        let (source_id, alias_evidence) = if namespace == "id" {
            models::name(identifier)?;
            (identifier.to_owned(), None)
        } else {
            let Some((_, record)) = self
                .store
                .primary(ALIAS, &alias_id(namespace, identifier)?)?
            else {
                return Ok(None);
            };
            (
                field(&record, "node_id")?,
                Some(field(&record, "evidence")?),
            )
        };
        if self.store.primary(NODE, &source_id)?.is_none() {
            return Ok(None);
        }
        let (canonical_id, merge_evidence) = match self.store.primary(MERGE, &source_id)? {
            None => (source_id.clone(), None),
            Some((_, record)) => (field(&record, "target")?, Some(field(&record, "evidence")?)),
        };
        Ok(Some(GraphResolution {
            source_id,
            canonical_id,
            alias_evidence,
            merge_evidence,
        }))
    }
    fn embedding(&self, id: &str) -> Result<Option<Embedding>> {
        self.store
            .primary(VECTOR, id)?
            .map(|(_, body)| decode_embedding(id, &body))
            .transpose()
    }
}

pub(crate) fn decode_embedding(id: &str, body: &Value) -> Result<Embedding> {
    let bytes = hex::decode(
        body["f32le"]
            .as_str()
            .ok_or_else(|| Error::Layout("invalid vector payload".into()))?,
    )
    .map_err(|_| Error::Layout("invalid vector bytes".into()))?;
    if !crate::retrieval_vector::supported_bytes(bytes.len()) {
        return Err(Error::Layout("invalid stored vector dimension".into()));
    }
    Ok(Embedding {
        id: id.into(),
        metadata: serde_json::from_value(body["metadata"].clone())?,
        values: bytes
            .chunks_exact(4)
            .map(|b| f32::from_le_bytes(b.try_into().expect("four bytes")))
            .collect(),
    })
}

/// Compatibility traversal for callers of the Phase 8 structured API.
pub(crate) fn traverse(view: &dyn GraphSnapshot, query: crate::Traversal) -> Result<Vec<Edge>> {
    let visible = |id: &str| {
        Ok::<_, Error>(
            view.node(id, None)?
                .is_some_and(|n| n.node.fact.visible(query.at)),
        )
    };
    if !visible(&query.start)? {
        return Ok(Vec::new());
    }
    let mut visited = BTreeSet::from([query.start.clone()]);
    let mut seen = BTreeSet::new();
    let mut frontier = vec![query.start];
    let mut output = Vec::new();
    let mut examined = 0;
    for _ in 0..query.hops {
        let mut next = Vec::new();
        for vertex in frontier {
            let mut after = None;
            loop {
                let page = view.adjacent(
                    &vertex,
                    query.direction,
                    query.relationship.as_deref(),
                    None,
                    after.as_deref(),
                    16,
                )?;
                let more = page.len() == 16;
                for (key, id) in page {
                    after = Some(key);
                    examined += 1;
                    if examined > query.max_examined {
                        return Err(Error::Overloaded);
                    }
                    if seen.contains(&id) {
                        continue;
                    }
                    let edge = view
                        .edge(&id, None)?
                        .ok_or_else(|| Error::Layout("dangling adjacency".into()))?
                        .edge;
                    let target = match query.direction {
                        Direction::Incoming => &edge.from,
                        Direction::Outgoing => &edge.to,
                    };
                    if !edge.fact.visible(query.at) || !visible(target)? {
                        continue;
                    }
                    seen.insert(id);
                    if visited.insert(target.clone()) {
                        next.push(target.clone());
                    }
                    output.push(edge);
                    if output.len() == query.max_edges {
                        return Ok(output);
                    }
                }
                if !more {
                    break;
                }
            }
        }
        frontier = next;
    }
    Ok(output)
}
