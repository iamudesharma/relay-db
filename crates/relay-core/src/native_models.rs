//! Collection-scoped graph and exact-vector records in the native document transaction.
use super::*;
use crate::Distance;
use relay_storage_native::Snapshot;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(crate) const NODE: &str = "\0node/";
pub(crate) const EDGE: &str = "\0edge/";
pub(crate) const VECTOR: &str = "\0vector/";
pub(crate) const OUT: u8 = 0x41;
pub(crate) const IN: u8 = 0x42;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fact {
    pub valid_from: i64,
    pub valid_until: Option<i64>,
    pub evidence: String,
    pub inferred: bool,
}
impl Fact {
    fn validate(&self) -> Result<()> {
        if self
            .valid_until
            .is_some_and(|until| until <= self.valid_from)
            || self.evidence.trim().is_empty()
            || self.evidence.len() > 1024
        {
            return Err(Error::Invalid(
                "fact requires evidence and a nonempty validity interval",
            ));
        }
        Ok(())
    }
    pub(crate) fn visible(&self, at: i64) -> bool {
        self.valid_from <= at && self.valid_until.is_none_or(|until| at < until)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: String,
    pub properties: Value,
    pub fact: Fact,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edge {
    pub id: String,
    pub from: String,
    pub to: String,
    pub relationship: String,
    pub fact: Fact,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Embedding {
    pub id: String,
    pub values: Vec<f32>,
    pub metadata: BTreeMap<String, String>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Neighbor {
    pub id: String,
    pub score: f64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Incoming,
    Outgoing,
}
#[derive(Clone, Debug)]
pub struct Traversal {
    pub start: String,
    pub direction: Direction,
    pub relationship: Option<String>,
    pub at: i64,
    pub hops: u8,
    pub max_edges: usize,
    pub max_examined: usize,
}
impl Traversal {
    pub(crate) fn validate(&self) -> Result<()> {
        name(&self.start)?;
        if let Some(kind) = &self.relationship {
            name(kind)?;
        }
        if !(1..=2).contains(&self.hops)
            || !(1..=100).contains(&self.max_edges)
            || !(1..=4096).contains(&self.max_examined)
        {
            return Err(Error::Invalid("invalid traversal bounds"));
        }
        Ok(())
    }
}
/// One request targets one authenticated physical partition. Document mutations may use
/// any collection granted by the same credential. Model mutations use the named collection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "op",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ModelMutation {
    Document(Mutation),
    CreateNode(Node),
    UpdateNode(Node),
    CreateEdge(Edge),
    UpdateEdge(Edge),
    UpsertVector(Embedding),
    PutVector {
        embedding: Embedding,
        properties: Value,
    },
    DefineSearchIndex(crate::retrieval::SearchDefinition),
    DeleteVector(String),
    PutNode {
        node: Node,
        labels: Vec<String>,
    },
    PutEdge {
        edge: Edge,
        properties: Value,
        confidence: Option<f64>,
    },
    DeleteNode(String),
    DeleteEdge(String),
    UnmergeEntity(String),
    BindAlias {
        namespace: String,
        identifier: String,
        node_id: String,
        evidence: String,
    },
    DeleteAlias {
        namespace: String,
        identifier: String,
    },
    MergeEntity {
        source: String,
        target: String,
        evidence: String,
    },
}

pub(crate) fn name(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        return Err(Error::Invalid("invalid graph or vector identifier"));
    }
    Ok(())
}

pub(crate) fn public_collection(collection: &str) -> &str {
    [
        NODE,
        EDGE,
        VECTOR,
        crate::graph_store::ALIAS,
        crate::graph_store::MERGE,
        crate::retrieval::DEFINITION,
        crate::graphrag::METADATA,
    ]
    .iter()
    .find_map(|prefix| collection.strip_prefix(prefix))
    .unwrap_or(collection)
}
pub(crate) fn vector_valid(values: &[f32]) -> Result<()> {
    if !crate::retrieval_vector::supported_dimension(values.len())
        || values.iter().any(|n| !n.is_finite())
    {
        return Err(Error::Invalid(
            "expected 100, 384, 768, 1536 or 3072 finite Float32 values",
        ));
    }
    Ok(())
}

pub(crate) fn metadata_bytes(map: &BTreeMap<String, String>) -> usize {
    map.iter()
        .fold((1 + map.len() / 5).saturating_mul(1024), |n, (k, v)| {
            n.saturating_add(k.capacity()).saturating_add(v.capacity())
        })
}
pub(crate) fn validate_search(
    values: &[f32],
    distance: Distance,
    filter: &BTreeMap<String, String>,
    k: usize,
) -> Result<()> {
    vector_valid(values)?;
    if !(1..=100).contains(&k) || filter.len() > 16 {
        return Err(Error::Invalid("invalid exact search bounds"));
    }
    for (k, v) in filter {
        name(k)?;
        name(v)?;
    }
    if matches!(distance, Distance::Cosine) && values.iter().all(|&x| x == 0.0) {
        return Err(Error::Invalid("zero cosine query"));
    }
    Ok(())
}

// A valid user metadata key cannot contain NUL. The native binary envelope
// remains readable by legacy consumers expecting a string-to-string map.
const TYPED_PROPERTIES_KEY: &str = "\0relaydb.vector_properties.v1";
const MAX_PROPERTY_BYTES: usize = 8192;

pub(crate) fn validate_vector_properties(
    metadata: &BTreeMap<String, String>,
    props: &Value,
) -> Result<()> {
    crate::graph_store::validate_properties(props)?;
    let fields = props.as_object().expect("validated property object");
    if crate::database::encoded_size(props)? > MAX_PROPERTY_BYTES {
        return Err(Error::Invalid("typed vector properties exceed 8 KiB"));
    }
    for key in fields.keys() {
        if metadata.contains_key(key)
            || matches!(
                key.as_str(),
                "model" | "model_version" | "evidence" | "embedding_id"
            )
        {
            return Err(Error::Invalid(
                "vector properties duplicate reserved or legacy metadata",
            ));
        }
    }
    crate::retrieval::validity(props)?;
    if let Some(text) = fields.get("text")
        && text.as_str().is_none_or(|s| s.contains('\0'))
    {
        return Err(Error::Invalid("invalid vector search text"));
    }
    if let Some(ids) = fields.get("identifiers") {
        let ids = ids
            .as_array()
            .filter(|items| items.len() <= 32)
            .ok_or(Error::Invalid("expected at most 32 identifiers"))?;
        for id in ids {
            name(
                id.as_str()
                    .ok_or(Error::Invalid("expected string identifier"))?,
            )?;
        }
    }
    Ok(())
}

impl Embedding {
    fn retained_bytes(&self) -> usize {
        self.id
            .capacity()
            .saturating_add(self.values.capacity().saturating_mul(size_of::<f32>()))
            .saturating_add(metadata_bytes(&self.metadata))
    }
    fn upsert(self, collection: &str, properties: Option<Value>) -> Result<Mutation> {
        name(&self.id)?;
        vector_valid(&self.values)?;
        if self.metadata.len() > 16 {
            return Err(Error::Invalid("at most 16 vector metadata fields"));
        }
        for (key, value) in &self.metadata {
            name(key)?;
            name(value)?;
        }
        if let Some(p) = &properties {
            validate_vector_properties(&self.metadata, p)?;
        }
        let bytes = self
            .values
            .iter()
            .flat_map(|n| n.to_le_bytes())
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({"metadata":self.metadata,"f32le":hex::encode(bytes)});
        if let Some(p) = properties {
            body["properties"] = p;
        }
        Ok(Mutation::Upsert {
            collection: format!("{VECTOR}{collection}"),
            document: Document { id: self.id, body },
        })
    }
}

impl ModelMutation {
    pub(crate) fn retained_bytes(&self) -> Result<usize> {
        Ok(match self {
            Self::DefineSearchIndex(spec) => {
                spec.model.capacity() + spec.model_version.capacity() + 256
            }
            Self::Document(mutation) => crate::native_resources::retained_mutation(mutation)?,
            Self::CreateNode(node) | Self::UpdateNode(node) => node
                .id
                .capacity()
                .saturating_add(node.fact.evidence.capacity())
                .saturating_add(crate::native_resources::retained_json(&node.properties, 0)?),
            Self::CreateEdge(edge) | Self::UpdateEdge(edge) => edge
                .id
                .capacity()
                .saturating_add(edge.from.capacity())
                .saturating_add(edge.to.capacity())
                .saturating_add(edge.relationship.capacity())
                .saturating_add(edge.fact.evidence.capacity()),
            Self::UpsertVector(v) => v.retained_bytes(),
            Self::PutVector {
                embedding,
                properties,
            } => embedding
                .retained_bytes()
                .saturating_add(crate::native_resources::retained_json(properties, 0)?),
            Self::DeleteVector(id)
            | Self::DeleteNode(id)
            | Self::DeleteEdge(id)
            | Self::UnmergeEntity(id) => id.capacity(),
            Self::PutNode { node, labels } => {
                node.id.capacity()
                    + node.fact.evidence.capacity()
                    + crate::native_resources::retained_json(&node.properties, 0)?
                    + labels.capacity() * size_of::<String>()
                    + labels.iter().map(String::capacity).sum::<usize>()
            }
            Self::PutEdge {
                edge, properties, ..
            } => {
                edge.id.capacity()
                    + edge.from.capacity()
                    + edge.to.capacity()
                    + edge.relationship.capacity()
                    + edge.fact.evidence.capacity()
                    + crate::native_resources::retained_json(properties, 0)?
            }
            Self::BindAlias {
                namespace,
                identifier,
                node_id,
                evidence,
            } => {
                namespace.capacity()
                    + identifier.capacity()
                    + node_id.capacity()
                    + evidence.capacity()
            }
            Self::DeleteAlias {
                namespace,
                identifier,
            } => namespace.capacity() + identifier.capacity(),
            Self::MergeEntity {
                source,
                target,
                evidence,
            } => source.capacity() + target.capacity() + evidence.capacity(),
        })
    }
    pub(crate) fn into_mutation(self, collection: &str) -> Result<Mutation> {
        let insert = matches!(
            &self,
            Self::CreateNode(_)
                | Self::CreateEdge(_)
                | Self::BindAlias { .. }
                | Self::MergeEntity { .. }
        );
        let upsert = matches!(&self, Self::PutNode { .. } | Self::PutEdge { .. });
        let (prefix, id, body) = match self {
            Self::DefineSearchIndex(spec) => {
                spec.validate()?;
                return Ok(Mutation::Upsert {
                    collection: format!("{}{collection}", crate::retrieval::DEFINITION),
                    document: Document {
                        id: crate::retrieval::DEFINITION_ID.to_owned(),
                        body: serde_json::to_value(spec)?,
                    },
                });
            }
            Self::Document(mutation) => {
                let name = match &mutation {
                    Mutation::Insert { collection, .. }
                    | Mutation::Update { collection, .. }
                    | Mutation::CompareAndSwap { collection, .. }
                    | Mutation::Upsert { collection, .. }
                    | Mutation::Delete { collection, .. } => collection,
                };
                if name.contains('\0') {
                    return Err(Error::Invalid("reserved model collection"));
                }
                return Ok(mutation);
            }
            Self::UpsertVector(v) => return v.upsert(collection, None),
            Self::PutVector {
                embedding,
                properties,
            } => return embedding.upsert(collection, Some(properties)),
            Self::DeleteNode(ref id)
            | Self::DeleteEdge(ref id)
            | Self::DeleteVector(ref id)
            | Self::UnmergeEntity(ref id) => {
                name(id)?;
                let kind = match &self {
                    Self::DeleteNode(_) => NODE,
                    Self::DeleteEdge(_) => EDGE,
                    Self::UnmergeEntity(_) => crate::graph_store::MERGE,
                    _ => VECTOR,
                };
                return Ok(Mutation::Delete {
                    collection: format!("{kind}{collection}"),
                    id: id.clone(),
                });
            }
            Self::PutNode { node, mut labels } => {
                name(&node.id)?;
                node.fact.validate()?;
                crate::graph_store::validate_properties(&node.properties)?;
                if labels.is_empty() || labels.len() > 16 {
                    return Err(Error::Invalid("expected 1 to 16 node labels"));
                }
                for label in &labels {
                    name(label)?;
                }
                labels.sort_unstable();
                labels.dedup();
                let mut body = serde_json::to_value(&node)?;
                body["labels"] = serde_json::to_value(labels)?;
                (NODE, node.id, body)
            }
            Self::PutEdge {
                edge,
                properties,
                confidence,
            } => {
                for s in [&edge.id, &edge.from, &edge.to, &edge.relationship] {
                    name(s)?;
                }
                edge.fact.validate()?;
                crate::graph_store::validate_properties(&properties)?;
                if confidence.is_some_and(|n| !n.is_finite() || !(0.0..=1.0).contains(&n)) {
                    return Err(Error::Invalid(
                        "confidence must be a finite score between zero and one",
                    ));
                }
                let mut body = serde_json::to_value(&edge)?;
                body["properties"] = properties;
                body["confidence"] = serde_json::to_value(confidence)?;
                (EDGE, edge.id, body)
            }
            Self::BindAlias {
                namespace,
                identifier,
                node_id,
                evidence,
            } => {
                let id = crate::graph_store::alias_id(&namespace, &identifier)?;
                name(&node_id)?;
                crate::graph_store::evidence(&evidence)?;
                (
                    crate::graph_store::ALIAS,
                    id,
                    serde_json::json!({"namespace":namespace,"identifier":identifier,"node_id":node_id,"evidence":evidence}),
                )
            }
            Self::DeleteAlias {
                namespace,
                identifier,
            } => {
                return Ok(Mutation::Delete {
                    collection: format!("{}{collection}", crate::graph_store::ALIAS),
                    id: crate::graph_store::alias_id(&namespace, &identifier)?,
                });
            }
            Self::MergeEntity {
                source,
                target,
                evidence,
            } => {
                name(&source)?;
                name(&target)?;
                crate::graph_store::evidence(&evidence)?;
                if source == target {
                    return Err(Error::Invalid("cannot merge an entity with itself"));
                }
                (
                    crate::graph_store::MERGE,
                    source,
                    serde_json::json!({"target":target,"evidence":evidence}),
                )
            }
            Self::CreateNode(n) | Self::UpdateNode(n) => {
                name(&n.id)?;
                n.fact.validate()?;
                crate::graph_store::validate_properties(&n.properties)?;
                (NODE, n.id.clone(), serde_json::to_value(n)?)
            }
            Self::CreateEdge(e) | Self::UpdateEdge(e) => {
                for s in [&e.id, &e.from, &e.to, &e.relationship] {
                    name(s)?;
                }
                e.fact.validate()?;
                (EDGE, e.id.clone(), serde_json::to_value(e)?)
            }
        };
        let collection = format!("{prefix}{collection}");
        let document = Document { id, body };
        if upsert {
            Ok(Mutation::Upsert {
                collection,
                document,
            })
        } else if insert {
            Ok(Mutation::Insert {
                collection,
                document,
            })
        } else {
            Ok(Mutation::Update {
                collection,
                document,
            })
        }
    }
}

// Vector values use a versioned document envelope with binary payload. Byte 0xff
// cannot begin valid JSON. The little-endian vector follows length-prefixed metadata.
pub(super) fn encode_record(collection: &str, version: i64, body: &Value) -> Result<Vec<u8>> {
    if !collection.starts_with(VECTOR) {
        return encode_document(version, body);
    }
    let data = hex::decode(
        body["f32le"]
            .as_str()
            .ok_or(Error::Invalid("missing vector data"))?,
    )
    .map_err(|_| Error::Invalid("invalid vector data"))?;
    let metadata = if let Some(props) = body.get("properties") {
        let mut legacy: BTreeMap<String, String> =
            serde_json::from_value(body["metadata"].clone())?;
        validate_vector_properties(&legacy, props)?;
        if legacy
            .insert(TYPED_PROPERTIES_KEY.into(), serde_json::to_string(props)?)
            .is_some()
        {
            return Err(Error::Invalid("reserved vector metadata key"));
        }
        serde_json::to_vec(&legacy)?
    } else {
        serde_json::to_vec(&body["metadata"])?
    };
    let size =
        u16::try_from(metadata.len()).map_err(|_| Error::Invalid("vector metadata too large"))?;
    let mut bytes = version.to_le_bytes().to_vec();
    bytes.push(255);
    bytes.extend_from_slice(&size.to_le_bytes());
    bytes.extend_from_slice(&metadata);
    bytes.extend_from_slice(&data);
    Ok(bytes)
}

pub(crate) fn vector_parts(bytes: &[u8]) -> Result<(i64, &[u8], &[u8])> {
    if bytes.len() < 11 || bytes[8] != 255 {
        return Err(Error::Layout("invalid native vector record".into()));
    }
    let version = i64::from_le_bytes(bytes[..8].try_into().expect("checked length"));
    let end = 11 + u16::from_le_bytes([bytes[9], bytes[10]]) as usize;
    let meta = bytes
        .get(11..end)
        .ok_or_else(|| Error::Layout("invalid native vector header".into()))?;
    let data = &bytes[end..];
    if !crate::retrieval_vector::supported_bytes(data.len()) {
        return Err(Error::Layout("invalid native vector length".into()));
    }
    Ok((version, meta, data))
}

fn unpack_vector_metadata(bytes: &[u8]) -> Result<(BTreeMap<String, String>, Option<String>)> {
    let mut meta: BTreeMap<String, String> = serde_json::from_slice(bytes)?;
    let encoded = meta.remove(TYPED_PROPERTIES_KEY);
    Ok((meta, encoded))
}

pub(super) fn decode_vector_document(bytes: &[u8]) -> Result<(i64, Value)> {
    decode_vector_document_charged(bytes, |_| Ok(()))
}

pub(super) fn decode_vector_document_charged(
    bytes: &[u8],
    reserve_properties: impl FnOnce(&[u8]) -> Result<()>,
) -> Result<(i64, Value)> {
    let (version, meta, data) = vector_parts(bytes)?;
    let (metadata, encoded) = unpack_vector_metadata(meta)?;
    let props = encoded
        .map(|s| -> Result<Value> {
            if s.len() > MAX_PROPERTY_BYTES {
                return Err(Error::Layout("oversized stored vector properties".into()));
            }
            // Nested JSON is a string in the physical envelope. Charge its own
            // structure before materializing it on a bounded graph/search read.
            reserve_properties(s.as_bytes())?;
            let props = serde_json::from_str(&s)?;
            validate_vector_properties(&metadata, &props)
                .map_err(|_| Error::Layout("invalid stored vector properties".into()))?;
            Ok(props)
        })
        .transpose()?;
    let mut body = serde_json::json!({"metadata":metadata,"f32le":hex::encode(data)});
    if let Some(p) = props {
        body["properties"] = p;
    }
    Ok((version, body))
}

/// Extended storage fields are private to the versioned record envelope.
pub(crate) fn decode_node(mut body: Value) -> Result<Node> {
    if let Some(fields) = body.as_object_mut() {
        fields.remove("labels");
    }
    Ok(serde_json::from_value(body)?)
}
pub(crate) fn decode_edge(mut body: Value) -> Result<Edge> {
    if let Some(fields) = body.as_object_mut() {
        fields.remove("properties");
        fields.remove("confidence");
    }
    Ok(serde_json::from_value(body)?)
}

fn read_record<T>(
    engine: &Engine,
    snapshot: &Snapshot,
    scope: &Scope,
    collection: &str,
    prefix: &str,
    id: &str,
    decode: impl FnOnce(Value) -> Result<T>,
) -> Result<ReadReply<Option<T>>> {
    name(id)?;
    let bytes = snapshot
        .get(&document_key(scope, &format!("{prefix}{collection}"), id))
        .map_err(map_native)?;
    let Some(bytes) = bytes else {
        return Ok(ReadReply::unmetered(None));
    };
    let json = bytes
        .get(8..)
        .ok_or_else(|| Error::Layout("invalid model record".into()))?;
    let charge = engine
        .reserve_memory_class(
            MemoryClass::GraphWork,
            crate::native_resources::decoded_json(json),
        )
        .map_err(map_native)?;
    Ok(ReadReply {
        value: Some(decode(serde_json::from_slice(json)?)?),
        charge,
    })
}

impl NativeShard {
    pub(crate) fn node(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<Node>>> {
        read_record(
            &self.engine,
            &self.engine.snapshot(),
            scope,
            collection,
            NODE,
            id,
            decode_node,
        )
    }
    pub(crate) fn edge(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<Edge>>> {
        read_record(
            &self.engine,
            &self.engine.snapshot(),
            scope,
            collection,
            EDGE,
            id,
            decode_edge,
        )
    }
    pub(crate) fn traverse(
        &self,
        scope: &Scope,
        collection: &str,
        query: Traversal,
    ) -> Result<ReadReply<Vec<Edge>>> {
        let charge = self
            .engine
            .reserve_memory_class(MemoryClass::GraphWork, 256 * 1024 + query.max_edges * 4096)
            .map_err(map_native)?;
        let snap = self.engine.snapshot();
        let view = super::graph::view(scope, collection, &snap);
        let value = crate::graph_store::traverse(&view, query)?;
        Ok(ReadReply { value, charge })
    }

    pub(crate) fn embedding(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<Embedding>>> {
        name(id)?;
        let bytes = self
            .engine
            .snapshot()
            .get(&document_key(scope, &format!("{VECTOR}{collection}"), id))
            .map_err(map_native)?;
        let charge = self
            .engine
            .reserve_memory_class(
                MemoryClass::VectorWork,
                bytes.as_ref().map_or(0, |b| b.len() * 6 + 16 * 1024),
            )
            .map_err(map_native)?;
        let value = bytes
            .map(|b| {
                let (_, meta, data) = vector_parts(&b)?;
                Ok::<_, Error>(Embedding {
                    id: id.into(),
                    metadata: unpack_vector_metadata(meta)?.0,
                    values: floats(data).collect(),
                })
            })
            .transpose()?;
        Ok(ReadReply { value, charge })
    }

    pub(crate) fn nearest(
        &self,
        scope: &Scope,
        collection: &str,
        values: &[f32],
        distance: Distance,
        filter: &BTreeMap<String, String>,
        k: usize,
    ) -> Result<ReadReply<Vec<Neighbor>>> {
        let charge = self
            .engine
            .reserve_memory_class(MemoryClass::VectorWork, 512 * 1024 + k * 256)
            .map_err(map_native)?;
        let snap = self.engine.snapshot();
        let prefix = document_prefix(scope, &format!("{VECTOR}{collection}"));
        let end = prefix_end(&prefix);
        let mut start = prefix.clone();
        let mut top = Vec::<Neighbor>::with_capacity(k + 1);
        loop {
            let (rows, _raw) = snap
                .range_charged(Some(&start), end.as_deref(), 8)
                .map_err(map_native)?;
            let more = rows.len() == 8;
            for (key, bytes) in rows {
                let id = std::str::from_utf8(&key[prefix.len()..])
                    .map_err(|_| Error::Layout("invalid vector ID".into()))?;
                let (_, meta, data) = vector_parts(&bytes)?;
                if data.len() == values.len() * 4 {
                    let (metadata, _) = unpack_vector_metadata(meta)?;
                    if filter.iter().all(|(k, v)| metadata.get(k) == Some(v)) {
                        let mut dot = 0.;
                        let mut left = 0.;
                        let mut right = 0.;
                        let mut squared = 0.;
                        for (a, b) in floats(data)
                            .map(f64::from)
                            .zip(values.iter().copied().map(f64::from))
                        {
                            dot += a * b;
                            left += a * a;
                            right += b * b;
                            squared += (a - b) * (a - b);
                        }
                        let score = match distance {
                            Distance::Cosine if left == 0. => None,
                            Distance::Cosine => Some(dot / (left * right).sqrt()),
                            Distance::Dot => Some(dot),
                            Distance::Euclidean => Some(-squared.sqrt()),
                        };
                        if let Some(score) = score {
                            let rank = top.partition_point(|n| {
                                n.score > score || (n.score == score && n.id.as_str() < id)
                            });
                            if rank < k {
                                top.insert(
                                    rank,
                                    Neighbor {
                                        id: id.into(),
                                        score,
                                    },
                                );
                                top.truncate(k);
                            }
                        }
                    }
                }
                start = key;
                start.push(0);
            }
            if !more {
                break;
            }
        }
        Ok(ReadReply { value: top, charge })
    }
}
fn floats(bytes: &[u8]) -> impl Iterator<Item = f32> + '_ {
    bytes
        .chunks_exact(4)
        .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}
