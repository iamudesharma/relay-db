//! Bounded structured graph reads on one authenticated collection snapshot.
use crate::{Direction, Distance, Error, GraphEdgeRecord, GraphNodeRecord, Result, SessionFence};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod control;
mod domain;
mod execute;

pub(crate) use control::{GraphControl, ReadScratch};
pub(crate) use execute::execute;

/// Query work and response bounds. A plan that exceeds its budget fails as a whole.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GraphLimits {
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_edges: usize,
    pub max_intermediate: usize,
    pub max_memory_bytes: usize,
    pub max_result_bytes: usize,
    pub timeout_ms: u64,
}

impl Default for GraphLimits {
    fn default() -> Self {
        Self {
            max_depth: 4,
            max_nodes: 256,
            max_edges: 2048,
            max_intermediate: 4096,
            max_memory_bytes: 2 << 20,
            max_result_bytes: 128 << 10,
            timeout_ms: 250,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphQuery {
    pub valid_at: i64,
    #[serde(default)]
    pub recorded_at: Option<i64>,
    #[serde(default)]
    pub limits: GraphLimits,
    pub operation: GraphOperation,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeFilter {
    pub labels: Vec<String>,
    pub properties: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphStep {
    pub direction: Direction,
    #[serde(default)]
    pub relationship: Option<String>,
    #[serde(default)]
    pub target: NodeFilter,
    #[serde(default)]
    pub edge_properties: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraversalOrder {
    #[default]
    BreadthFirst,
    DepthFirst,
}

/// Only indexed or explicit candidate sources are accepted.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case", deny_unknown_fields)]
pub enum GraphCandidates {
    Ids { ids: Vec<String> },
    Label { label: String },
    Property { name: String, value: Value },
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictOrder {
    #[default]
    ExplicitFirst,
    LatestFirst,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PreferencePolicy {
    pub include_inferred: bool,
    pub order: ConflictOrder,
}

/// Prices use integer minor currency units. IDs refer to nodes in the same graph.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProductConstraints {
    pub max_price_minor: Option<i64>,
    pub currency: Option<String>,
    pub require_available: bool,
    pub category: Option<String>,
    pub required_features: Vec<String>,
    pub excluded_features: Vec<String>,
    pub compatible_with: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphVectorQuery {
    pub model: String,
    pub model_version: String,
    pub embedding: Vec<f32>,
    #[serde(default)]
    pub distance: Distance,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum GraphOperation {
    GetNode {
        id: String,
    },
    GetEdge {
        id: String,
    },
    NodeHistory {
        id: String,
        #[serde(default)]
        before_recorded_at: Option<i64>,
        limit: usize,
    },
    EdgeHistory {
        id: String,
        #[serde(default)]
        before_recorded_at: Option<i64>,
        limit: usize,
    },
    Resolve {
        namespace: String,
        identifier: String,
    },
    ResolveEvidence {
        namespace: String,
        identifier: String,
    },
    IdentityAudit {
        id: String,
        limit: usize,
    },
    FindNodes {
        candidates: GraphCandidates,
        #[serde(default)]
        filter: NodeFilter,
        limit: usize,
    },
    /// Find potential duplicates within an explicit or indexed candidate set.
    DetectDuplicates {
        candidates: GraphCandidates,
        property: String,
        spelling: String,
        limit: usize,
    },
    Neighbors {
        start: String,
        step: GraphStep,
        limit: usize,
    },
    Traverse {
        start: String,
        step: GraphStep,
        depth: usize,
        #[serde(default)]
        order: TraversalOrder,
        limit: usize,
    },
    MatchPattern {
        start: String,
        steps: Vec<GraphStep>,
        limit: usize,
    },
    ShortestPath {
        start: String,
        target: String,
        step: GraphStep,
    },
    CurrentPreferences {
        customer: String,
        #[serde(default)]
        policy: PreferencePolicy,
    },
    RankEntities {
        candidates: GraphCandidates,
        #[serde(default)]
        filter: NodeFilter,
        vector: GraphVectorQuery,
        limit: usize,
    },
    RankEdges {
        ids: Vec<String>,
        vector: GraphVectorQuery,
        limit: usize,
    },
    VectorExpand {
        candidates: GraphCandidates,
        vector: GraphVectorQuery,
        top_k: usize,
        step: GraphStep,
        limit: usize,
    },
    ProductContext {
        customer: String,
        candidates: GraphCandidates,
        #[serde(default)]
        constraints: ProductConstraints,
        #[serde(default)]
        policy: PreferencePolicy,
        #[serde(default)]
        ranking: Option<GraphVectorQuery>,
        #[serde(default)]
        voice_fence: Option<SessionFence>,
        limit: usize,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphPath {
    pub nodes: Vec<String>,
    pub edges: Vec<GraphEdgeRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RankedEntity {
    pub node: GraphNodeRecord,
    pub vector_id: String,
    pub score: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RankedEdge {
    pub edge: GraphEdgeRecord,
    pub vector: VectorEvidence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RankedExpansion {
    pub origin: RankedEntity,
    pub paths: Vec<GraphPath>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactValidity {
    Current,
    Expired,
    Future,
}
impl FactValidity {
    fn at(fact: &crate::Fact, time: i64) -> Self {
        if time < fact.valid_from {
            Self::Future
        } else if fact.valid_until.is_some_and(|until| time >= until) {
            Self::Expired
        } else {
            Self::Current
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "record", rename_all = "snake_case")]
pub enum HistoricalRecord {
    Node(GraphNodeRecord),
    Edge(GraphEdgeRecord),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphHistoryEntry {
    pub record: HistoricalRecord,
    pub validity: FactValidity,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProductMatch {
    pub product: GraphNodeRecord,
    pub matched_preference_ids: Vec<String>,
    pub relationships: Vec<GraphEdgeRecord>,
    pub vector: Option<VectorEvidence>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VectorEvidence {
    pub vector_id: String,
    pub model: String,
    pub model_version: String,
    pub score: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GraphData {
    Node {
        node: Option<GraphNodeRecord>,
    },
    Edge {
        edge: Option<GraphEdgeRecord>,
    },
    Resolution {
        binding: Option<crate::GraphResolution>,
    },
    IdentityAudit {
        entries: Vec<crate::IdentityAuditEntry>,
        has_more: bool,
        history_truncated: bool,
    },
    History {
        entries: Vec<GraphHistoryEntry>,
        next_before_recorded_at: Option<i64>,
        history_truncated: bool,
        creation_time_unknown: bool,
    },
    Nodes {
        nodes: Vec<GraphNodeRecord>,
    },
    Paths {
        paths: Vec<GraphPath>,
    },
    Preferences {
        relationships: Vec<GraphEdgeRecord>,
    },
    Ranked {
        hits: Vec<RankedEntity>,
    },
    RankedEdges {
        hits: Vec<RankedEdge>,
    },
    Expansions {
        expansions: Vec<RankedExpansion>,
    },
    Context {
        preferences: Vec<GraphEdgeRecord>,
        products: Vec<ProductMatch>,
        constraints: ProductConstraints,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        identity_evidence: Vec<crate::GraphResolution>,
    },
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct GraphWork {
    pub visited_nodes: usize,
    pub examined_edges: usize,
    pub intermediate_items: usize,
    pub charged_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_coverage: Option<GraphVectorCoverage>,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct GraphVectorCoverage {
    pub candidates: usize,
    pub scored: usize,
    pub missing_reference: usize,
    pub missing_embedding: usize,
    pub different_model: usize,
    pub zero_cosine_norm: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphResult {
    pub data: GraphData,
    pub work: GraphWork,
}

pub(super) fn identifier(value: &str) -> Result<()> {
    crate::native_adapter::models::name(value)
}

fn bounded_limit(limit: usize) -> Result<()> {
    if !(1..=100).contains(&limit) {
        return Err(Error::Invalid("graph result limit must be 1 to 100"));
    }
    Ok(())
}

fn scalar(value: &Value) -> Result<()> {
    if value.is_object() || value.is_array() || value.as_str().is_some_and(|x| x.len() > 1024) {
        return Err(Error::Invalid(
            "graph filters require bounded scalar properties",
        ));
    }
    Ok(())
}

fn properties(values: &BTreeMap<String, Value>) -> Result<()> {
    if values.len() > 16 {
        return Err(Error::Invalid("at most 16 graph property predicates"));
    }
    for (key, value) in values {
        identifier(key)?;
        scalar(value)?;
    }
    Ok(())
}

fn names(values: &[String], max: usize) -> Result<()> {
    if values.len() > max {
        return Err(Error::Invalid("too many graph identifiers"));
    }
    values.iter().try_for_each(|v| identifier(v))
}
impl NodeFilter {
    fn validate(&self) -> Result<()> {
        names(&self.labels, 16)?;
        properties(&self.properties)
    }
    fn matches(&self, node: &GraphNodeRecord) -> bool {
        self.labels.iter().all(|label| node.labels.contains(label))
            && self
                .properties
                .iter()
                .all(|(k, v)| node.node.properties.get(k) == Some(v))
    }
}
impl GraphStep {
    fn validate(&self) -> Result<()> {
        if let Some(r) = &self.relationship {
            identifier(r)?;
        }
        self.target.validate()?;
        properties(&self.edge_properties)
    }
}
impl GraphCandidates {
    fn validate(&self, historical: bool) -> Result<()> {
        match self {
            Self::Ids { ids } => names(ids, 2048),
            _ if historical => Err(Error::Invalid(
                "historical node candidates require explicit IDs",
            )),
            Self::Label { label } => identifier(label),
            Self::Property { name, value } => {
                identifier(name)?;
                if value.as_str().is_some_and(|text| text.len() > 256) {
                    return Err(Error::Invalid(
                        "indexed property strings are limited to 256 bytes",
                    ));
                }
                scalar(value)
            }
        }
    }
}
impl GraphVectorQuery {
    fn validate(&self) -> Result<()> {
        identifier(&self.model)?;
        identifier(&self.model_version)?;
        if !crate::retrieval_vector::supported_dimension(self.embedding.len())
            || self.embedding.iter().any(|v| !v.is_finite())
            || matches!(self.distance, Distance::Cosine) && self.embedding.iter().all(|&v| v == 0.)
        {
            return Err(Error::Invalid(
                "invalid graph vector query dimensions or values",
            ));
        }
        Ok(())
    }
}
impl ProductConstraints {
    fn validate(&self) -> Result<()> {
        if self.max_price_minor.is_some_and(|v| v < 0)
            || self.max_price_minor.is_some() && self.currency.is_none()
        {
            return Err(Error::Invalid(
                "graph price cap requires nonnegative minor units and a currency",
            ));
        }
        if let Some(v) = &self.currency {
            identifier(v)?;
        }
        if let Some(v) = &self.category {
            identifier(v)?;
        }
        names(&self.required_features, 64)?;
        names(&self.excluded_features, 64)?;
        names(&self.compatible_with, 64)
    }
}

impl GraphQuery {
    pub(crate) fn validate(&self) -> Result<()> {
        let b = &self.limits;
        if !(1..=8).contains(&b.max_depth)
            || !(1..=4096).contains(&b.max_nodes)
            || !(1..=32768).contains(&b.max_edges)
            || !(1..=65536).contains(&b.max_intermediate)
            || !(4096..=8 << 20).contains(&b.max_memory_bytes)
            || !(256..=1 << 20).contains(&b.max_result_bytes)
            || b.max_result_bytes > b.max_memory_bytes
            || !(1..=2000).contains(&b.timeout_ms)
        {
            return Err(Error::Invalid("invalid graph execution bounds"));
        }
        let historical = self.recorded_at.is_some();
        let vector_check = |v: &GraphVectorQuery| {
            if historical {
                return Err(Error::Invalid("historical vector ranking is unavailable"));
            }
            v.validate()
        };
        use GraphOperation::*;
        match &self.operation {
            GetNode { id } | GetEdge { id } => identifier(id),
            NodeHistory { id, limit, .. }
            | EdgeHistory { id, limit, .. }
            | IdentityAudit { id, limit } => {
                identifier(id)?;
                bounded_limit(*limit)
            }
            Resolve {
                namespace,
                identifier: id,
            }
            | ResolveEvidence {
                namespace,
                identifier: id,
            } => {
                if historical {
                    return Err(Error::Invalid("historical alias resolution is unavailable"));
                }
                identifier(namespace)?;
                identifier(id)
            }
            FindNodes {
                candidates,
                filter,
                limit,
            } => {
                candidates.validate(historical)?;
                filter.validate()?;
                bounded_limit(*limit)
            }
            DetectDuplicates {
                candidates,
                property,
                spelling,
                limit,
            } => {
                candidates.validate(historical)?;
                identifier(property)?;
                if spelling.trim().is_empty() || spelling.len() > 256 {
                    return Err(Error::Invalid("expected a name of 1 to 256 bytes"));
                }
                bounded_limit(*limit)
            }
            Neighbors { start, step, limit } => {
                identifier(start)?;
                step.validate()?;
                bounded_limit(*limit)
            }
            Traverse {
                start,
                step,
                depth,
                limit,
                ..
            } => {
                if *depth == 0 || *depth > b.max_depth {
                    return Err(Error::Invalid("traversal exceeds graph depth bound"));
                }
                identifier(start)?;
                step.validate()?;
                bounded_limit(*limit)
            }
            MatchPattern {
                start,
                steps,
                limit,
            } => {
                if steps.is_empty() || steps.len() > b.max_depth {
                    return Err(Error::Invalid("pattern exceeds graph depth bound"));
                }
                identifier(start)?;
                steps.iter().try_for_each(GraphStep::validate)?;
                bounded_limit(*limit)
            }
            ShortestPath {
                start,
                target,
                step,
            } => {
                identifier(start)?;
                identifier(target)?;
                step.validate()
            }
            CurrentPreferences { customer, .. } => identifier(customer),
            RankEntities {
                candidates,
                filter,
                vector,
                limit,
            } => {
                candidates.validate(historical)?;
                filter.validate()?;
                vector_check(vector)?;
                bounded_limit(*limit)
            }
            RankEdges { ids, vector, limit } => {
                names(ids, 2048)?;
                vector_check(vector)?;
                bounded_limit(*limit)
            }
            VectorExpand {
                candidates,
                vector,
                top_k,
                step,
                limit,
            } => {
                candidates.validate(historical)?;
                vector_check(vector)?;
                bounded_limit(*top_k)?;
                step.validate()?;
                bounded_limit(*limit)
            }
            ProductContext {
                customer,
                candidates,
                constraints,
                ranking,
                limit,
                ..
            } => {
                identifier(customer)?;
                candidates.validate(historical)?;
                constraints.validate()?;
                if let Some(v) = ranking {
                    vector_check(v)?;
                }
                bounded_limit(*limit)
            }
        }
    }
}
