//! Collection-scoped vector, positional text, graph filtering and ranking.
use crate::{
    Distance, Error, GraphCandidates, GraphStep, GraphVectorQuery, ProductConstraints, Result,
    SessionFence, retrieval_text::TextQuery, retrieval_vector::HnswConfig,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod catalog;
mod disk;
pub(crate) mod journal;
mod query;
pub use crate::retrieval_vector::quantized::VectorStorage;
pub(crate) use catalog::{CatalogRead, Registry, handle};
pub(crate) const DEFINITION: &str = "\0retrieval/";
pub(crate) const DEFINITION_ID: &str = "index";
const MAX_INDEX_BYTES: usize = 96 << 20;
const SCRATCH: usize = 2 << 20;
fn capacity() -> usize {
    1024
}
fn bytes() -> usize {
    16 << 20
}
fn window() -> usize {
    32
}
fn k() -> usize {
    10
}
fn weight() -> f64 {
    1.0
}
fn effort() -> usize {
    64
}
fn deadline() -> u64 {
    250
}
fn scan_limit() -> usize {
    16_384
}
fn max_result() -> usize {
    64 << 10
}

pub(crate) fn validity(properties: &Value) -> Result<(Option<i64>, Option<i64>)> {
    let time = |field: &str| {
        properties
            .get(field)
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_i64().ok_or(Error::Invalid(
                    "search validity requires signed integer timestamps",
                ))
            })
            .transpose()
    };
    let start = time("valid_from")?;
    let end = time("valid_until")?;
    if start.zip(end).is_some_and(|(from, until)| until <= from) {
        return Err(Error::Invalid("search validity interval must be nonempty"));
    }
    Ok((start, end))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchSource {
    #[default]
    Nodes,
    Documents,
    Vectors,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchDefinition {
    pub model: String,
    pub model_version: String,
    pub dimensions: usize,
    #[serde(default)]
    pub metric: Distance,
    #[serde(default)]
    pub source: SearchSource,
    #[serde(default = "capacity")]
    pub max_records: usize,
    #[serde(default = "bytes")]
    pub max_index_bytes: usize,
    #[serde(default)]
    pub hnsw: HnswConfig,
    #[serde(default, skip_serializing_if = "VectorStorage::is_resident")]
    pub vector_storage: VectorStorage,
}
impl SearchDefinition {
    pub fn validate(&self) -> Result<()> {
        use crate::native_adapter::models::name;
        name(&self.model)?;
        name(&self.model_version)?;
        if !(1..=1_000_000).contains(&self.max_records)
            || !(64 << 10..=MAX_INDEX_BYTES).contains(&self.max_index_bytes)
        {
            return Err(Error::Invalid("invalid retrieval collection limits"));
        }
        crate::retrieval_vector::HnswIndex::estimated_bytes(
            self.dimensions,
            self.hnsw,
            self.max_records,
        )?;
        if !self.vector_storage.is_resident() && !matches!(self.source, SearchSource::Vectors) {
            return Err(Error::Invalid(
                "disk vector indexes require a vector source",
            ));
        }
        if self.vector_storage.is_ivf() && !matches!(self.metric, Distance::Cosine) {
            return Err(Error::Invalid(
                "indexed disk vectors require cosine distance",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    Exact,
    Hnsw,
    #[default]
    Auto,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fusion {
    #[default]
    Rrf,
    Normalized,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumberRange {
    pub field: String,
    pub min: Option<serde_json::Number>,
    pub max: Option<serde_json::Number>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchFilter {
    pub ids: Option<Vec<String>>,
    pub labels: Vec<String>,
    pub equal: BTreeMap<String, Value>,
    pub exclude: BTreeMap<String, Value>,
    pub ranges: Vec<NumberRange>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Eligibility {
    Neighbors {
        start: String,
        step: GraphStep,
    },
    Products {
        customer: String,
        candidates: GraphCandidates,
        #[serde(default)]
        constraints: ProductConstraints,
    },
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateSource {
    #[default]
    Collection,
    ExplicitIds,
    Graph,
    StructuredIndex,
    MetadataScan,
    Identifier,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanReason {
    #[default]
    Unspecified,
    IdentifierLookup,
    LexicalScoring,
    ExactRequested,
    CompleteRequired,
    RecallRequired,
    SmallCandidateSet,
    SelectiveFilter,
    ExactLowerCost,
    DeadlinePreference,
    ExplicitAnn,
    AnnLowerCost,
    IndexFallback,
    DiskCandidates,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchFallback {
    #[default]
    IndexUnavailable,
    IndexRefreshRequired,
    DiskUnavailable,
    DiskScanBudget,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SearchPlanDetails {
    pub reason: PlanReason,
    pub candidates: CandidateSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback: Option<SearchFallback>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_candidates: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_score_components: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskPlanDetails>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskPlanDetails {
    pub lists_scanned: usize,
    pub lists_total: usize,
    pub rows_scanned: usize,
    pub rows_total: usize,
    pub bytes_read: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<DiskOverlayPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<Box<DiskPlanTiming>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DiskPlanTiming {
    pub directory_ms: f64,
    pub centroid_and_selection_ms: f64,
    pub posting_read_ms: f64,
    pub posting_integrity_ms: f64,
    pub posting_decode_score_and_heap_ms: f64,
    pub overlay_ms: f64,
    pub authoritative_rerank_ms: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskOverlayPlan {
    pub base_watermark: String,
    pub touched_records: usize,
    pub journal_entries: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchQuery {
    pub valid_at: i64,
    pub vector: Option<GraphVectorQuery>,
    pub text: Option<TextQuery>,
    #[serde(default)]
    pub mode: SearchMode,
    /// Require a complete exact ranking under the supplied budgets.
    #[serde(default)]
    pub require_complete: bool,
    /// A vector recall floor disables approximate plans that cannot guarantee it.
    #[serde(default)]
    pub min_recall: Option<f32>,
    #[serde(default)]
    pub fusion: Fusion,
    #[serde(default = "weight")]
    pub vector_weight: f64,
    #[serde(default = "weight")]
    pub text_weight: f64,
    #[serde(default)]
    pub filter: SearchFilter,
    pub eligibility: Option<Eligibility>,
    pub voice_fence: Option<SessionFence>,
    #[serde(default = "k")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
    #[serde(default = "window")]
    pub rank_window: usize,
    #[serde(default = "effort")]
    pub ef: usize,
    /// Maximum inverted lists for a disk IVF query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_probes: Option<usize>,
    #[serde(default = "scan_limit")]
    pub max_scan: usize,
    #[serde(default = "deadline")]
    pub timeout_ms: u64,
    #[serde(default = "max_result")]
    pub max_result_bytes: usize,
    #[serde(default)]
    pub expected_watermark: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum SearchRequest {
    GetVector {
        id: String,
    },
    IndexTurn {
        fence: SessionFence,
        embedding_id: Option<String>,
        valid_from: i64,
        idempotency_key: String,
    },
    Status,
    Rebuild {
        #[serde(default = "build_deadline")]
        timeout_ms: u64,
    },
    Verify,
    Release,
    Query {
        query: Box<SearchQuery>,
    },
}
fn build_deadline() -> u64 {
    60_000
}
impl SearchRequest {
    /// Validated execution budget in milliseconds, including worker admission.
    pub fn timeout(&self) -> Result<u64> {
        match self {
            Self::GetVector { id } => {
                crate::native_adapter::models::name(id)?;
                Ok(250)
            }
            Self::Rebuild { timeout_ms } if (1..=300_000).contains(timeout_ms) => Ok(*timeout_ms),
            Self::Rebuild { .. } => Err(Error::Invalid("invalid index build deadline")),
            Self::Query { query } => {
                query.validate()?;
                Ok(query.timeout_ms)
            }
            Self::Verify => Ok(10_000),
            _ => Ok(250),
        }
    }
    pub(crate) fn maintenance(&self) -> bool {
        matches!(
            self,
            Self::Rebuild { .. } | Self::Release | Self::Verify | Self::IndexTurn { .. }
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchHit {
    pub id: String,
    pub version: i64,
    pub created_at_ms: Option<i64>,
    pub modified_at_ms: Option<i64>,
    pub valid_from: Option<i64>,
    pub valid_until: Option<i64>,
    pub evidence: Option<String>,
    pub embedding_id: Option<String>,
    pub vector_version: Option<i64>,
    pub score: f64,
    pub vector_rank: Option<usize>,
    pub vector_score: Option<f64>,
    pub text_rank: Option<usize>,
    pub text_score: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchState {
    pub definition: SearchDefinition,
    pub source_watermark: String,
    pub indexed_watermark: Option<String>,
    pub ready: bool,
    pub records: usize,
    pub vectors: usize,
    pub retained_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistent_bytes: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VectorRecord {
    pub embedding: crate::Embedding,
    pub properties: Value,
    pub version: i64,
    pub created_at_ms: Option<i64>,
    pub modified_at_ms: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SearchResult {
    Vector {
        tenant_id: String,
        partition_id: String,
        collection: String,
        model: String,
        model_version: String,
        dimensions: usize,
        metric: Distance,
        watermark: String,
        record: Box<VectorRecord>,
    },
    IndexedTurn {
        id: String,
        receipt: crate::CommitReceipt,
    },
    Index {
        state: SearchState,
    },
    Matches {
        hits: Vec<SearchHit>,
        watermark: String,
        plan: String,
        #[serde(default)]
        plan_details: SearchPlanDetails,
        model: String,
        model_version: String,
        dimensions: usize,
        metric: Distance,
        approximate: bool,
        incomplete: bool,
        eligible: usize,
        next_offset: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        graph: Option<Box<crate::GraphData>>,
    },
}
