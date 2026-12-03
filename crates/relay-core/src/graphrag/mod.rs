//! Versioned, collection-scoped knowledge built on existing graph and search storage.
use super::*;
use crate::retrieval::{
    Eligibility, Fusion, SearchDefinition, SearchFilter, SearchHit, SearchMode,
};
use crate::retrieval_text::TextQuery;
use crate::{GraphPath, GraphVectorQuery, NodeFilter};
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod context;
mod ingest;

pub(crate) const METADATA: &str = "\0knowledge/";
const CHUNK_LABEL: &str = "KnowledgeChunk";
const ENTITY_LABEL: &str = "KnowledgeEntity";
const MAX_PARTS: u8 = 6;
const MAX_TEXT_BYTES: usize = 4096;
const MAX_OWNED_MUTATIONS: usize = 12;
const MAX_STAGE_BYTES: usize = 28 << 10;
const MAX_REQUEST_BYTES: usize = 64 << 10;
const HISTORY: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelRevision {
    pub model: String,
    pub version: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimClass {
    #[default]
    Explicit,
    Inferred,
    Correction,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposedRelationship {
    pub from: String,
    pub to: String,
    pub relationship: String,
    pub valid_from: i64,
    pub valid_until: Option<i64>,
    #[serde(default)]
    pub classification: ClaimClass,
    #[serde(default)]
    pub properties: BTreeMap<String, Value>,
    pub confidence: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkInput {
    pub text: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, Value>,
    #[serde(default)]
    pub identifiers: Vec<String>,
    pub embedding: Option<Vec<f32>>,
    #[serde(default)]
    pub entities: Vec<String>,
    #[serde(default)]
    pub relationships: Vec<ProposedRelationship>,
    pub summary: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeginIngestion {
    pub source_id: String,
    pub version: u64,
    pub job_id: String,
    pub parts: u8,
    pub title: Option<String>,
    pub locator: Option<String>,
    pub extractor: Option<ModelRevision>,
    pub embedder: Option<ModelRevision>,
    #[serde(default)]
    pub valid_from: i64,
    pub valid_until: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum GraphRagRequest {
    Configure {
        definition: SearchDefinition,
    },
    Begin(BeginIngestion),
    Stage {
        source_id: String,
        job_id: String,
        part: u8,
        data: Box<ChunkInput>,
    },
    Publish {
        source_id: String,
        job_id: String,
    },
    Status {
        source_id: String,
    },
    Cancel {
        source_id: String,
        job_id: String,
    },
    Delete {
        source_id: String,
        version: u64,
    },
    Context {
        query: Box<ContextQuery>,
    },
}
impl GraphRagRequest {
    pub fn is_write(&self) -> bool {
        !matches!(self, Self::Status { .. } | Self::Context { .. })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GraphRagResult {
    Configured { source_watermark: String },
    Source { state: Box<SourceState> },
    Context(Box<EvidenceContext>),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceState {
    pub source_id: String,
    pub last_version: u64,
    pub published: Option<PublishedSource>,
    pub job: Option<JobProgress>,
    pub history: Vec<PastVersion>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobProgress {
    pub job_id: String,
    pub version: u64,
    pub parts: u8,
    pub received: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedSource {
    pub source_id: String,
    pub version: u64,
    pub title: Option<String>,
    pub locator: Option<String>,
    pub job_id: String,
    pub valid_from: i64,
    pub valid_until: Option<i64>,
    pub extractor: Option<ModelRevision>,
    pub embedding_model: Option<ModelRevision>,
    pub chunk_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PastVersionState {
    Superseded,
    Deleted,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PastVersion {
    pub version: u64,
    pub job_id: String,
    pub state: PastVersionState,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ContextLimits {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_tokens: usize,
    pub timeout_ms: u64,
}
impl Default for ContextLimits {
    fn default() -> Self {
        Self {
            max_records: 8,
            max_bytes: 32 << 10,
            max_tokens: 4096,
            timeout_ms: 250,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphExpansion {
    pub entities: Vec<String>,
    pub depth: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetrievalMode {
    Identifier {
        id: String,
    },
    Structured {
        #[serde(default)]
        filter: NodeFilter,
    },
    Lexical {
        text: TextQuery,
        #[serde(default)]
        filter: SearchFilter,
    },
    Vector {
        vector: GraphVectorQuery,
        #[serde(default)]
        filter: SearchFilter,
        #[serde(default)]
        mode_hint: SearchMode,
    },
    Hybrid {
        text: TextQuery,
        vector: GraphVectorQuery,
        #[serde(default)]
        filter: SearchFilter,
        #[serde(default)]
        mode_hint: SearchMode,
        #[serde(default)]
        fusion: Fusion,
    },
    Graph {
        entities: Vec<String>,
        depth: usize,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConversationInput {
    pub budget_bytes: usize,
    pub query_embedding: Option<Vec<f64>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextQuery {
    pub valid_at: i64,
    pub retrieval: RetrievalMode,
    #[serde(default)]
    pub limits: ContextLimits,
    pub expansion: Option<GraphExpansion>,
    pub eligibility: Option<Eligibility>,
    pub voice_fence: Option<SessionFence>,
    pub conversation: Option<ConversationInput>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EvidenceQuote {
    pub source_id: String,
    pub version: u64,
    pub title: Option<String>,
    pub locator: Option<String>,
    pub chunk_id: String,
    pub part: u8,
    pub quote: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub record: BTreeMap<String, Value>,
    pub derived_summary: Option<String>,
    pub valid_from: i64,
    pub valid_until: Option<i64>,
    pub extractor: Option<ModelRevision>,
    pub embedding_model: Option<ModelRevision>,
    pub ranking: Option<SearchHit>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Conflict {
    pub from: String,
    pub to: String,
    pub relationship: String,
    pub evidence: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EvidenceContext {
    pub plan: String,
    pub plan_details: Option<crate::retrieval::SearchPlanDetails>,
    pub eligible: Option<usize>,
    pub watermark: String,
    pub complete: bool,
    pub approximate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reranker: Option<ModelRevision>,
    pub estimated_tokens: usize,
    pub evidence: Vec<EvidenceQuote>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<crate::VoiceContext>,
    pub paths: Vec<GraphPath>,
    pub conflicts: Vec<Conflict>,
    pub constraints: Option<Eligibility>,
    pub limitations: Vec<String>,
}

/// Optional application hook. Provider implementations can be local or remote.
/// Caller-owned provider credentials and network calls stay outside storage.
pub trait KnowledgeProvider {
    fn revision(&self) -> ModelRevision;
    fn prepare(&self, text: String)
    -> impl std::future::Future<Output = Result<ChunkInput>> + Send;
}

/// Optional application hook for reranking authorized evidence outside storage.
pub trait KnowledgeReranker {
    fn revision(&self) -> ModelRevision;
    fn order(
        &self,
        evidence: &[EvidenceQuote],
    ) -> impl std::future::Future<Output = Result<Vec<String>>> + Send;
}

/// Deterministic UTF-8 splitting at character boundaries, with explicit size limits.
/// All chunks concatenate to the original bytes.
pub fn split_text(text: &str, max_bytes: usize) -> Result<Vec<&str>> {
    if !(4..=MAX_TEXT_BYTES).contains(&max_bytes) {
        return Err(Error::Invalid("invalid document chunk size"));
    }
    let mut chunks = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        if chunks.len() == usize::from(MAX_PARTS) {
            return Err(Error::Invalid("source exceeds the per-job chunk limit"));
        }
        let mut end = rest.len().min(max_bytes);
        while !rest.is_char_boundary(end) {
            end -= 1;
        }
        let (chunk, tail) = rest.split_at(end);
        chunks.push(chunk);
        rest = tail;
    }
    if chunks.is_empty() {
        return Err(Error::Invalid("source text must not be empty"));
    }
    Ok(chunks)
}

fn identity(kind: &str, parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"relaydb:knowledge:v1\0");
    digest.update(kind.as_bytes());
    for part in parts {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    format!(
        "{MANAGED_KNOWLEDGE_PREFIX}{kind}.{}",
        hex::encode(digest.finalize())
    )
}

fn validate_interval(from: i64, until: Option<i64>) -> Result<()> {
    if until.is_some_and(|end| end <= from) {
        return Err(Error::Invalid(
            "knowledge validity interval must be nonempty",
        ));
    }
    Ok(())
}

fn validate_text(text: &str, max: usize) -> Result<()> {
    if text.trim().is_empty() || text.contains('\0') || text.len() > max {
        return Err(Error::Invalid("invalid bounded knowledge text"));
    }
    Ok(())
}

impl Tenant<'_> {
    pub async fn graphrag(
        &self,
        collection: String,
        request: GraphRagRequest,
    ) -> Result<GraphRagResult> {
        self.authorize(request.is_write(), Some(&collection))?;
        validate_name(&collection)?;
        if encoded_size(&request)? > MAX_REQUEST_BYTES {
            return Err(Error::Invalid("knowledge request exceeds 64 KiB"));
        }
        let output = match request {
            GraphRagRequest::Context { query } => context::run(self, &collection, *query)
                .await
                .map(|context| GraphRagResult::Context(Box::new(context))),
            other => ingest::run(self, &collection, other).await,
        }?;
        self.check_live()?;
        Ok(output)
    }

    /// Reorder the same authorized evidence IDs and keep its underlying scores and citations.
    pub async fn rerank_knowledge(
        &self,
        collection: String,
        query: ContextQuery,
        reranker: &impl KnowledgeReranker,
    ) -> Result<EvidenceContext> {
        let fence = query.voice_fence.clone();
        let limits = query.limits.clone();
        let GraphRagResult::Context(context) = self
            .graphrag(
                collection.clone(),
                GraphRagRequest::Context {
                    query: Box::new(query),
                },
            )
            .await?
        else {
            return Err(Error::Layout("unexpected knowledge context".into()));
        };
        let mut context = *context;
        if context.evidence.is_empty() {
            return Ok(context);
        }
        let revision = reranker.revision();
        validate_name(&revision.model)?;
        validate_name(&revision.version)?;
        let _permit = self
            .db
            .knowledge_prepares
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let mut voice = match fence {
            Some(fence) => Some(self.voice_cancellation(fence).await?),
            None => None,
        };
        let work = async {
            let order =
                tokio::time::timeout(Duration::from_secs(30), reranker.order(&context.evidence))
                    .await
                    .map_err(|_| Error::Overloaded)??;
            if order.len() != context.evidence.len() {
                return Err(Error::Invalid("reranker did not preserve the evidence set"));
            }
            let mut original: BTreeMap<_, _> = std::mem::take(&mut context.evidence)
                .into_iter()
                .map(|quote| (quote.chunk_id.clone(), quote))
                .collect();
            for id in order {
                context
                    .evidence
                    .push(original.remove(&id).ok_or(Error::Invalid(
                        "reranker returned an unknown or duplicate evidence ID",
                    ))?);
            }
            context.reranker = Some(revision);
            if !context::fits(&mut context, &limits)? {
                return Err(Error::Overloaded);
            }
            let store = ingest::Store::new(self, &collection);
            let watermark = store.watermark().await?.source_watermark;
            crate::PermitTiming::record_knowledge(|| {
                crate::permit_timing::KnowledgeTraceEvent::RerankFinal {
                    watermark: watermark.clone(),
                }
            });
            if watermark != context.watermark {
                return Err(Error::ResyncRequired);
            }
            self.check_live()?;
            Ok(context)
        };
        if let Some(signal) = voice.as_mut() {
            let output = signal.run(work).await.ok_or(Error::StaleFence)??;
            if signal.is_cancelled() {
                return Err(Error::StaleFence);
            }
            Ok(output)
        } else {
            work.await
        }
    }

    /// Run optional extraction outside any transaction and record the prepared
    /// chunk only if the caller's currently pending job declares this provider.
    pub async fn prepare_knowledge_chunk(
        &self,
        collection: String,
        source_id: String,
        job_id: String,
        part: u8,
        text: String,
        provider: &impl KnowledgeProvider,
    ) -> Result<GraphRagResult> {
        self.authorize(true, Some(&collection))?;
        validate_name(&collection)?;
        super::validate_name(&source_id)?;
        super::validate_name(&job_id)?;
        validate_text(&text, MAX_TEXT_BYTES)?;
        let store = ingest::Store::new(self, &collection);
        if store.job(&source_id, &job_id).await?.extractor.as_ref() != Some(&provider.revision()) {
            return Err(Error::Invalid(
                "knowledge extraction provider differs from the job",
            ));
        }
        let _permit = self
            .db
            .knowledge_prepares
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let mut payload =
            tokio::time::timeout(Duration::from_secs(30), provider.prepare(text.clone()))
                .await
                .map_err(|_| Error::Overloaded)??;
        // The caller supplies the source text that quotations must reproduce.
        payload.text = text;
        for relation in &mut payload.relationships {
            relation.classification = ClaimClass::Inferred;
        }
        self.graphrag(
            collection,
            GraphRagRequest::Stage {
                source_id,
                job_id,
                part,
                data: Box::new(payload),
            },
        )
        .await
    }
}

/// Managed graph IDs can be read through ordinary graph queries. Changes to
/// them must pass through the ownership and version checks in this module.
pub(crate) fn reject_managed_ids(op: &crate::ModelMutation) -> Result<()> {
    use crate::ModelMutation::*;
    let managed = |id: &str| id.starts_with(MANAGED_KNOWLEDGE_PREFIX);
    let node = |n: &crate::Node| {
        managed(&n.id) || n.properties["embedding_id"].as_str().is_some_and(managed)
    };
    let edge = |e: &crate::Edge| managed(&e.id) || managed(&e.from) || managed(&e.to);
    let invalid = match op {
        CreateNode(n) | UpdateNode(n) | PutNode { node: n, .. } => node(n),
        CreateEdge(e) | UpdateEdge(e) => edge(e),
        PutEdge {
            edge: e,
            properties,
            ..
        } => edge(e) || properties["embedding_id"].as_str().is_some_and(managed),
        UpsertVector(v) | PutVector { embedding: v, .. } => managed(&v.id),
        DeleteNode(id) | DeleteEdge(id) | DeleteVector(id) | UnmergeEntity(id) => managed(id),
        BindAlias { node_id, .. } => managed(node_id),
        MergeEntity { source, target, .. } => managed(source) || managed(target),
        _ => false,
    };
    if invalid {
        Err(Error::Invalid(
            "managed knowledge IDs require a GraphRAG operation",
        ))
    } else {
        Ok(())
    }
}
