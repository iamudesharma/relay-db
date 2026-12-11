//! Partition-scoped persistent facts and preferences with verified provenance.
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod consolidation;
pub use consolidation::{MemoryConsolidationProgress, MemoryConsolidationStep};
mod diagnostic;
pub use diagnostic::{
    ContextCandidateSource, ContextSourceDiagnostics, MemoryCandidateDiagnostic,
    MemoryDiscoveryDiagnostics, MemoryRecallDiagnostics,
};
mod index;
mod linear;
mod recall;
#[cfg(feature = "native-multimodel")]
pub(crate) use recall::valid_query as validate_recall_query;
mod reviewed_transcript;
pub use reviewed_transcript::ReviewedTranscript;
mod store;

use store::Store;

pub(crate) const NAMESPACE: &str = "\0persistent_memory_v1/";
const MAX_INPUT_BYTES: usize = 12 << 10;
const MAX_STATE_BYTES: usize = 24 << 10;
const MAX_TEXT_BYTES: usize = 4_096;
const MAX_HISTORY: usize = 4;
const MAX_SCAN: u32 = 64;
const MAX_PAGE: u32 = 32;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntelligentContextRanking {
    EvidenceBalanced,
}

#[derive(Clone)]
pub(crate) struct ContextRecallPlan {
    pub graph: Option<Vec<MemoryRevisionRef>>,
    pub structured: bool,
    pub candidates: usize,
    pub adaptive: bool,
    pub ranking: Option<IntelligentContextRanking>,
}

impl ContextRecallPlan {
    fn graph_quota(&self, references: &[MemoryRevisionRef], source_count: usize) -> usize {
        let share = self.candidates.div_ceil(source_count);
        if self.adaptive && source_count > 1 {
            return references.len().min(share);
        }
        share
    }

    fn source_budgets(&self, query: &MemoryRecall) -> Vec<(ContextCandidateSource, usize)> {
        use ContextCandidateSource::*;
        let mut sources: Vec<_> = [
            (Graph, self.graph.is_some()),
            (Semantic, query.embedding.is_some()),
            (Lexical, query.text.is_some()),
            (Structured, self.structured),
        ]
        .into_iter()
        .filter_map(|(source, requested)| requested.then_some((source, 0)))
        .collect();
        let mut count = sources.len();
        let mut available = self.candidates;
        let mut first = 0;
        if self.adaptive
            && count > 1
            && let Some(references) = &self.graph
        {
            let quota = self.graph_quota(references, count);
            sources[0].1 = quota;
            available -= quota;
            count -= 1;
            first = 1;
        }
        for (position, (_, quota)) in sources[first..].iter_mut().enumerate() {
            *quota = available / count + usize::from(position < available % count);
        }
        sources
    }

    pub(crate) fn graph_candidates(&self, query: &MemoryRecall) -> &[MemoryRevisionRef] {
        self.graph.as_ref().map_or(&[], |references| {
            let source_count = 1
                + usize::from(query.text.is_some())
                + usize::from(query.embedding.is_some())
                + usize::from(self.structured);
            let quota = self.graph_quota(references, source_count);
            &references[..references.len().min(quota)]
        })
    }
}

/// Budget for an explicitly requested, isolated embedding artifact build.
pub const EMBEDDING_REINDEX_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryScope {
    #[default]
    Private,
    Shared,
}

/// Restrictions applied by a delegated transport after validating its credential.
/// Tenant and collection authorization still applies to every source lookup.
#[derive(Clone, Copy, Debug, Default)]
pub struct MemoryAuthority {
    pub knowledge: bool,
    pub voice: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryClassification {
    Inferred,
    #[default]
    Explicit,
    Correction,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryPolarity {
    #[default]
    Neutral,
    Positive,
    Negative,
}

/// Optional lifecycle policy alongside the application's existing conflict category.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryLifecycle {
    Episodic,
    Semantic,
    Procedural,
    Working,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemorySource {
    User {
        reference: String,
    },
    Application {
        reference: String,
    },
    Knowledge {
        collection: String,
        source_id: String,
        source_version: u64,
    },
    Conversation {
        fence: SessionFence,
    },
    ReviewedTranscript(Box<ReviewedTranscript>),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryEmbedding {
    pub model: String,
    pub version: String,
    pub values: Vec<f32>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryInput {
    pub category: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<MemoryLifecycle>,
    pub key: String,
    pub text: String,
    pub subject: Option<String>,
    #[serde(default)]
    pub related_entities: Vec<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, Value>,
    #[serde(default)]
    pub classification: MemoryClassification,
    #[serde(default)]
    pub polarity: MemoryPolarity,
    pub valid_from_ms: Option<i64>,
    pub valid_until_ms: Option<i64>,
    pub retention_until_ms: Option<i64>,
    pub embedding: Option<MemoryEmbedding>,
    pub source: MemorySource,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryConversation {
    pub budget_bytes: usize,
    pub query_embedding: Option<Vec<f64>>,
}

/// An existing graph or application reference to an exact memory revision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRevisionRef {
    pub id: String,
    pub version: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryRecall {
    pub text: Option<String>,
    pub embedding: Option<MemoryEmbedding>,
    pub category: Option<String>,
    pub key: Option<String>,
    pub subject: Option<String>,
    pub properties: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identities: Option<Vec<MemoryRevisionRef>>,
    pub valid_at_ms: Option<i64>,
    pub known_at_ms: Option<i64>,
    pub limit: u32,
    pub max_bytes: usize,
    pub max_tokens: usize,
    pub timeout_ms: u64,
    pub voice_fence: Option<SessionFence>,
    pub conversation: Option<MemoryConversation>,
}

impl Default for MemoryRecall {
    fn default() -> Self {
        Self {
            text: None,
            embedding: None,
            category: None,
            key: None,
            subject: None,
            properties: BTreeMap::new(),
            identities: None,
            valid_at_ms: None,
            known_at_ms: None,
            limit: 8,
            max_bytes: 16 << 10,
            max_tokens: 4_096,
            timeout_ms: 250,
            voice_fence: None,
            conversation: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum PersistentMemoryRequest {
    Remember {
        id: String,
        mutation_id: String,
        input: MemoryInput,
    },
    Correct {
        id: String,
        expected_version: u64,
        mutation_id: String,
        input: MemoryInput,
    },
    Supersede {
        id: String,
        expected_version: u64,
        mutation_id: String,
        input: MemoryInput,
    },
    Forget {
        id: String,
        expected_version: u64,
        mutation_id: String,
    },
    Inspect {
        id: String,
    },
    History {
        id: String,
    },
    /// Check a bounded private memory scope for changes without returning its contents.
    DependencyDigest {},
    List {
        after: Option<String>,
        limit: Option<u32>,
        category: Option<String>,
    },
    Recall {
        query: Box<MemoryRecall>,
    },
    PurgeExpired {
        after: Option<String>,
        limit: Option<u32>,
    },
    Reindex {
        after: Option<String>,
    },
    ReindexEmbedding {
        embedding: EmbeddingModel,
    },
}

impl PersistentMemoryRequest {
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Self::Remember { .. }
                | Self::Correct { .. }
                | Self::Supersede { .. }
                | Self::Forget { .. }
                | Self::PurgeExpired { .. }
                | Self::Reindex { .. }
                | Self::ReindexEmbedding { .. }
        )
    }

    fn input(&self) -> Option<&MemoryInput> {
        match self {
            Self::Remember { input, .. }
            | Self::Correct { input, .. }
            | Self::Supersede { input, .. } => Some(input),
            _ => None,
        }
    }

    pub fn requires_knowledge(&self) -> bool {
        self.input()
            .is_some_and(|input| matches!(input.source, MemorySource::Knowledge { .. }))
    }

    pub fn requires_voice(&self) -> bool {
        self.input().is_some_and(|input| {
            matches!(
                input.source,
                MemorySource::Conversation { .. } | MemorySource::ReviewedTranscript(_)
            )
        }) || matches!(
            self,
            Self::Recall { query } if query.conversation.is_some() || query.voice_fence.is_some()
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceVerification {
    Supplied,
    VerifiedKnowledgeVersion,
    VerifiedFinalizedTurn,
    VerifiedReviewedTranscript,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionReason {
    Remembered,
    Corrected,
    Superseded,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EmbeddingModel {
    pub model: String,
    pub version: String,
    pub dimensions: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MemoryRecord {
    pub id: String,
    pub version: u64,
    pub category: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<MemoryLifecycle>,
    pub key: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related_entities: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_model: Option<EmbeddingModel>,
    pub classification: MemoryClassification,
    pub polarity: MemoryPolarity,
    pub valid_from_ms: i64,
    pub valid_until_ms: Option<i64>,
    pub recorded_at_ms: i64,
    pub superseded_at_ms: Option<i64>,
    pub retention_until_ms: Option<i64>,
    pub source: MemorySource,
    pub source_verification: SourceVerification,
    pub revision_reason: RevisionReason,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecallRecord {
    #[serde(flatten)]
    pub record: MemoryRecord,
    pub lexical_matches: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bm25_score: Option<f64>,
    pub similarity: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MemoryConflict {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    pub category: String,
    pub key: String,
    pub preferred_id: String,
    pub competing_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryLexicalPlan {
    None,
    Bm25,
    TokenOverlap,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MemoryContext {
    pub records: Vec<RecallRecord>,
    pub conflicts: Vec<MemoryConflict>,
    pub complete: bool,
    pub valid_at_ms: i64,
    pub known_at_ms: i64,
    pub lexical_plan: MemoryLexicalPlan,
    pub estimated_tokens: usize,
    pub context_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation: Option<crate::VoiceContext>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PersistentMemoryResult {
    Applied {
        id: String,
        version: u64,
    },
    Record {
        record: Option<MemoryRecord>,
    },
    History {
        versions: Vec<MemoryRecord>,
    },
    DependencyDigest {
        digest: Option<String>,
    },
    Page {
        records: Vec<MemoryRecord>,
        next_after: Option<String>,
        complete: bool,
    },
    Context {
        #[serde(flatten)]
        context: MemoryContext,
    },
    Purged {
        count: usize,
        next_after: Option<String>,
        complete: bool,
    },
    Reindexed {
        indexed: usize,
        next_after: Option<String>,
        complete: bool,
    },
}

pub(super) fn public_collection(namespace: &str) -> Option<&str> {
    let (_, rest) = namespace.strip_prefix(NAMESPACE)?.split_once('/')?;
    let (_, collection) = rest.split_once('/')?;
    Some(collection)
}

impl Tenant<'_> {
    pub async fn persistent_memory(
        &self,
        collection: String,
        scope: MemoryScope,
        request: PersistentMemoryRequest,
    ) -> Result<PersistentMemoryResult> {
        self.persistent_memory_with_authority(
            collection,
            scope,
            request,
            MemoryAuthority {
                knowledge: true,
                voice: true,
            },
        )
        .await
    }

    pub async fn persistent_memory_with_authority(
        &self,
        collection: String,
        scope: MemoryScope,
        request: PersistentMemoryRequest,
        authority: MemoryAuthority,
    ) -> Result<PersistentMemoryResult> {
        self.persistent_memory_inner(collection, scope, request, authority, None, None)
            .await
    }

    /// Run the same authenticated recall as the ordinary request and report
    /// bounded local timings plus outcomes for authorized candidate records.
    pub async fn persistent_memory_recall_diagnostic(
        &self,
        collection: String,
        scope: MemoryScope,
        query: MemoryRecall,
    ) -> Result<(MemoryContext, MemoryRecallDiagnostics)> {
        self.diagnostic_recall(collection, scope, query, None).await
    }

    pub(crate) async fn diagnostic_recall(
        &self,
        collection: String,
        scope: MemoryScope,
        query: MemoryRecall,
        plan: Option<ContextRecallPlan>,
    ) -> Result<(MemoryContext, MemoryRecallDiagnostics)> {
        let mut diagnostics = MemoryRecallDiagnostics::default();
        let result = self
            .persistent_memory_inner(
                collection,
                scope,
                PersistentMemoryRequest::Recall {
                    query: Box::new(query),
                },
                MemoryAuthority {
                    knowledge: true,
                    voice: true,
                },
                Some(&mut diagnostics),
                plan,
            )
            .await?;
        let PersistentMemoryResult::Context { context } = result else {
            return Err(Error::Layout(
                "unexpected persistent memory recall result".into(),
            ));
        };
        Ok((context, diagnostics))
    }

    async fn persistent_memory_inner(
        &self,
        collection: String,
        scope: MemoryScope,
        request: PersistentMemoryRequest,
        authority: MemoryAuthority,
        diagnostics: Option<&mut MemoryRecallDiagnostics>,
        plan: Option<ContextRecallPlan>,
    ) -> Result<PersistentMemoryResult> {
        validate_name(&collection)?;
        self.authorize(request.is_write(), Some(&collection))?;
        if matches!(&request, PersistentMemoryRequest::DependencyDigest {})
            && scope != MemoryScope::Private
        {
            return Err(Error::Forbidden);
        }
        if (request.requires_knowledge() && !authority.knowledge)
            || (request.requires_voice() && !authority.voice)
        {
            return Err(Error::Forbidden);
        }
        if scope != MemoryScope::Private
            && request
                .input()
                .is_some_and(|input| matches!(input.source, MemorySource::ReviewedTranscript(_)))
        {
            return Err(Error::Forbidden);
        }
        if encoded_size(&request)? > MAX_INPUT_BYTES {
            return Err(Error::Invalid("persistent memory request exceeds 12 KiB"));
        }
        let label = match &request {
            PersistentMemoryRequest::Recall { .. } => Some(PermitWork::MemoryRecall),
            PersistentMemoryRequest::Inspect { .. } => Some(PermitWork::MemoryInspect),
            PersistentMemoryRequest::DependencyDigest {} => Some(PermitWork::MemoryInspect),
            PersistentMemoryRequest::List { .. } => Some(PermitWork::MemoryList),
            PersistentMemoryRequest::History { .. } => Some(PermitWork::MemoryHistory),
            _ => None,
        };
        let projection = matches!(&request,
            PersistentMemoryRequest::Recall { query }
                if index::allows_maintenance_scan(query)
                    || (linear::full_source_access(self, authority) && index::allows_disk_scan(query))
        )
        .then(|| {
            self.db
                .search_permit(SearchWork::Maintenance, PermitWork::MemoryProjection)
                .ok()
        })
        .flatten()
        .map(Arc::new);
        let foreground = if projection.is_none() {
            label
                .map(|label| self.db.search_permit(SearchWork::Memory, label))
                .transpose()?
        } else {
            None
        };
        let mut store = Store::new(self, &collection, scope, authority);
        store.context_plan = plan;
        let result = crate::worker::measure_permit_workers(
            projection
                .as_deref()
                .or(foreground.as_ref())
                .and_then(TrackedPermit::span),
            store.run(request, diagnostics, projection),
        )
        .await?;
        self.check_live()?;
        Ok(result)
    }
}
