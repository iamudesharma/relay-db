//! Explicit candidate-source composition through one memory read snapshot.
use super::*;
pub use crate::persistent_memory::IntelligentContextRanking;
use crate::persistent_memory::{ContextRecallPlan, ContextSourceDiagnostics, MemoryEmbedding};

const fn candidate_budget() -> usize {
    32
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IntelligentGraphSource {
    pub collection: String,
    pub start: GraphMemoryAnchor,
    pub step: GraphStep,
    pub path_limit: usize,
    #[serde(default)]
    pub limits: GraphLimits,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct IntelligentSources {
    pub graph: Option<IntelligentGraphSource>,
    pub lexical: Option<String>,
    pub semantic: Option<MemoryEmbedding>,
    pub structured: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntelligentContextExecution {
    Fixed,
    Adaptive,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IntelligentContextQuery {
    pub memory_collection: String,
    #[serde(default)]
    pub scope: MemoryScope,
    pub sources: IntelligentSources,
    #[serde(default)]
    pub recall: MemoryRecall,
    #[serde(default = "candidate_budget")]
    pub candidate_budget: usize,
    #[serde(default = "response_budget")]
    pub max_result_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<IntelligentContextExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranking: Option<IntelligentContextRanking>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_tokens: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphContextDiagnostics {
    pub complete: bool,
    pub projection: GraphWork,
    pub confirmation: GraphWork,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IntelligentContextPlan {
    pub mode: IntelligentContextExecution,
    pub storage_reads: usize,
    pub index_hydration_keys: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IntelligentContextTokenBudget {
    pub limit: usize,
    pub estimated_tokens: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IntelligentContext {
    pub complete: bool,
    pub context: MemoryContext,
    pub sources: Vec<ContextSourceDiagnostics>,
    pub links: Vec<GraphMemoryLink>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph: Option<GraphContextDiagnostics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<IntelligentContextPlan>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ranking: Option<IntelligentContextRanking>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<IntelligentContextTokenBudget>,
}

pub(super) struct PreparedIntelligence {
    query: IntelligentContextQuery,
    graph: Option<GraphMemoryQuery>,
    pub(super) deadline: Instant,
    pub(super) reserve_bytes: usize,
}

impl PreparedIntelligence {
    pub(super) async fn compose(
        self,
        tenant: &Tenant<'_>,
        deadline: Instant,
    ) -> Result<IntelligentContext> {
        tenant
            .compose_context(self.query, self.graph, deadline.min(self.deadline))
            .await
    }
}

impl Tenant<'_> {
    /// Compose a bounded union of requested discovery sources. A selected
    /// graph has its own committed views and is reconfirmed before delivery.
    pub async fn intelligent_context(
        &self,
        query: IntelligentContextQuery,
    ) -> Result<IntelligentContext> {
        let prepared = self.prepare_intelligent_context(query, Instant::now())?;
        let deadline = prepared.deadline;
        self.admit_context(
            deadline,
            prepared.reserve_bytes,
            Box::pin(prepared.compose(self, deadline)),
        )
        .await
    }

    pub(super) fn prepare_intelligent_context(
        &self,
        mut query: IntelligentContextQuery,
        began: Instant,
    ) -> Result<PreparedIntelligence> {
        self.authorize(false, Some(&query.memory_collection))?;
        validate_name(&query.memory_collection)?;
        let count = usize::from(query.sources.graph.is_some())
            + usize::from(query.sources.lexical.is_some())
            + usize::from(query.sources.semantic.is_some())
            + usize::from(query.sources.structured);
        if count == 0
            || !(count..=64).contains(&query.candidate_budget)
            || !(512..=MAX_RESPONSE_BYTES).contains(&query.max_result_bytes)
            || query
                .max_context_tokens
                .is_some_and(|max| !(256..=65_536).contains(&max))
            || query.recall.identities.is_some()
            || query.recall.text.is_some()
            || query.recall.embedding.is_some()
        {
            return Err(Error::Invalid("invalid context sources or budgets"));
        }
        if encoded_size(&query)? > 16 << 10 {
            return Err(Error::Invalid("intelligent context request exceeds 16 KiB"));
        }
        query.recall.text = query.sources.lexical.take();
        query.recall.embedding = query.sources.semantic.take();
        validate_recall_query(&query.recall)?;
        let graph = if let Some(graph) = query.sources.graph.take() {
            self.authorize(false, Some(&graph.collection))?;
            validate_name(&graph.collection)?;
            let valid_at = match query.recall.valid_at_ms {
                Some(time) => time,
                None => crate::agent_retention::now_ms()?,
            };
            query.recall.valid_at_ms = Some(valid_at);
            let mut graph = GraphMemoryQuery {
                graph_collection: graph.collection,
                memory_collection: query.memory_collection.clone(),
                scope: query.scope,
                start: graph.start,
                step: graph.step,
                valid_at_ms: valid_at,
                known_at_ms: query.recall.known_at_ms,
                path_limit: graph.path_limit,
                limits: graph.limits,
                recall: query.recall.clone(),
                max_result_bytes: query.max_result_bytes,
            };
            graph.validate()?;
            Some(graph)
        } else {
            None
        };
        let timeout = graph.as_ref().map_or(query.recall.timeout_ms, |graph| {
            graph.limits.timeout_ms.min(query.recall.timeout_ms)
        });
        let result_bytes = query.max_result_bytes;
        let graph_bytes = graph
            .as_ref()
            .map_or(0, |graph| graph.limits.max_result_bytes);
        Ok(PreparedIntelligence {
            query,
            graph,
            deadline: began + Duration::from_millis(timeout),
            reserve_bytes: 4 * (result_bytes + graph_bytes),
        })
    }

    async fn compose_context(
        &self,
        mut query: IntelligentContextQuery,
        graph: Option<GraphMemoryQuery>,
        deadline: Instant,
    ) -> Result<IntelligentContext> {
        let projection = match &graph {
            Some(graph) => Some(self.graph_projection(graph, deadline).await?),
            None => None,
        };
        let plan = ContextRecallPlan {
            graph: projection.as_ref().map(Projection::references),
            structured: query.sources.structured,
            candidates: query.candidate_budget,
            adaptive: query.execution == Some(IntelligentContextExecution::Adaptive),
            ranking: query.ranking,
        };
        let graph_candidates = plan.graph_candidates(&query.recall).to_vec();
        let fence = query.recall.voice_fence.clone();
        query.recall.timeout_ms = query.recall.timeout_ms.min(remaining(deadline)?);
        let (result, aliases) = capture_aliases(Box::pin(self.diagnostic_recall(
            query.memory_collection,
            query.scope,
            query.recall,
            Some(plan),
        )))
        .await;
        let (context, diagnostics) = result?;
        let (links, graph) = if let (Some(graph), Some(projection)) = (graph, projection) {
            let confirmation = self.confirm_graph(&graph, &projection, deadline).await?;
            if let Some(epoch) = diagnostics.context_source_epoch
                && self.event_head().await? != epoch
            {
                return Err(Error::ResyncRequired);
            }
            let links = projection.links.into_iter().filter(|link| {
                graph_candidates.iter().any(|reference| {
                    reference.id == link.memory_id && reference.version == link.memory_version
                })
            });
            (
                retained_links(links.collect(), &context, &aliases),
                Some(GraphContextDiagnostics {
                    complete: projection.complete,
                    projection: projection.work,
                    confirmation,
                }),
            )
        } else {
            (Vec::new(), None)
        };
        if let Some(fence) = fence
            && self.voice_session(fence.session_id.clone()).await?.fence != fence
        {
            return Err(Error::StaleFence);
        }
        let token_budget = if let Some(limit) = query.max_context_tokens {
            // Measure the complete application context, including the links
            // carrying graph evidence. Decline rather than dropping evidence.
            let estimated_tokens = encoded_size(&(&context, &links))?.div_ceil(3);
            if estimated_tokens > limit {
                return Err(Error::GraphOverload(Reason::ContextTokens));
            }
            Some(IntelligentContextTokenBudget {
                limit,
                estimated_tokens,
            })
        } else {
            None
        };
        let reply = IntelligentContext {
            complete: context.complete && graph.as_ref().is_none_or(|report| report.complete),
            context,
            sources: diagnostics.discovery.context_sources,
            links,
            graph,
            execution: query.execution.map(|mode| IntelligentContextPlan {
                mode,
                storage_reads: diagnostics.discovery.storage_reads,
                index_hydration_keys: diagnostics.discovery.hydration_keys,
            }),
            ranking: query.ranking,
            token_budget,
        };
        if encoded_size(&reply)? > query.max_result_bytes {
            return Err(Error::GraphOverload(Reason::ResultBytes));
        }
        Ok(reply)
    }
}
