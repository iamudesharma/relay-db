//! Compose an authorized one-hop graph projection with versioned memory recall.
use super::*;
use crate::{
    GraphData, GraphLimits, GraphOperation, GraphOverloadReason as Reason, GraphQuery, GraphStep,
    GraphWork,
    persistent_memory::{
        MemoryContext, MemoryRecall, MemoryRecord, MemoryRevisionRef, MemoryScope,
        PersistentMemoryRequest, PersistentMemoryResult, validate_recall_query,
    },
};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use tokio::time::Instant;

#[path = "graph_memory/intelligent.rs"]
mod intelligent;
#[cfg(feature = "unified-agent-context")]
#[path = "graph_memory/unified.rs"]
pub mod unified;
pub use intelligent::{
    GraphContextDiagnostics, IntelligentContext, IntelligentContextExecution,
    IntelligentContextPlan, IntelligentContextQuery, IntelligentContextRanking,
    IntelligentContextTokenBudget, IntelligentGraphSource, IntelligentSources,
};

const MAX_PATHS: usize = 32;
const MAX_GRAPH_BYTES: usize = 128 << 10;
const MAX_RESPONSE_BYTES: usize = 128 << 10;

tokio::task_local! {
    static RECALL_ALIASES: RefCell<RecallAliases>;
}

type RecallAliases = Vec<(MemoryRevisionRef, MemoryRevisionRef)>;

async fn capture_aliases<F: std::future::Future>(work: F) -> (F::Output, RecallAliases) {
    RECALL_ALIASES
        .scope(RefCell::new(Vec::new()), async {
            let result = work.await;
            (
                result,
                RECALL_ALIASES.with(|aliases| std::mem::take(&mut *aliases.borrow_mut())),
            )
        })
        .await
}

/// Capture only pairs that ordinary recall has verified and deduplicated.
pub(crate) fn record_recall_alias(alias: &MemoryRecord, representative: &MemoryRecord) {
    let _ = RECALL_ALIASES.try_with(|entries| {
        let identity = |record: &MemoryRecord| MemoryRevisionRef {
            id: record.id.clone(),
            version: record.version,
        };
        entries
            .borrow_mut()
            .push((identity(alias), identity(representative)));
    });
}

const fn response_budget() -> usize {
    96 << 10
}

/// A node ID or an existing canonical alias in the same graph collection.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "by", rename_all = "snake_case", deny_unknown_fields)]
pub enum GraphMemoryAnchor {
    Id {
        id: String,
    },
    Alias {
        namespace: String,
        identifier: String,
    },
}

/// A bounded graph step and memory query within the authenticated partition.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GraphMemoryQuery {
    pub graph_collection: String,
    pub memory_collection: String,
    #[serde(default)]
    pub scope: MemoryScope,
    pub start: GraphMemoryAnchor,
    pub step: GraphStep,
    pub valid_at_ms: i64,
    #[serde(default)]
    pub known_at_ms: Option<i64>,
    pub path_limit: usize,
    #[serde(default)]
    pub limits: GraphLimits,
    #[serde(default)]
    pub recall: MemoryRecall,
    #[serde(default = "response_budget")]
    pub max_result_bytes: usize,
}

/// A versioned graph link supporting one returned memory revision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct GraphMemoryLink {
    pub memory_id: String,
    pub memory_version: u64,
    pub edge_id: String,
    pub edge_version: i64,
    pub relationship: String,
    pub evidence: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_as: Option<MemoryRevisionRef>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphMemoryContext {
    pub complete: bool,
    pub graph_complete: bool,
    pub candidate_revisions: usize,
    pub context: MemoryContext,
    pub links: Vec<GraphMemoryLink>,
    pub graph_work: GraphWork,
    pub confirmation_work: GraphWork,
}

#[derive(Debug, PartialEq, Eq)]
struct GraphWitness {
    anchor: Option<String>,
    paths: Vec<(String, i64, String)>,
}

struct Projection {
    witness: GraphWitness,
    links: Vec<GraphMemoryLink>,
    complete: bool,
    work: GraphWork,
}

impl Projection {
    fn references(&self) -> Vec<MemoryRevisionRef> {
        self.links
            .iter()
            .map(|link| (&link.memory_id, link.memory_version))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|(id, version)| MemoryRevisionRef {
                id: id.clone(),
                version,
            })
            .collect()
    }
}

fn retained_links(
    links: Vec<GraphMemoryLink>,
    context: &MemoryContext,
    aliases: &RecallAliases,
) -> Vec<GraphMemoryLink> {
    links
        .into_iter()
        .filter_map(|mut link| {
            let mut id = link.memory_id.as_str();
            let mut version = link.memory_version;
            for _ in 0..aliases.len() {
                let Some((_, representative)) = aliases
                    .iter()
                    .find(|(alias, _)| alias.id == id && alias.version == version)
                else {
                    break;
                };
                id = &representative.id;
                version = representative.version;
            }
            if !context
                .records
                .iter()
                .any(|row| row.record.id == id && row.record.version == version)
            {
                return None;
            }
            if id != link.memory_id || version != link.memory_version {
                link.retained_as = Some(MemoryRevisionRef {
                    id: id.to_owned(),
                    version,
                });
            }
            Some(link)
        })
        .collect()
}

fn remaining(deadline: Instant) -> Result<u64> {
    let millis = deadline
        .saturating_duration_since(Instant::now())
        .as_millis();
    if millis == 0 {
        return Err(Error::GraphOverload(Reason::Deadline));
    }
    Ok(millis as u64)
}

impl GraphMemoryQuery {
    fn validate(&mut self) -> Result<()> {
        if !(1..=MAX_PATHS).contains(&self.path_limit)
            || !(512..=MAX_RESPONSE_BYTES).contains(&self.max_result_bytes)
            || self.limits.max_result_bytes > MAX_GRAPH_BYTES
        {
            return Err(Error::Invalid("invalid graph memory composition bounds"));
        }
        if self.recall.identities.is_some()
            || self
                .recall
                .valid_at_ms
                .is_some_and(|time| time != self.valid_at_ms)
            || self
                .recall
                .known_at_ms
                .is_some_and(|time| Some(time) != self.known_at_ms)
        {
            return Err(Error::Invalid(
                "graph memory requires one temporal selector",
            ));
        }
        self.recall.valid_at_ms = Some(self.valid_at_ms);
        self.recall.known_at_ms = self.known_at_ms;
        validate_recall_query(&self.recall)?;
        // Validate the step as well as the caller's anchor, even when it resolves
        // to no visible node.
        let start = match &self.start {
            GraphMemoryAnchor::Id { id } => id.clone(),
            GraphMemoryAnchor::Alias {
                namespace,
                identifier,
            } => {
                self.graph_query(
                    GraphOperation::Resolve {
                        namespace: namespace.clone(),
                        identifier: identifier.clone(),
                    },
                    self.limits.timeout_ms,
                )
                .validate()?;
                identifier.clone()
            }
        };
        self.neighbors(start, self.limits.timeout_ms).validate()
    }

    fn graph_query(&self, operation: GraphOperation, timeout: u64) -> GraphQuery {
        let mut limits = self.limits.clone();
        limits.timeout_ms = limits.timeout_ms.min(timeout);
        GraphQuery {
            valid_at: self.valid_at_ms,
            recorded_at: self.known_at_ms,
            limits,
            operation,
        }
    }

    fn neighbors(&self, start: String, timeout: u64) -> GraphQuery {
        self.graph_query(
            GraphOperation::Neighbors {
                start,
                step: self.step.clone(),
                limit: self.path_limit + 1,
            },
            timeout,
        )
    }
}

impl Tenant<'_> {
    /// Use two independently committed read views, with a bounded graph
    /// projection confirmation before returning the assembled context.
    pub async fn graph_memory_context(
        &self,
        mut request: GraphMemoryQuery,
    ) -> Result<GraphMemoryContext> {
        let began = Instant::now();
        for collection in [&request.graph_collection, &request.memory_collection] {
            self.authorize(false, Some(collection))?;
            validate_name(collection)?;
        }
        request.validate()?;
        if encoded_size(&request)? > 16 << 10 {
            return Err(Error::Invalid("graph memory request exceeds 16 KiB"));
        }
        let deadline =
            began + Duration::from_millis(request.limits.timeout_ms.min(request.recall.timeout_ms));
        self.admit_context(
            deadline,
            4 * (request.limits.max_result_bytes + request.max_result_bytes),
            Box::pin(self.assemble_graph_memory(request, deadline)),
        )
        .await
    }

    async fn admit_context<T>(
        &self,
        deadline: Instant,
        reserve_bytes: usize,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let permit = self
            .db
            .context_permit_trace
            .try_acquire(&self.db.knowledge_contexts, PermitWork::ContextGraphMemory)
            .map_err(|_| {
                self.db.search_refusals[4].fetch_add(1, Ordering::Relaxed);
                Error::GraphOverload(Reason::ContextSlots)
            })?;
        let _retained = self
            .reserve_native_request(reserve_bytes)
            .map_err(|e| Reason::RequestReservation.classify(e))?;
        let result = tokio::time::timeout_at(
            deadline,
            crate::worker::measure_permit_workers(permit.span(), work),
        )
        .await
        .map_err(|_| Error::GraphOverload(Reason::Deadline))?;
        self.check_live()?;
        result
    }

    async fn graph_projection(
        &self,
        request: &GraphMemoryQuery,
        deadline: Instant,
    ) -> Result<Projection> {
        let anchor = match &request.start {
            GraphMemoryAnchor::Id { id } => Some(id.clone()),
            GraphMemoryAnchor::Alias {
                namespace,
                identifier,
            } => {
                let resolved = self
                    .graph_query_detailed(
                        request.graph_collection.clone(),
                        request.graph_query(
                            GraphOperation::Resolve {
                                namespace: namespace.clone(),
                                identifier: identifier.clone(),
                            },
                            remaining(deadline)?,
                        ),
                    )
                    .await?;
                let GraphData::Node { node } = resolved.data else {
                    return Err(Error::Layout("unexpected graph anchor result".into()));
                };
                node.map(|row| row.node.id)
            }
        };
        let Some(start) = anchor.as_ref() else {
            return Ok(Projection {
                witness: GraphWitness {
                    anchor,
                    paths: Vec::new(),
                },
                links: Vec::new(),
                complete: true,
                work: GraphWork::default(),
            });
        };
        let result = self
            .graph_query_detailed(
                request.graph_collection.clone(),
                request.neighbors(start.clone(), remaining(deadline)?),
            )
            .await?;
        let GraphData::Paths { paths } = result.data else {
            return Err(Error::Layout("unexpected graph projection result".into()));
        };
        let mut complete = paths.len() <= request.path_limit;
        let mut witness = Vec::with_capacity(paths.len());
        let mut links = Vec::with_capacity(paths.len().min(request.path_limit));
        for (position, path) in paths.into_iter().enumerate() {
            let [_, target] = path.nodes.as_slice() else {
                return Err(Error::Layout("unexpected graph neighbor path".into()));
            };
            let [edge] = path.edges.as_slice() else {
                return Err(Error::Layout("unexpected graph neighbor edge".into()));
            };
            witness.push((edge.edge.id.clone(), edge.version, target.clone()));
            if position == request.path_limit {
                break;
            }
            let Some(version) = edge.properties.get("memory_version") else {
                continue;
            };
            let Some(memory_version) = version.as_u64().filter(|version| *version > 0) else {
                complete = false;
                continue;
            };
            links.push(GraphMemoryLink {
                memory_id: target.clone(),
                memory_version,
                edge_id: edge.edge.id.clone(),
                edge_version: edge.version,
                relationship: edge.edge.relationship.clone(),
                evidence: edge.edge.fact.evidence.clone(),
                retained_as: None,
            });
        }
        Ok(Projection {
            witness: GraphWitness {
                anchor,
                paths: witness,
            },
            links,
            complete,
            work: result.work,
        })
    }

    async fn assemble_graph_memory(
        &self,
        mut request: GraphMemoryQuery,
        deadline: Instant,
    ) -> Result<GraphMemoryContext> {
        let projection = self.graph_projection(&request, deadline).await?;
        let candidates = projection.references();
        let candidate_revisions = candidates.len();
        let fence = request.recall.voice_fence.clone();
        let mut recall = std::mem::take(&mut request.recall);
        recall.identities = Some(candidates);
        recall.timeout_ms = recall.timeout_ms.min(remaining(deadline)?);
        let (memory, aliases) = capture_aliases(Box::pin(self.persistent_memory(
            request.memory_collection.clone(),
            request.scope,
            PersistentMemoryRequest::Recall {
                query: Box::new(recall),
            },
        )))
        .await;
        let PersistentMemoryResult::Context { context } = memory? else {
            return Err(Error::Layout("unexpected graph memory result".into()));
        };
        let confirmation_work = self.confirm_graph(&request, &projection, deadline).await?;
        if let Some(fence) = fence
            && self.voice_session(fence.session_id.clone()).await?.fence != fence
        {
            return Err(Error::StaleFence);
        }
        let links = retained_links(projection.links, &context, &aliases);
        let context = GraphMemoryContext {
            complete: projection.complete && context.complete,
            graph_complete: projection.complete,
            candidate_revisions,
            context,
            links,
            graph_work: projection.work,
            confirmation_work,
        };
        if encoded_size(&context)? > request.max_result_bytes {
            return Err(Error::GraphOverload(Reason::ResultBytes));
        }
        Ok(context)
    }

    async fn confirm_graph(
        &self,
        request: &GraphMemoryQuery,
        projection: &Projection,
        deadline: Instant,
    ) -> Result<GraphWork> {
        #[cfg(test)]
        tests::pause_before_confirmation().await;
        let confirmed = self.graph_projection(request, deadline).await?;
        if projection.witness != confirmed.witness || projection.links != confirmed.links {
            return Err(Error::ResyncRequired);
        }
        Ok(confirmed.work)
    }
}

#[cfg(test)]
#[path = "graph_memory/tests.rs"]
mod tests;
