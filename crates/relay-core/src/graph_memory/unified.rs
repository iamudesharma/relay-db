//! Opt-in composition of authorized, revision-bearing context sources.
use super::{
    IntelligentContext, IntelligentContextQuery, MAX_RESPONSE_BYTES,
    intelligent::PreparedIntelligence,
};
use crate::{
    Error, GraphOverloadReason as Reason, Result, SessionFence, VoiceAction, VoiceContext,
    VoiceResult,
    agent_retention::now_ms,
    database::{Tenant, encoded_size, validate_name},
    durable_jobs::{
        AgentTask, AgentTaskRequest, AgentTaskState, InboxDelivery, JobRequest, JobResponse,
        ToolOutcome, Workflow,
    },
    persistent_memory::{
        MemoryRecall, MemoryRevisionRef, MemoryScope, PersistentMemoryRequest,
        PersistentMemoryResult,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::time::Instant;

#[cfg(feature = "agent-context-checkpoints")]
#[path = "unified/checkpoint.rs"]
mod checkpoint;
#[cfg(feature = "agent-context-checkpoints")]
use crate::durable_jobs::{ContextCheckpoint, ContextCheckpointRequest};
#[cfg(feature = "agent-context-checkpoints")]
pub use checkpoint::{ContextLedgerResult, ContextLedgerSelector};

const MAX_ITEMS: usize = 8;
const MAX_SUMMARY_DEPENDENCIES: usize = 16;
const MAX_TOOL_RESULT_BYTES: usize = 4096;

const fn default_timeout_ms() -> u64 {
    250
}
const fn default_result_bytes() -> usize {
    32 << 10
}
const fn default_context_tokens() -> usize {
    32 << 10
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnifiedAgentContextQuery {
    pub retrieval: Option<IntelligentContextQuery>,
    pub voice: Option<UnifiedVoiceSelector>,
    pub summary: Option<UnifiedDocumentRevision>,
    pub task: Option<UnifiedTaskSelector>,
    #[cfg(feature = "agent-context-checkpoints")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ContextCheckpointRequest>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_result_bytes")]
    pub max_result_bytes: usize,
    #[serde(default = "default_context_tokens")]
    pub max_context_tokens: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnifiedVoiceSelector {
    pub fence: SessionFence,
    pub limit: usize,
    pub budget_bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnifiedDocumentRevision {
    pub collection: String,
    pub id: String,
    pub version: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnifiedTaskSelector {
    pub collection: String,
    pub id: String,
    pub expected_version: Option<i64>,
    pub inbox_limit: Option<u32>,
    #[serde(default)]
    pub tool_results: Vec<UnifiedToolSelector>,
    #[serde(default)]
    pub workflow_status: bool,
    #[cfg(feature = "agent-context-checkpoints")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledger_tools: Vec<ContextLedgerSelector>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnifiedToolSelector {
    pub key: String,
    pub expected_version: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceUnavailable {
    Missing,
    Stale,
    Cancelled,
    #[cfg(feature = "agent-declarative-execution")]
    Expired,
    Unlinked,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UnifiedSource<T> {
    Ready { value: T },
    Incomplete { value: T },
    Unavailable { reason: SourceUnavailable },
}

impl<T> UnifiedSource<T> {
    fn from_value(value: T, complete: bool) -> Self {
        if complete {
            Self::Ready { value }
        } else {
            Self::Incomplete { value }
        }
    }

    fn value(&self) -> Option<&T> {
        match self {
            Self::Ready { value } | Self::Incomplete { value } => Some(value),
            Self::Unavailable { .. } => None,
        }
    }

    fn complete(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SummaryArtifact {
    text: String,
    expires_at_ms: i64,
    sources: Vec<UnifiedDocumentRevision>,
}

struct MemoryConfirmation {
    collection: String,
    scope: MemoryScope,
    recall: MemoryRecall,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UnifiedSummary {
    pub artifact: UnifiedDocumentRevision,
    pub text: String,
    pub sources: Vec<UnifiedDocumentRevision>,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UnifiedToolResult {
    pub key: String,
    pub id: String,
    pub version: i64,
    pub body: Value,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UnifiedWorkflowStatus {
    /// Digest of the visible workflow plan, step states and evidence.
    pub fingerprint: String,
    pub workflow: Workflow,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UnifiedAgentContext {
    pub complete: bool,
    /// Conservative UTF-8 JSON byte estimate across the attached source payloads.
    pub estimated_tokens: usize,
    pub observed_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retrieval: Option<UnifiedSource<IntelligentContext>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice: Option<UnifiedSource<VoiceContext>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<UnifiedSource<UnifiedSummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<UnifiedSource<AgentTask>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inbox: Option<UnifiedSource<Vec<InboxDelivery>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_results: Option<UnifiedSource<Vec<UnifiedToolResult>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow: Option<UnifiedSource<UnifiedWorkflowStatus>>,
    #[cfg(feature = "agent-context-checkpoints")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_ledger: Option<UnifiedSource<Vec<ContextLedgerResult>>>,
    #[cfg(feature = "agent-context-checkpoints")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ContextCheckpoint>,
}

impl UnifiedAgentContextQuery {
    fn validate(&self) -> Result<()> {
        if (self.retrieval.is_none()
            && self.voice.is_none()
            && self.summary.is_none()
            && self.task.is_none())
            || !(1..=1000).contains(&self.timeout_ms)
            || !(1024..=MAX_RESPONSE_BYTES).contains(&self.max_result_bytes)
            || !(256..=MAX_RESPONSE_BYTES).contains(&self.max_context_tokens)
            || encoded_size(self)? > 24 << 10
        {
            return Err(Error::Invalid("invalid unified context source or budget"));
        }
        if self
            .retrieval
            .as_ref()
            .is_some_and(|query| query.recall.conversation.is_some())
        {
            return Err(Error::Invalid(
                "request confirmed turns through the unified voice source",
            ));
        }
        if let Some(voice) = &self.voice {
            if !(1..=MAX_ITEMS).contains(&voice.limit) || !(1..=8192).contains(&voice.budget_bytes)
            {
                return Err(Error::Invalid("invalid unified voice context limit"));
            }
            crate::database::validate_fence(&voice.fence)?;
        }
        if let Some(summary) = &self.summary {
            summary.validate()?;
        }
        if let Some(task) = &self.task {
            validate_name(&task.collection)?;
            validate_name(&task.id)?;
            if task.expected_version.is_some_and(|version| version < 1)
                || task
                    .inbox_limit
                    .is_some_and(|limit| !(1..=MAX_ITEMS as u32).contains(&limit))
                || task.tool_results.len() > MAX_ITEMS
            {
                return Err(Error::Invalid("invalid unified task or inbox limit"));
            }
            let mut keys = std::collections::BTreeSet::new();
            for tool in &task.tool_results {
                validate_name(&tool.key)?;
                if tool.expected_version < 1 || !keys.insert(&tool.key) {
                    return Err(Error::Invalid("invalid or duplicate unified tool revision"));
                }
            }
            #[cfg(feature = "agent-context-checkpoints")]
            checkpoint::validate_ledger_selectors(&task.ledger_tools)?;
        }
        Ok(())
    }
}

impl UnifiedDocumentRevision {
    fn validate(&self) -> Result<()> {
        validate_name(&self.collection)?;
        validate_name(&self.id)?;
        if self.version < 1 {
            return Err(Error::Invalid("invalid context document revision"));
        }
        Ok(())
    }
}

impl Tenant<'_> {
    /// Assemble under one admission permit. The partition's committed event
    /// cursor is revalidated before delivery. Voice has a separate read version.
    pub async fn unified_agent_context(
        &self,
        mut query: UnifiedAgentContextQuery,
    ) -> Result<UnifiedAgentContext> {
        let began = Instant::now();
        self.check_live()?;
        query.validate()?;
        #[cfg(feature = "agent-context-checkpoints")]
        let checkpoint = self.prepare_checkpoint(&mut query)?;
        let retrieval_voice = query
            .retrieval
            .as_ref()
            .and_then(|retrieval| retrieval.recall.voice_fence.clone());
        let memory = query
            .retrieval
            .as_ref()
            .map(|selection| MemoryConfirmation {
                collection: selection.memory_collection.clone(),
                scope: selection.scope,
                recall: MemoryRecall {
                    valid_at_ms: selection.recall.valid_at_ms,
                    known_at_ms: selection.recall.known_at_ms,
                    limit: selection.recall.limit,
                    max_bytes: selection.recall.max_bytes,
                    max_tokens: selection.recall.max_tokens,
                    ..MemoryRecall::default()
                },
            });
        let retrieval = query
            .retrieval
            .take()
            .map(|retrieval| self.prepare_intelligent_context(retrieval, began))
            .transpose()?;
        let deadline = began + Duration::from_millis(query.timeout_ms);
        let reserve_bytes = 4 * query.max_result_bytes
            + 192 * 1024
            + retrieval.as_ref().map_or(0, |source| source.reserve_bytes);
        let work = async {
            let context = self
                .admit_context(
                    deadline,
                    reserve_bytes,
                    Box::pin(self.compose_unified(
                        query,
                        retrieval,
                        memory,
                        retrieval_voice,
                        deadline,
                    )),
                )
                .await?;
            #[cfg(feature = "agent-context-checkpoints")]
            let context = self.attach_durable_checkpoint(context, checkpoint).await?;
            Ok(context)
        };
        #[cfg(feature = "agent-context-checkpoints")]
        {
            crate::request_deadline::with_shorter_request_deadline(deadline, work).await
        }
        #[cfg(not(feature = "agent-context-checkpoints"))]
        if crate::request_deadline::RequestDeadline::current().is_some() {
            work.await
        } else {
            crate::with_request_deadline(deadline.saturating_duration_since(Instant::now()), work)
                .await
        }
    }

    async fn compose_unified(
        &self,
        query: UnifiedAgentContextQuery,
        retrieval: Option<PreparedIntelligence>,
        memory: Option<MemoryConfirmation>,
        retrieval_voice: Option<SessionFence>,
        deadline: Instant,
    ) -> Result<UnifiedAgentContext> {
        let beginning = self.event_head().await?;
        let mut context = UnifiedAgentContext {
            complete: false,
            estimated_tokens: 0,
            observed_at_ms: 0,
            retrieval: None,
            voice: None,
            summary: None,
            task: None,
            inbox: None,
            tool_results: None,
            workflow: None,
            #[cfg(feature = "agent-context-checkpoints")]
            tool_ledger: None,
            #[cfg(feature = "agent-context-checkpoints")]
            checkpoint: None,
        };
        if let Some(task) = &query.task {
            let selected = self.unified_task(task).await?;
            #[cfg(feature = "agent-declarative-execution")]
            if let Some(execution) = selected.value().and_then(|task| task.execution.as_ref()) {
                if query.max_result_bytes > execution.definition.max_context_bytes {
                    return Err(Error::GraphOverload(Reason::ResultBytes));
                }
                if query.max_context_tokens > execution.definition.max_context_tokens {
                    return Err(Error::GraphOverload(Reason::ContextTokens));
                }
            }
            let unavailable = match &selected {
                UnifiedSource::Unavailable { reason } => Some(*reason),
                _ => None,
            };
            if let Some(limit) = task.inbox_limit {
                context.inbox = Some(self.unified_inbox(task, limit, unavailable).await?);
            }
            if !task.tool_results.is_empty() {
                context.tool_results = Some(match selected.value() {
                    Some(checkpoint) => self.unified_tools(task, checkpoint).await?,
                    None => UnifiedSource::Unavailable {
                        reason: unavailable.unwrap_or(SourceUnavailable::Missing),
                    },
                });
            }
            if task.workflow_status {
                context.workflow = Some(match selected.value() {
                    Some(checkpoint) => self.unified_workflow(checkpoint).await?,
                    None => UnifiedSource::Unavailable {
                        reason: unavailable.unwrap_or(SourceUnavailable::Missing),
                    },
                });
            }
            #[cfg(feature = "agent-context-checkpoints")]
            if !task.ledger_tools.is_empty() {
                context.tool_ledger = Some(match selected.value() {
                    Some(checkpoint) => self.context_ledger_tools(task, checkpoint).await?,
                    None => UnifiedSource::Unavailable {
                        reason: unavailable.unwrap_or(SourceUnavailable::Missing),
                    },
                });
            }
            context.task = Some(selected);
        }
        if let Some(summary) = query.summary {
            context.summary = Some(self.unified_summary(summary).await?);
        }
        if let Some(voice) = query.voice {
            context.voice = Some(self.unified_voice(voice).await?);
        }
        if let Some(retrieval) = retrieval {
            let value = retrieval.compose(self, deadline).await?;
            let complete = value.complete;
            context.retrieval = Some(UnifiedSource::from_value(value, complete));
        }
        // Task, inbox and job writes intentionally may not change the public
        // event stream. Compare their authorized views independently.
        if let Some(selector) = &query.task
            && let Some(previous) = &context.task
        {
            let latest = self.unified_task(selector).await?;
            if previous != &latest {
                return Err(Error::ResyncRequired);
            }
            if let Some(limit) = selector.inbox_limit
                && let Some(previous) = &context.inbox
            {
                let unavailable = match &latest {
                    UnifiedSource::Unavailable { reason } => Some(*reason),
                    _ => None,
                };
                if previous != &self.unified_inbox(selector, limit, unavailable).await? {
                    return Err(Error::ResyncRequired);
                }
            }
            if let Some(task) = latest.value()
                && let Some(previous) = &context.workflow
                && previous != &self.unified_workflow(task).await?
            {
                return Err(Error::ResyncRequired);
            }
            #[cfg(feature = "agent-context-checkpoints")]
            if let Some(task) = latest.value()
                && let Some(previous) = &context.tool_ledger
                && previous != &self.context_ledger_tools(selector, task).await?
            {
                return Err(Error::ResyncRequired);
            }
        }
        if let Some(fence) = retrieval_voice
            && self.voice_session(fence.session_id.clone()).await?.fence != fence
        {
            return Err(Error::StaleFence);
        }
        if let Some(voice) = context.voice.as_ref().and_then(UnifiedSource::value) {
            let latest = self.read_voice_context(&voice.fence.session_id, 1).await?;
            if latest.version != voice.version || latest.fence != voice.fence {
                return Err(Error::ResyncRequired);
            }
        }
        if let Some(memory) = memory
            && let Some(retrieved) = context.retrieval.as_ref().and_then(UnifiedSource::value)
        {
            self.confirm_unified_memory(memory, retrieved, deadline)
                .await?;
        }
        if self.event_head().await? != beginning {
            return Err(Error::ResyncRequired);
        }
        context.observed_at_ms = now_ms()?;
        context.check_retention()?;
        context.complete = context
            .retrieval
            .as_ref()
            .is_none_or(UnifiedSource::complete)
            && context.voice.as_ref().is_none_or(UnifiedSource::complete)
            && context.summary.as_ref().is_none_or(UnifiedSource::complete)
            && context.task.as_ref().is_none_or(UnifiedSource::complete)
            && context.inbox.as_ref().is_none_or(UnifiedSource::complete)
            && context
                .tool_results
                .as_ref()
                .is_none_or(UnifiedSource::complete)
            && context
                .workflow
                .as_ref()
                .is_none_or(UnifiedSource::complete);
        // Count the serialized source values, conservatively allowing one token per byte.
        context.estimated_tokens = encoded_size(&(
            &context.retrieval,
            &context.voice,
            &context.summary,
            &context.task,
            &context.inbox,
            &context.tool_results,
            &context.workflow,
        ))?;
        #[cfg(feature = "agent-context-checkpoints")]
        if let Some(ledger) = &context.tool_ledger {
            context.complete &= ledger.complete();
            context.estimated_tokens += encoded_size(ledger)?;
        }
        if context.estimated_tokens > query.max_context_tokens {
            return Err(Error::GraphOverload(Reason::ContextTokens));
        }
        if encoded_size(&context)? > query.max_result_bytes {
            return Err(Error::GraphOverload(Reason::ResultBytes));
        }
        if Instant::now() >= deadline {
            return Err(Error::GraphOverload(Reason::Deadline));
        }
        Ok(context)
    }

    async fn confirm_unified_memory(
        &self,
        mut memory: MemoryConfirmation,
        retrieved: &IntelligentContext,
        deadline: Instant,
    ) -> Result<()> {
        let identities: Vec<_> = retrieved
            .context
            .records
            .iter()
            .map(|item| MemoryRevisionRef {
                id: item.record.id.clone(),
                version: item.record.version,
            })
            .collect();
        if identities.is_empty() {
            return Ok(());
        }
        memory.recall.identities = Some(identities.clone());
        memory.recall.timeout_ms = super::remaining(deadline)?;
        match self
            .persistent_memory(
                memory.collection,
                memory.scope,
                PersistentMemoryRequest::Recall {
                    query: Box::new(memory.recall),
                },
            )
            .await?
        {
            PersistentMemoryResult::Context { context }
                if context.complete
                    && identities.iter().all(|expected| {
                        context.records.iter().any(|record| {
                            record.record.id == expected.id
                                && record.record.version == expected.version
                        })
                    }) =>
            {
                Ok(())
            }
            PersistentMemoryResult::Context { .. } => Err(Error::ResyncRequired),
            _ => Err(Error::Layout(
                "unexpected memory revision confirmation".into(),
            )),
        }
    }

    async fn unified_task(&self, task: &UnifiedTaskSelector) -> Result<UnifiedSource<AgentTask>> {
        let response = Box::pin(self.durable_job(
            task.collection.clone(),
            JobRequest::TaskCheckpoint {
                request: AgentTaskRequest::Inspect {
                    id: task.id.clone(),
                },
            },
        ))
        .await;
        match response {
            Ok(JobResponse::TaskCheckpoint { checkpoint }) => {
                if checkpoint.state == AgentTaskState::Cancelled {
                    return Ok(UnifiedSource::Unavailable {
                        reason: SourceUnavailable::Cancelled,
                    });
                }
                #[cfg(feature = "agent-declarative-execution")]
                if let Some(execution) = &checkpoint.execution
                    && execution.expires_at_ms <= now_ms()?
                {
                    return Ok(UnifiedSource::Unavailable {
                        reason: SourceUnavailable::Expired,
                    });
                }
                if task
                    .expected_version
                    .is_some_and(|version| version != checkpoint.version)
                {
                    Ok(UnifiedSource::Unavailable {
                        reason: SourceUnavailable::Stale,
                    })
                } else {
                    Ok(UnifiedSource::Ready { value: *checkpoint })
                }
            }
            Ok(_) => Err(Error::Layout("unexpected task checkpoint response".into())),
            Err(Error::NotFound) => Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Missing,
            }),
            Err(error) => Err(error),
        }
    }

    async fn unified_tools(
        &self,
        selector: &UnifiedTaskSelector,
        task: &AgentTask,
    ) -> Result<UnifiedSource<Vec<UnifiedToolResult>>> {
        let mut items = Vec::new();
        for selector in &selector.tool_results {
            let Some(tool) = task.tools.get(&selector.key) else {
                continue;
            };
            let version = task
                .context
                .get("tool_result_versions")
                .and_then(|versions| versions.get(&selector.key))
                .and_then(Value::as_i64);
            if tool.outcome != ToolOutcome::Completed || version != Some(selector.expected_version)
            {
                continue;
            }
            let Some(outcome) = self
                .get_versioned(task.collection.clone(), tool.outcome_id.clone())
                .await?
            else {
                continue;
            };
            if outcome.version == selector.expected_version
                && encoded_size(&outcome.document.body)? <= MAX_TOOL_RESULT_BYTES
            {
                items.push(UnifiedToolResult {
                    key: selector.key.clone(),
                    id: outcome.document.id,
                    version: outcome.version,
                    body: outcome.document.body,
                });
            }
        }
        let complete = items.len() == selector.tool_results.len();
        Ok(UnifiedSource::from_value(items, complete))
    }

    async fn unified_inbox(
        &self,
        selector: &UnifiedTaskSelector,
        limit: u32,
        task_unavailable: Option<SourceUnavailable>,
    ) -> Result<UnifiedSource<Vec<InboxDelivery>>> {
        if let Some(reason @ (SourceUnavailable::Cancelled | SourceUnavailable::Stale)) =
            task_unavailable
        {
            return Ok(UnifiedSource::Unavailable { reason });
        }
        let (items, next) = self
            .context_inbox_page(&selector.collection, &selector.id, limit)
            .await?;
        Ok(UnifiedSource::from_value(items, next.is_none()))
    }

    async fn unified_workflow(
        &self,
        task: &AgentTask,
    ) -> Result<UnifiedSource<UnifiedWorkflowStatus>> {
        let Some(id) = &task.workflow_id else {
            return Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Unlinked,
            });
        };
        match Box::pin(self.durable_job(
            task.collection.clone(),
            JobRequest::WorkflowInspect { id: id.clone() },
        ))
        .await
        {
            Ok(JobResponse::Workflow { workflow }) => {
                let mut hash = Sha256::new();
                serde_json::to_writer(&mut hash, &workflow)?;
                Ok(UnifiedSource::Ready {
                    value: UnifiedWorkflowStatus {
                        fingerprint: hex::encode(hash.finalize()),
                        workflow: *workflow,
                    },
                })
            }
            Ok(_) => Err(Error::Layout("unexpected workflow context response".into())),
            Err(Error::NotFound) => Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Missing,
            }),
            Err(error) => Err(error),
        }
    }

    async fn unified_summary(
        &self,
        artifact: UnifiedDocumentRevision,
    ) -> Result<UnifiedSource<UnifiedSummary>> {
        let Some(summary) = self
            .get_versioned(artifact.collection.clone(), artifact.id.clone())
            .await?
        else {
            return Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Missing,
            });
        };
        if summary.version != artifact.version {
            return Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Stale,
            });
        }
        let source: SummaryArtifact = serde_json::from_value(summary.document.body)
            .map_err(|_| Error::Invalid("invalid unified summary artifact"))?;
        if source.sources.is_empty()
            || source.sources.len() > MAX_SUMMARY_DEPENDENCIES
            || source.text.is_empty()
            || source.text.len() > 2048
        {
            return Err(Error::Invalid(
                "invalid unified summary text or dependencies",
            ));
        }
        if source.expires_at_ms <= now_ms()? {
            return Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Stale,
            });
        }
        let mut identities = std::collections::BTreeSet::new();
        for dependency in &source.sources {
            dependency.validate()?;
            if !identities.insert((&dependency.collection, &dependency.id))
                || (dependency.collection == artifact.collection && dependency.id == artifact.id)
            {
                return Err(Error::Invalid(
                    "invalid unified summary dependency identity",
                ));
            }
            if self
                .get_versioned(dependency.collection.clone(), dependency.id.clone())
                .await?
                .is_none_or(|document| document.version != dependency.version)
            {
                return Ok(UnifiedSource::Unavailable {
                    reason: SourceUnavailable::Stale,
                });
            }
        }
        Ok(UnifiedSource::Ready {
            value: UnifiedSummary {
                artifact,
                text: source.text,
                sources: source.sources,
                expires_at_ms: source.expires_at_ms,
            },
        })
    }

    async fn read_voice_context(
        &self,
        session_id: &str,
        budget_bytes: usize,
    ) -> Result<VoiceContext> {
        match self
            .voice_action(VoiceAction::Context {
                session_id: session_id.to_owned(),
                query_embedding: None,
                budget_bytes,
            })
            .await?
        {
            VoiceResult::Context(context) => Ok(context),
            _ => Err(Error::Layout("unexpected recent turns response".into())),
        }
    }

    async fn unified_voice(
        &self,
        selector: UnifiedVoiceSelector,
    ) -> Result<UnifiedSource<VoiceContext>> {
        let mut context = match self
            .read_voice_context(&selector.fence.session_id, selector.budget_bytes)
            .await
        {
            Ok(context) => context,
            Err(Error::NotFound) => {
                return Ok(UnifiedSource::Unavailable {
                    reason: SourceUnavailable::Missing,
                });
            }
            Err(error) => return Err(error),
        };
        if context.fence != selector.fence {
            return Ok(UnifiedSource::Unavailable {
                reason: SourceUnavailable::Stale,
            });
        }
        if context.turns.len() > selector.limit {
            context.turns.drain(..context.turns.len() - selector.limit);
            context.truncated = true;
        }
        for turn in &mut context.turns {
            match self
                .voice_action(VoiceAction::PlaybackRead {
                    fence: turn.fence.clone(),
                })
                .await
            {
                Ok(VoiceResult::Playback(playback)) => turn.heard_text = playback.heard_text,
                // Legacy turns carry a confirmed user transcript but no aligned
                // evidence about which part of the generated assistant text played.
                Err(Error::Invalid("turn has no playback alignment")) => {
                    turn.heard_text.clear();
                    context.truncated = true;
                }
                Err(Error::NotFound) => return Err(Error::ResyncRequired),
                Ok(_) => return Err(Error::Layout("unexpected playback response".into())),
                Err(error) => return Err(error),
            }
        }
        context.included_text_bytes = context
            .turns
            .iter()
            .map(|turn| turn.transcript.len() + turn.heard_text.len())
            .sum();
        let complete = !context.truncated;
        Ok(UnifiedSource::from_value(context, complete))
    }
}

impl UnifiedAgentContext {
    fn check_retention(&self) -> Result<()> {
        #[cfg(feature = "agent-declarative-execution")]
        if self
            .task
            .as_ref()
            .and_then(UnifiedSource::value)
            .and_then(|task| task.execution.as_ref())
            .is_some_and(|execution| execution.expires_at_ms <= self.observed_at_ms)
        {
            return Err(Error::ResyncRequired);
        }
        #[cfg(feature = "agent-context-checkpoints")]
        if self
            .tool_ledger
            .as_ref()
            .and_then(UnifiedSource::value)
            .is_some_and(|tools| {
                tools
                    .iter()
                    .any(|tool| tool.expires_at_ms <= self.observed_at_ms)
            })
        {
            return Err(Error::ResyncRequired);
        }
        let summary_expired = self
            .summary
            .as_ref()
            .and_then(UnifiedSource::value)
            .is_some_and(|summary| summary.expires_at_ms <= self.observed_at_ms);
        let inbox_expired = self
            .inbox
            .as_ref()
            .and_then(UnifiedSource::value)
            .is_some_and(|page| {
                page.iter()
                    .any(|entry| entry.message.expires_at_ms <= self.observed_at_ms)
            });
        let memory_expired = self
            .retrieval
            .as_ref()
            .and_then(UnifiedSource::value)
            .is_some_and(|retrieval| {
                retrieval.context.records.iter().any(|item| {
                    item.record
                        .retention_until_ms
                        .is_some_and(|time| time <= self.observed_at_ms)
                })
            });
        if summary_expired || inbox_expired || memory_expired {
            return Err(Error::ResyncRequired);
        }
        Ok(())
    }
}
