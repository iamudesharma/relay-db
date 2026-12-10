use super::*;
use crate::durable_jobs::{ContextReferences, ToolExecutionRequest, ToolExecutionState};
use serde_json::json;
use std::collections::BTreeSet;

const CHECKPOINT_RESPONSE_ALLOWANCE: usize = 384;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContextLedgerSelector {
    pub id: String,
    pub revision: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ContextLedgerResult {
    pub id: String,
    pub revision: i64,
    pub result_id: String,
    pub operation: String,
    pub attempt: u8,
    pub result: Value,
    pub expires_at_ms: i64,
}

pub(super) fn validate_ledger_selectors(selectors: &[ContextLedgerSelector]) -> Result<()> {
    if selectors.len() > MAX_ITEMS {
        return Err(Error::Invalid("invalid ledger result limit"));
    }
    let mut ids = BTreeSet::new();
    for selector in selectors {
        validate_name(&selector.id)?;
        if selector.revision < 1 || !ids.insert(&selector.id) {
            return Err(Error::Invalid(
                "invalid or duplicate ledger result revision",
            ));
        }
    }
    Ok(())
}

pub(super) struct PreparedCheckpoint {
    request: ContextCheckpointRequest,
    selector_digest: String,
    collection: String,
    task_id: String,
    task_version: i64,
    max_result_bytes: usize,
    max_context_tokens: usize,
    timeout_ms: u64,
}

impl Tenant<'_> {
    pub(super) fn prepare_checkpoint(
        &self,
        query: &mut UnifiedAgentContextQuery,
    ) -> Result<Option<PreparedCheckpoint>> {
        let Some(request) = query.checkpoint.take() else {
            return Ok(None);
        };
        if query
            .retrieval
            .as_ref()
            .is_some_and(|retrieval| retrieval.recall.known_at_ms.is_some())
        {
            return Err(Error::Invalid(
                "durable context checkpoints require current memory knowledge",
            ));
        }
        let task = query
            .task
            .as_ref()
            .ok_or(Error::Invalid("a context checkpoint requires a task"))?;
        let task_version = task.expected_version.ok_or(Error::Invalid(
            "a context checkpoint requires an exact task revision",
        ))?;
        self.authorize(
            matches!(request, ContextCheckpointRequest::Save { .. }),
            Some(&task.collection),
        )?;
        if self.grant.agent_id.is_none() {
            return Err(Error::Forbidden);
        }
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, query)?;
        Ok(Some(PreparedCheckpoint {
            request,
            selector_digest: hex::encode(hash.finalize()),
            collection: task.collection.clone(),
            task_id: task.id.clone(),
            task_version,
            max_result_bytes: query.max_result_bytes,
            max_context_tokens: query.max_context_tokens,
            timeout_ms: query.timeout_ms,
        }))
    }

    pub(super) async fn attach_durable_checkpoint(
        &self,
        mut context: UnifiedAgentContext,
        checkpoint: Option<PreparedCheckpoint>,
    ) -> Result<UnifiedAgentContext> {
        let Some(prepared) = checkpoint else {
            return Ok(context);
        };
        let task = context.task.as_ref().and_then(UnifiedSource::value);
        if !context.complete
            || !task.is_some_and(|task| {
                task.state == AgentTaskState::Active && task.version == prepared.task_version
            })
        {
            return Err(Error::ResyncRequired);
        }
        if encoded_size(&context)?.saturating_add(CHECKPOINT_RESPONSE_ALLOWANCE)
            > prepared.max_result_bytes
        {
            return Err(Error::GraphOverload(Reason::ResultBytes));
        }
        let mut manifest = context.reference_manifest();
        manifest["budgets"] = json!({
            "max_result_bytes": prepared.max_result_bytes,
            "max_context_tokens": prepared.max_context_tokens,
            "timeout_ms": prepared.timeout_ms,
        });
        let references = ContextReferences {
            selector_digest: prepared.selector_digest,
            references: manifest,
            source_expiry: context.earliest_source_expiry(),
        };
        context.checkpoint = Some(
            self.durable_context_checkpoint(
                &prepared.collection,
                &prepared.task_id,
                prepared.task_version,
                prepared.request,
                references,
            )
            .await?,
        );
        Ok(context)
    }

    pub(super) async fn context_ledger_tools(
        &self,
        selector: &UnifiedTaskSelector,
        task: &AgentTask,
    ) -> Result<UnifiedSource<Vec<ContextLedgerResult>>> {
        let mut results = Vec::new();
        for reference in &selector.ledger_tools {
            let response = Box::pin(self.durable_job(
                task.collection.clone(),
                JobRequest::ToolExecution {
                    request: ToolExecutionRequest::Inspect {
                        id: reference.id.clone(),
                    },
                },
            ))
            .await;
            let call = match response {
                Ok(JobResponse::ToolExecution { response }) => response
                    .call
                    .ok_or_else(|| Error::Layout("unexpected policy response".into()))?,
                Ok(_) => return Err(Error::Layout("unexpected tool execution response".into())),
                Err(Error::NotFound | Error::VersionConflict) => continue,
                Err(error) => return Err(error),
            };
            let current = call.task_version == task.version;
            #[cfg(feature = "agent-declarative-execution")]
            let current = current
                || task
                    .execution
                    .as_ref()
                    .is_some_and(|execution| execution.has_receipt(&call.id, call.revision));
            if call.task_id != task.id
                || !current
                || call.agent_id != task.owner_agent_id
                || call.revision != reference.revision
                || call.state != ToolExecutionState::Completed
            {
                continue;
            }
            let (Some(result_id), Some(result)) = (call.result_id, call.result) else {
                return Err(Error::Layout(
                    "completed tool execution has no result".into(),
                ));
            };
            results.push(ContextLedgerResult {
                id: call.id,
                revision: call.revision,
                result_id,
                operation: call.operation,
                attempt: call.attempt,
                result,
                expires_at_ms: call.expires_at_ms,
            });
        }
        let complete = results.len() == selector.ledger_tools.len();
        Ok(UnifiedSource::from_value(results, complete))
    }
}

impl UnifiedAgentContext {
    fn reference_manifest(&self) -> Value {
        let memory = self.retrieval.as_ref().and_then(UnifiedSource::value);
        let summaries = self.summary.as_ref().and_then(UnifiedSource::value);
        let tools = self.tool_results.as_ref().and_then(UnifiedSource::value);
        let ledger = self.tool_ledger.as_ref().and_then(UnifiedSource::value);
        let inbox = self.inbox.as_ref().and_then(UnifiedSource::value);
        let workflow = self.workflow.as_ref().and_then(UnifiedSource::value);
        let voice = self.voice.as_ref().and_then(UnifiedSource::value);
        let manifest = json!({
            "memory": memory.map(|value| value.context.records.iter()
                .map(|item| (&item.record.id, item.record.version, item.record.source_verification)).collect::<Vec<_>>()),
            "graph": memory.map(|value| value.links.iter().map(|link| (
                &link.edge_id, link.edge_version, &link.memory_id, link.memory_version, &link.retained_as,
            )).collect::<Vec<_>>()),
            "voice": voice.map(|value| (&value.fence, value.version)),
            "summary": summaries.map(|value| (&value.artifact, &value.sources, value.expires_at_ms)),
            "task": self.task.as_ref().and_then(UnifiedSource::value).map(|task| (&task.id, task.version)),
            "tools": tools.map(|value| value.iter().map(|tool| (&tool.key, &tool.id, tool.version)).collect::<Vec<_>>()),
            "tool_ledger": ledger.map(|value| value.iter().map(|tool| (&tool.id, tool.revision, &tool.result_id)).collect::<Vec<_>>()),
            "inbox": inbox.map(|value| value.iter().map(|item| (&item.message.id, item.revision, item.message.expires_at_ms)).collect::<Vec<_>>()),
            "workflow": workflow.map(|value| (&value.workflow.id, &value.fingerprint)),
        });
        #[cfg(feature = "agent-declarative-execution")]
        let manifest = {
            let mut manifest = manifest;
            if let Some(reservation) = self
                .task
                .as_ref()
                .and_then(UnifiedSource::value)
                .and_then(|task| task.execution.as_ref())
                .and_then(|execution| execution.reserved_call_id.as_ref())
            {
                manifest["declared_reservation"] = json!(reservation);
            }
            manifest
        };
        manifest
    }

    fn earliest_source_expiry(&self) -> Option<i64> {
        let memory = self
            .retrieval
            .as_ref()
            .and_then(UnifiedSource::value)
            .into_iter()
            .flat_map(|value| {
                value
                    .context
                    .records
                    .iter()
                    .filter_map(|item| item.record.retention_until_ms)
            });
        let inbox = self
            .inbox
            .as_ref()
            .and_then(UnifiedSource::value)
            .into_iter()
            .flat_map(|value| value.iter().map(|item| item.message.expires_at_ms));
        let ledger = self
            .tool_ledger
            .as_ref()
            .and_then(UnifiedSource::value)
            .into_iter()
            .flat_map(|value| value.iter().map(|item| item.expires_at_ms));
        let summary = self
            .summary
            .as_ref()
            .and_then(UnifiedSource::value)
            .map(|summary| summary.expires_at_ms);
        let expiry = memory.chain(inbox).chain(ledger).chain(summary).min();
        #[cfg(feature = "agent-declarative-execution")]
        let expiry = expiry
            .into_iter()
            .chain(
                self.task
                    .as_ref()
                    .and_then(UnifiedSource::value)
                    .and_then(|task| task.execution.as_ref())
                    .map(|execution| execution.expires_at_ms),
            )
            .min();
        expiry
    }
}
