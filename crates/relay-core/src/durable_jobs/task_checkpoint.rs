//! Private, partition-local application checkpoints backed by the job store.
use super::*;
use std::collections::BTreeMap;

pub(super) const RECORDS: &str = "task-checkpoints";
const QUOTAS: &str = "task-checkpoint-quotas";
const FORMAT: u8 = 1;
#[cfg(feature = "agent-declarative-execution")]
const DECLARED_FORMAT: u8 = 2;
const MAX_TASKS: u32 = 1024;
const MAX_CONTEXT: usize = 2048;
const MAX_TOOLS: usize = 8;
pub(super) const MAX_TASK_REQUEST: usize = 8 * 1024;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct AgentTaskCapabilities {
    pub experimental: bool,
    pub format_version: u8,
    pub max_retained_per_collection: u32,
    pub max_context_bytes: usize,
    pub max_tool_references: usize,
    pub max_request_bytes: usize,
}

pub(super) fn capabilities() -> AgentTaskCapabilities {
    AgentTaskCapabilities {
        experimental: true,
        format_version: FORMAT,
        max_retained_per_collection: MAX_TASKS,
        max_context_bytes: MAX_CONTEXT,
        max_tool_references: MAX_TOOLS,
        max_request_bytes: MAX_TASK_REQUEST,
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentTaskState {
    Active,
    Completed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutcome {
    Completed,
    Rejected,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ToolReference {
    pub key: String,
    /// Identifier of an application outcome in the same collection.
    pub outcome_id: String,
    pub outcome: ToolOutcome,
}

type Context = serde_json::Map<String, Value>;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AgentTask {
    pub format_version: u8,
    pub id: String,
    pub tenant_id: String,
    pub partition_id: String,
    pub collection: String,
    pub owner_agent_id: String,
    pub pending_agent_id: Option<String>,
    pub workflow_id: Option<String>,
    pub state: AgentTaskState,
    pub version: i64,
    pub context: Context,
    pub tools: BTreeMap<String, ToolReference>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[cfg(feature = "agent-declarative-execution")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<DeclaredExecution>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentTaskAction {
    Save {
        context: Context,
        #[serde(default)]
        tools: Vec<ToolReference>,
    },
    Complete,
    Cancel,
    #[cfg(feature = "agent-declarative-execution")]
    AdvanceDeclared {
        evidence: DeclaredStepEvidence,
    },
    Offer {
        agent_id: String,
    },
    Accept,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentTaskRequest {
    Start {
        idempotency_key: String,
        workflow_id: Option<String>,
        context: Context,
    },
    #[cfg(feature = "agent-declarative-execution")]
    StartDeclared {
        idempotency_key: String,
        workflow_id: Option<String>,
        context: Context,
        definition: DeclaredTaskDefinition,
    },
    Inspect {
        id: String,
    },
    Transition {
        id: String,
        expected_version: i64,
        operation_key: String,
        action: AgentTaskAction,
    },
}

impl AgentTaskRequest {
    pub(super) fn is_write(&self) -> bool {
        !matches!(self, Self::Inspect { .. })
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct StoredTask {
    pub(super) task: AgentTask,
    start_fingerprint: String,
    last_transition: Option<TaskReceipt>,
}

#[derive(Deserialize, Serialize)]
struct TaskReceipt {
    key: String,
    fingerprint: String,
}

#[derive(Default, Deserialize, Serialize)]
struct TaskQuota {
    retained: u32,
}

fn check_context(context: &Context) -> Result<()> {
    if encoded_size(context)? > MAX_CONTEXT {
        return Err(Error::Invalid("agent task context exceeds 2 KiB"));
    }
    Ok(())
}

impl Store<'_, '_> {
    pub(super) async fn task_checkpoint(
        &self,
        request: AgentTaskRequest,
        now: i64,
    ) -> Result<AgentTask> {
        let agent = self.tenant.agent_identity_id();
        match request {
            AgentTaskRequest::Inspect { id } => {
                let row = self.task(&id).await?.ok_or(Error::NotFound)?;
                if row.body.task.owner_agent_id != agent {
                    return Err(Error::NotFound);
                }
                Ok(row.body.task)
            }
            AgentTaskRequest::Start {
                idempotency_key,
                workflow_id,
                context,
            } => {
                self.start_task(
                    agent,
                    idempotency_key,
                    workflow_id,
                    context,
                    now,
                    #[cfg(feature = "agent-declarative-execution")]
                    None,
                )
                .await
            }
            #[cfg(feature = "agent-declarative-execution")]
            AgentTaskRequest::StartDeclared {
                idempotency_key,
                workflow_id,
                context,
                definition,
            } => {
                if self.tenant.grant.agent_id.as_deref() != Some(agent) {
                    return Err(Error::Forbidden);
                }
                definition.validate()?;
                if encoded_size(&context)? > definition.max_context_bytes {
                    return Err(Error::Invalid(
                        "initial context exceeds the declarative budget",
                    ));
                }
                self.start_task(
                    agent,
                    idempotency_key,
                    workflow_id,
                    context,
                    now,
                    Some(definition),
                )
                .await
            }
            request @ AgentTaskRequest::Transition { .. } => {
                let hash = fingerprint(b"relaydb:agent-task:transition:v1", &request)?;
                self.transition_task(agent, request, hash, now).await
            }
        }
    }

    pub(super) async fn task(&self, id: &str) -> Result<Option<Row<StoredTask>>> {
        validate_job_id(id)?;
        let row = self.get::<StoredTask>(RECORDS, id.to_owned()).await?;
        if row.as_ref().is_some_and(|row| {
            let supported = row.body.task.format_version == FORMAT;
            #[cfg(feature = "agent-declarative-execution")]
            let supported = if row.body.task.execution.is_some() {
                row.body.task.format_version == DECLARED_FORMAT
            } else {
                supported
            };
            !supported
                || row.body.task.id != id
                || row.body.task.version < 1
                || row.body.task.tenant_id != self.tenant.id()
                || row.body.task.partition_id != self.tenant.partition_id()
                || row.body.task.collection != self.collection
        }) {
            return Err(Error::Layout("invalid agent task checkpoint row".into()));
        }
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_task(
        &self,
        agent: &str,
        key: String,
        workflow_id: Option<String>,
        context: Context,
        now: i64,
        #[cfg(feature = "agent-declarative-execution")] definition: Option<DeclaredTaskDefinition>,
    ) -> Result<AgentTask> {
        validate_name(&key)?;
        check_context(&context)?;
        let id = fingerprint(b"relaydb:agent-task:id:v1", (agent, &key))?;
        let hash = fingerprint(b"relaydb:agent-task:start:v1", (&workflow_id, &context))?;
        #[cfg(feature = "agent-declarative-execution")]
        let hash = match &definition {
            Some(definition) => {
                fingerprint(b"relaydb:agent-task:declared:v1", (&hash, definition))?
            }
            None => hash,
        };
        let format = FORMAT;
        #[cfg(feature = "agent-declarative-execution")]
        let format = if definition.is_some() {
            DECLARED_FORMAT
        } else {
            format
        };
        let mut conflict = Error::Conflict;
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some(row) = self.task(&id).await? {
                if row.body.task.owner_agent_id != agent {
                    return Err(Error::NotFound);
                }
                return if row.body.start_fingerprint == hash {
                    Ok(row.body.task)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            if let Some(workflow_id) = &workflow_id {
                self.require_checkpoint_workflow(workflow_id).await?;
            }
            let (version, mut quota) = self
                .get::<TaskQuota>(QUOTAS, "v1".into())
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            if quota.retained >= MAX_TASKS {
                return Err(Error::Overloaded);
            }
            quota.retained += 1;
            let row = StoredTask {
                task: AgentTask {
                    format_version: format,
                    id: id.clone(),
                    tenant_id: self.tenant.id().to_owned(),
                    partition_id: self.tenant.partition_id().to_owned(),
                    collection: self.collection.to_owned(),
                    owner_agent_id: agent.to_owned(),
                    pending_agent_id: None,
                    workflow_id: workflow_id.clone(),
                    state: AgentTaskState::Active,
                    version: 1,
                    context: context.clone(),
                    tools: BTreeMap::new(),
                    created_at_ms: now,
                    updated_at_ms: now,
                    #[cfg(feature = "agent-declarative-execution")]
                    execution: definition
                        .clone()
                        .map(|definition| DeclaredExecution::new(definition, now)),
                },
                start_fingerprint: hash.clone(),
                last_transition: None,
            };
            if encoded_size(&row)? > MAX_TASK_REQUEST {
                return Err(Error::Overloaded);
            }
            let quota_write = match version {
                Some(version) => self.update(QUOTAS, "v1".into(), quota, version)?,
                None => self.insert(QUOTAS, "v1".into(), quota)?,
            };
            match self
                .commit(vec![self.insert(RECORDS, id.clone(), &row)?, quota_write])
                .await
            {
                Ok(()) => return Ok(row.task),
                Err(error @ (Error::Conflict | Error::VersionConflict)) => conflict = error,
                Err(error) => return Err(error),
            }
        }
        Err(conflict)
    }

    async fn transition_task(
        &self,
        agent: &str,
        request: AgentTaskRequest,
        hash: String,
        now: i64,
    ) -> Result<AgentTask> {
        let AgentTaskRequest::Transition {
            id,
            expected_version,
            operation_key,
            action,
        } = request
        else {
            unreachable!("only transitions reach transition_task")
        };
        validate_name(&operation_key)?;
        if expected_version <= 0 {
            return Err(Error::Invalid("agent task version must be positive"));
        }
        // A competing identical operation can win the CAS. Re-read its
        // receipt before reporting a conflict; distinct revisions never retry.
        for _ in 0..2 {
            let mut row = self.task(&id).await?.ok_or(Error::NotFound)?;
            let task = &mut row.body.task;
            let owner = task.owner_agent_id == agent;
            let accepts = matches!(&action, AgentTaskAction::Accept)
                && task.pending_agent_id.as_deref() == Some(agent)
                && self.tenant.grant.agent_id.as_deref() == Some(agent);
            #[cfg(feature = "agent-declarative-execution")]
            let approver = task.execution.is_some()
                && matches!(
                    action,
                    AgentTaskAction::AdvanceDeclared {
                        evidence: DeclaredStepEvidence::Approval
                    }
                )
                && self.tool_admin();
            #[cfg(not(feature = "agent-declarative-execution"))]
            let approver = false;
            if !owner && !accepts && !approver {
                return Err(Error::NotFound);
            }
            if (owner || approver)
                && let Some(last) = &row.body.last_transition
                && last.key == operation_key
            {
                return if last.fingerprint == hash {
                    Ok(row.body.task)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            if task.version != expected_version {
                return Err(Error::VersionConflict);
            }
            if task.state != AgentTaskState::Active {
                return Err(Error::Conflict);
            }
            #[cfg(feature = "agent-declarative-execution")]
            let (fence, cancellation) = if task.execution.is_some() {
                self.check_declared_action(task, &action, row.version, now)
                    .await?
            } else {
                (None, None)
            };
            match &action {
                #[cfg(feature = "agent-declarative-execution")]
                AgentTaskAction::AdvanceDeclared { .. } if task.execution.is_some() => {}
                #[cfg(feature = "agent-declarative-execution")]
                AgentTaskAction::AdvanceDeclared { .. } => return Err(Error::Conflict),
                AgentTaskAction::Save { context, tools } => {
                    check_context(context)?;
                    if tools.len() > MAX_TOOLS {
                        return Err(Error::Invalid("agent task has too many tool references"));
                    }
                    for tool in tools {
                        validate_name(&tool.key)?;
                        validate_name(&tool.outcome_id)?;
                        if let Some(prior) = task.tools.get(&tool.key) {
                            if prior != tool {
                                return Err(Error::IdempotencyConflict);
                            }
                        } else if task.tools.len() == MAX_TOOLS {
                            return Err(Error::Overloaded);
                        } else {
                            task.tools.insert(tool.key.clone(), tool.clone());
                        }
                    }
                    task.context.clone_from(context);
                }
                AgentTaskAction::Complete | AgentTaskAction::Cancel => {
                    task.state = if matches!(&action, AgentTaskAction::Complete) {
                        AgentTaskState::Completed
                    } else {
                        AgentTaskState::Cancelled
                    };
                    task.pending_agent_id = None;
                }
                AgentTaskAction::Offer { agent_id } => {
                    validate_name(agent_id)?;
                    if self.tenant.grant.agent_id.is_none() || agent_id == agent {
                        return Err(Error::Forbidden);
                    }
                    task.pending_agent_id = Some(agent_id.clone());
                }
                AgentTaskAction::Accept => {
                    if !accepts {
                        return Err(Error::Forbidden);
                    }
                    task.owner_agent_id = agent.to_owned();
                    task.pending_agent_id = None;
                }
            }
            task.version = task.version.checked_add(1).ok_or(Error::Conflict)?;
            task.updated_at_ms = task.updated_at_ms.max(now);
            row.body.last_transition = Some(TaskReceipt {
                key: operation_key.clone(),
                fingerprint: hash.clone(),
            });
            if encoded_size(&row.body)? > MAX_TASK_REQUEST {
                return Err(Error::Overloaded);
            }
            let writes = vec![self.update(RECORDS, id.clone(), &row.body, row.version)?];
            #[cfg(feature = "agent-declarative-execution")]
            let result = if let Some(fence) = fence {
                self.tenant
                    .transact_checked(
                        writes,
                        None,
                        WritePriority::Bulk,
                        true,
                        Some(CommitSource::Documents(fence)),
                    )
                    .await
                    .map(|_| ())
            } else {
                let mut writes = writes;
                writes.extend(cancellation);
                self.commit(writes).await
            };
            #[cfg(not(feature = "agent-declarative-execution"))]
            let result = self.commit(writes).await;
            match result {
                Ok(()) => return Ok(row.body.task),
                Err(Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    #[cfg(feature = "agent-declarative-execution")]
    async fn check_declared_action(
        &self,
        task: &mut AgentTask,
        action: &AgentTaskAction,
        row_version: i64,
        now: i64,
    ) -> Result<(Option<DocumentReadFence>, Option<Mutation>)> {
        let execution = task.execution.as_ref().ok_or(Error::Conflict)?;
        if matches!(action, AgentTaskAction::Cancel) {
            let cancellation = match &execution.reserved_call_id {
                Some(id) => self.cancel_declared_call(id).await?,
                None => None,
            };
            return Ok((None, cancellation));
        }
        let deadline = execution.expires_at_ms;
        if now >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        let mut fence = DocumentReadFence::new(
            [(self.namespace(RECORDS), task.id.clone(), row_version)],
            deadline,
        );
        match action {
            AgentTaskAction::Complete | AgentTaskAction::Save { .. } => {
                return Err(Error::Conflict);
            }
            AgentTaskAction::Offer { .. } => {
                if task.pending_agent_id.is_some()
                    || execution.delegations >= execution.definition.max_delegations
                    || execution.reserved_call_id.is_some()
                {
                    return Err(Error::Conflict);
                }
            }
            AgentTaskAction::Accept => {
                let execution = task.execution.as_mut().ok_or(Error::Conflict)?;
                if execution.reserved_call_id.is_some()
                    || execution.delegations >= execution.definition.max_delegations
                {
                    return Err(Error::Conflict);
                }
                execution.delegations += 1;
            }
            AgentTaskAction::AdvanceDeclared { evidence } => {
                if task.pending_agent_id.is_some() {
                    return Err(Error::Conflict);
                }
                let (receipt, skip) = match (execution.current(), evidence) {
                    (Some(DeclaredTaskStep::Approval { .. }), DeclaredStepEvidence::Approval) => {
                        if !self.tool_admin() {
                            return Err(Error::Forbidden);
                        }
                        (DeclaredStepReceipt::Approval, false)
                    }
                    (Some(step), DeclaredStepEvidence::Ledger { id, revision }) => {
                        let (_, operation, condition) = step.external().ok_or(Error::Conflict)?;
                        if execution.reserved_call_id.as_deref() != Some(id) {
                            return Err(Error::Conflict);
                        }
                        let (result, receipt_fence) = self
                            .read_declared_call(task, id, *revision, operation, deadline, now)
                            .await?;
                        fence = receipt_fence;
                        let skip = match condition {
                            Some(key) => !result.get(key).and_then(Value::as_bool).ok_or(
                                Error::Invalid(
                                    "conditional step requires a committed boolean result field",
                                ),
                            )?,
                            None => false,
                        };
                        (
                            DeclaredStepReceipt::Ledger {
                                id: id.clone(),
                                revision: *revision,
                            },
                            skip,
                        )
                    }
                    _ => return Err(Error::Conflict),
                };
                let execution = task.execution.as_mut().ok_or(Error::Conflict)?;
                execution.receipts.push(receipt);
                if skip {
                    execution.receipts.push(DeclaredStepReceipt::Skipped);
                }
                execution.reserved_call_id = None;
                if execution.current().is_none() {
                    task.state = AgentTaskState::Completed;
                }
            }
            AgentTaskAction::Cancel => unreachable!(),
        }
        Ok((Some(fence), None))
    }
}
