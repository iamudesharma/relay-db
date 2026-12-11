//! Partition-local execution receipts. This ledger does not dispatch external work.
use super::*;

const CALLS: &str = "tool-executions-v1";
const POLICIES: &str = "agent-execution-policies-v1";
const QUOTAS: &str = "tool-execution-quotas-v1";
const QUOTA_KEY: &str = "count";
const MAX_CALLS: u32 = 256;
const MAX_JSON: usize = 2048;
const MAX_TTL: u32 = 7 * 24 * 60 * 60;
const MAX_ATTEMPTS: u8 = 8;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionState {
    Pending,
    Running,
    Completed,
    Failed,
    Unknown,
    Cancelled,
    Expired,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ToolExecution {
    pub id: String,
    pub task_id: String,
    pub task_version: i64,
    pub agent_id: String,
    pub collection: String,
    pub operation: String,
    pub arguments: Option<Value>,
    pub state: ToolExecutionState,
    pub revision: i64,
    pub attempt: u8,
    pub lease_until_ms: Option<i64>,
    pub approved: bool,
    pub approval_required: bool,
    pub result_id: Option<String>,
    pub result: Option<Value>,
    pub failure_code: Option<String>,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentExecutionPolicy {
    pub agent_id: String,
    pub operation: String,
    pub approval_required: bool,
    pub max_attempts: u8,
    pub allow_retry: bool,
    pub enabled: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolExecutionRequest {
    SetPolicy {
        agent_id: String,
        operation: String,
        approval_required: bool,
        max_attempts: u8,
        allow_retry: bool,
        enabled: bool,
    },
    Request {
        task_id: String,
        task_version: i64,
        call_key: String,
        operation: String,
        arguments: Value,
        ttl_seconds: u32,
    },
    Inspect {
        id: String,
    },
    #[cfg(feature = "agent-declarative-execution")]
    RetirePage {
        after: Option<String>,
        limit: u32,
    },
    Transition {
        id: String,
        expected_revision: i64,
        operation_key: String,
        action: ToolExecutionAction,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolExecutionAction {
    Approve,
    Start {
        lease_seconds: u32,
    },
    Complete {
        attempt: u8,
        result: Value,
    },
    Fail {
        attempt: u8,
        code: String,
    },
    MarkUnknown {
        attempt: u8,
    },
    Reconcile {
        attempt: u8,
        outcome: ToolReconciliation,
    },
    Retry,
    Cancel,
    Expire,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolReconciliation {
    Completed { result: Value },
    Failed { code: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ToolExecutionResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call: Option<ToolExecution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<AgentExecutionPolicy>,
    /// One successful start transition hands out permission to start the attempt.
    /// An identical replay reports the recorded state with execute false.
    pub execute: bool,
    #[cfg(feature = "agent-declarative-execution")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<ToolRetentionPage>,
}

#[cfg(feature = "agent-declarative-execution")]
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ToolRetentionPage {
    pub scanned: usize,
    pub payloads_retired: usize,
    pub unresolved_preserved: usize,
    pub next_after: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct StoredExecution {
    call: ToolExecution,
    policy_version: i64,
    request_hash: String,
    last_action: Option<(String, String)>,
}

#[derive(Deserialize, Serialize)]
struct ExecutionQuota {
    retained: u32,
}

fn policy_key(agent: &str, operation: &str) -> Result<String> {
    fingerprint(b"relaydb:agent-tool:policy:v1", (agent, operation))
}

fn valid_tool_json(value: &Value) -> Result<()> {
    if encoded_size(value)? > MAX_JSON {
        return Err(Error::Invalid(
            "tool arguments and results are limited to 2 KiB",
        ));
    }
    Ok(())
}

fn tool_result(mut call: ToolExecution, execute: bool, now: i64) -> ToolExecutionResponse {
    if now >= call.expires_at_ms {
        call.state = match call.state {
            ToolExecutionState::Running | ToolExecutionState::Unknown => {
                ToolExecutionState::Unknown
            }
            _ => ToolExecutionState::Expired,
        };
        call.lease_until_ms = None;
        call.arguments = None;
        call.result = None;
        call.result_id = None;
        call.failure_code = None;
    }
    ToolExecutionResponse {
        call: Some(call),
        policy: None,
        execute,
        #[cfg(feature = "agent-declarative-execution")]
        retention: None,
    }
}

fn retire_tool_payload(call: &mut ToolExecution) -> bool {
    if matches!(
        call.state,
        ToolExecutionState::Running | ToolExecutionState::Unknown | ToolExecutionState::Expired
    ) {
        return false;
    }
    call.state = ToolExecutionState::Expired;
    call.arguments = None;
    call.result = None;
    true
}

fn require_started(call: &ToolExecution, attempt: u8) -> Result<()> {
    if call.state != ToolExecutionState::Running || call.attempt != attempt {
        return Err(Error::Conflict);
    }
    Ok(())
}

fn record_tool_outcome(call: &mut ToolExecution, outcome: ToolReconciliation) -> Result<()> {
    match outcome {
        ToolReconciliation::Completed { result } => {
            valid_tool_json(&result)?;
            call.result_id = Some(fingerprint(
                b"relaydb:agent-tool:result:v1",
                (&call.id, call.attempt),
            )?);
            call.result = Some(result);
            call.state = ToolExecutionState::Completed;
        }
        ToolReconciliation::Failed { code } => {
            validate_name(&code)?;
            call.failure_code = Some(code);
            call.state = ToolExecutionState::Failed;
        }
    }
    Ok(())
}

impl Store<'_, '_> {
    pub(super) fn tool_admin(&self) -> bool {
        self.tenant.role() == Role::Writer
            && self.tenant.grant.agent_id.is_none()
            && self.tenant.grant.collection.is_none()
            && self.tenant.grant.expires_at.is_none()
    }

    pub(super) async fn tool_execution(
        &self,
        request: ToolExecutionRequest,
        now: i64,
    ) -> Result<ToolExecutionResponse> {
        match request {
            ToolExecutionRequest::SetPolicy {
                agent_id,
                operation,
                approval_required,
                max_attempts,
                allow_retry,
                enabled,
            } => {
                self.set_tool_policy(AgentExecutionPolicy {
                    agent_id,
                    operation,
                    approval_required,
                    max_attempts,
                    allow_retry,
                    enabled,
                })
                .await
            }
            ToolExecutionRequest::Request {
                task_id,
                task_version,
                call_key,
                operation,
                arguments,
                ttl_seconds,
            } => {
                self.new_tool_call(
                    task_id,
                    task_version,
                    call_key,
                    operation,
                    arguments,
                    ttl_seconds,
                    now,
                )
                .await
            }
            ToolExecutionRequest::Inspect { id } => {
                let row = self.tool_call_row(&id).await?;
                if !self.tool_admin() {
                    self.inspect_tool_task(&row.body.call, now).await?;
                    self.current_tool_policy(&row.body).await?;
                }
                Ok(tool_result(row.body.call, false, now))
            }
            #[cfg(feature = "agent-declarative-execution")]
            ToolExecutionRequest::RetirePage { after, limit } => {
                self.retire_tool_page(after, limit, now).await
            }
            ToolExecutionRequest::Transition {
                id,
                expected_revision,
                operation_key,
                action,
            } => {
                self.transition_tool_call(id, expected_revision, operation_key, action, now)
                    .await
            }
        }
    }

    async fn set_tool_policy(&self, policy: AgentExecutionPolicy) -> Result<ToolExecutionResponse> {
        if !self.tool_admin() {
            return Err(Error::Forbidden);
        }
        validate_name(&policy.agent_id)?;
        validate_name(&policy.operation)?;
        if !(1..=MAX_ATTEMPTS).contains(&policy.max_attempts)
            || (!policy.allow_retry && policy.max_attempts != 1)
        {
            return Err(Error::Invalid("invalid tool attempt limit"));
        }
        let id = policy_key(&policy.agent_id, &policy.operation)?;
        match self
            .get::<AgentExecutionPolicy>(POLICIES, id.clone())
            .await?
        {
            Some(row) if row.body == policy => {}
            Some(row) => {
                self.commit(vec![self.update(POLICIES, id, &policy, row.version)?])
                    .await?
            }
            None => {
                let quota = self
                    .get::<ExecutionQuota>(QUOTAS, "policies".into())
                    .await?;
                let retained = quota.as_ref().map_or(0, |row| row.body.retained);
                if retained >= MAX_CALLS {
                    return Err(Error::Overloaded);
                }
                let used = ExecutionQuota {
                    retained: retained + 1,
                };
                let write = match quota {
                    Some(row) => self.update(QUOTAS, "policies".into(), used, row.version)?,
                    None => self.insert(QUOTAS, "policies".into(), used)?,
                };
                self.commit(vec![self.insert(POLICIES, id, &policy)?, write])
                    .await?;
            }
        }
        Ok(ToolExecutionResponse {
            call: None,
            policy: Some(policy),
            execute: false,
            #[cfg(feature = "agent-declarative-execution")]
            retention: None,
        })
    }

    #[cfg(feature = "agent-declarative-execution")]
    async fn retire_tool_page(
        &self,
        after: Option<String>,
        limit: u32,
        now: i64,
    ) -> Result<ToolExecutionResponse> {
        if !self.tool_admin() {
            return Err(Error::Forbidden);
        }
        if !(1..=4).contains(&limit) {
            return Err(Error::Invalid(
                "tool retention page must contain 1 to 4 records",
            ));
        }
        if let Some(after) = &after {
            validate_job_id(after)?;
        }
        let rows = self
            .list(CALLS, after.unwrap_or_default(), limit + 1)
            .await?;
        let mut retention = ToolRetentionPage {
            scanned: 0,
            payloads_retired: 0,
            unresolved_preserved: 0,
            next_after: (rows.len() > limit as usize)
                .then(|| rows[limit as usize - 1].document.id.clone()),
        };
        let mut writes = Vec::new();
        for row in rows.into_iter().take(limit as usize) {
            let id = row.document.id.clone();
            let mut row = Row::<StoredExecution>::decode(row)?;
            let call = &mut row.body.call;
            if call.id != id || call.collection != self.collection {
                return Err(Error::Layout("invalid tool execution identity".into()));
            }
            retention.scanned += 1;
            if call.expires_at_ms > now {
                continue;
            }
            if matches!(
                call.state,
                ToolExecutionState::Running | ToolExecutionState::Unknown
            ) {
                retention.unresolved_preserved += 1;
            } else if retire_tool_payload(call) {
                call.revision = call.revision.checked_add(1).ok_or(Error::Conflict)?;
                writes.push(self.update(CALLS, id, &row.body, row.version)?);
                retention.payloads_retired += 1;
            }
        }
        if !writes.is_empty() {
            self.commit(writes).await?;
        }
        Ok(ToolExecutionResponse {
            call: None,
            policy: None,
            execute: false,
            retention: Some(retention),
        })
    }

    async fn tool_call_row(&self, id: &str) -> Result<Row<StoredExecution>> {
        validate_job_id(id)?;
        let row: Row<StoredExecution> = self
            .get(CALLS, id.to_owned())
            .await?
            .ok_or(Error::NotFound)?;
        if row.body.call.id != id || row.body.call.collection != self.collection {
            return Err(Error::Layout("invalid tool execution identity".into()));
        }
        Ok(row)
    }

    async fn owned_tool_task(
        &self,
        id: &str,
        agent: &str,
    ) -> Result<Row<task_checkpoint::StoredTask>> {
        if self.tenant.grant.agent_id.as_deref() != Some(agent) {
            return Err(Error::NotFound);
        }
        let row = self.task(id).await?.ok_or(Error::NotFound)?;
        if row.body.task.owner_agent_id != agent {
            return Err(Error::NotFound);
        }
        Ok(row)
    }

    fn require_active_tool_task(task: &AgentTask, revision: i64) -> Result<()> {
        if task.state != AgentTaskState::Active || task.version != revision {
            return Err(Error::VersionConflict);
        }
        Ok(())
    }

    async fn bound_tool_task(
        &self,
        call: &ToolExecution,
    ) -> Result<Row<task_checkpoint::StoredTask>> {
        let row = self.owned_tool_task(&call.task_id, &call.agent_id).await?;
        Self::require_active_tool_task(&row.body.task, call.task_version)?;
        Ok(row)
    }

    async fn inspect_tool_task(&self, call: &ToolExecution, _now: i64) -> Result<()> {
        let row = self.owned_tool_task(&call.task_id, &call.agent_id).await?;
        let task = &row.body.task;
        #[cfg(feature = "agent-declarative-execution")]
        if let Some(execution) = &task.execution
            && task.state == AgentTaskState::Active
            && execution.expires_at_ms > _now
            && execution.has_receipt(&call.id, call.revision)
        {
            return Ok(());
        }
        Self::require_active_tool_task(task, call.task_version)
    }

    #[cfg(feature = "agent-declarative-execution")]
    fn reserve_declared_call(
        &self,
        task_row: &mut Row<task_checkpoint::StoredTask>,
        call_id: &str,
        key: &str,
        operation: &str,
        expires_at_ms: i64,
        now: i64,
    ) -> Result<(Option<Mutation>, i64)> {
        let task = &mut task_row.body.task;
        let Some(execution) = &mut task.execution else {
            return Ok((None, expires_at_ms));
        };
        if now >= execution.expires_at_ms {
            return Err(Error::DeadlineExceeded);
        }
        let Some((declared_key, declared_operation, _)) =
            execution.current().and_then(DeclaredTaskStep::external)
        else {
            return Err(Error::Forbidden);
        };
        if task.pending_agent_id.is_some()
            || execution.reserved_call_id.is_some()
            || key != declared_key
            || operation != declared_operation
        {
            return Err(Error::Forbidden);
        }
        let expires_at_ms = expires_at_ms.min(execution.expires_at_ms);
        execution.reserved_call_id = Some(call_id.to_owned());
        let mutation = self.update(
            task_checkpoint::RECORDS,
            task.id.clone(),
            &task_row.body,
            task_row.version,
        )?;
        Ok((Some(mutation), expires_at_ms))
    }

    #[cfg(feature = "agent-declarative-execution")]
    pub(super) async fn read_declared_call(
        &self,
        task: &AgentTask,
        id: &str,
        revision: i64,
        operation: &str,
        deadline: i64,
        now: i64,
    ) -> Result<(Value, DocumentReadFence)> {
        let row = self.tool_call_row(id).await?;
        let call = &row.body.call;
        if call.task_id != task.id
            || call.agent_id != task.owner_agent_id
            || call.task_version != task.version
            || call.operation != operation
            || call.revision != revision
            || call.state != ToolExecutionState::Completed
            || call.expires_at_ms <= now
        {
            return Err(Error::Conflict);
        }
        let (policy, _) = self.current_tool_policy(&row.body).await?;
        let fence = DocumentReadFence::new(
            [
                (self.namespace(CALLS), id.to_owned(), row.version),
                (self.namespace(POLICIES), policy, row.body.policy_version),
            ],
            deadline.min(call.expires_at_ms),
        );
        Ok((call.result.clone().ok_or(Error::Conflict)?, fence))
    }

    #[cfg(feature = "agent-declarative-execution")]
    pub(super) async fn cancel_declared_call(&self, id: &str) -> Result<Option<Mutation>> {
        let mut row = self.tool_call_row(id).await?;
        let call = &mut row.body.call;
        call.state = match call.state {
            ToolExecutionState::Running => ToolExecutionState::Unknown,
            ToolExecutionState::Pending | ToolExecutionState::Failed => {
                ToolExecutionState::Cancelled
            }
            _ => return Ok(None),
        };
        call.lease_until_ms = None;
        call.revision = call.revision.checked_add(1).ok_or(Error::Conflict)?;
        row.body.last_action = None;
        Ok(Some(self.update(
            CALLS,
            id.to_owned(),
            &row.body,
            row.version,
        )?))
    }

    async fn current_tool_policy(
        &self,
        execution: &StoredExecution,
    ) -> Result<(String, AgentExecutionPolicy)> {
        let id = policy_key(&execution.call.agent_id, &execution.call.operation)?;
        let policy: Row<AgentExecutionPolicy> = self
            .get(POLICIES, id.clone())
            .await?
            .ok_or(Error::Forbidden)?;
        if !policy.body.enabled || policy.version != execution.policy_version {
            return Err(Error::Forbidden);
        }
        Ok((id, policy.body))
    }

    async fn commit_tool(
        &self,
        writes: Vec<Mutation>,
        task: (&str, i64),
        policy: (String, i64),
        expires_at_ms: i64,
    ) -> Result<()> {
        let fence = DocumentReadFence::new(
            [
                (
                    self.namespace(task_checkpoint::RECORDS),
                    task.0.to_owned(),
                    task.1,
                ),
                (self.namespace(POLICIES), policy.0, policy.1),
            ],
            expires_at_ms,
        );
        self.tenant
            .transact_checked(
                writes,
                None,
                WritePriority::Bulk,
                true,
                Some(CommitSource::Documents(fence)),
            )
            .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn new_tool_call(
        &self,
        task_id: String,
        task_version: i64,
        call_key: String,
        operation: String,
        arguments: Value,
        ttl_seconds: u32,
        now: i64,
    ) -> Result<ToolExecutionResponse> {
        let agent = self
            .tenant
            .grant
            .agent_id
            .as_deref()
            .ok_or(Error::Forbidden)?;
        validate_name(&call_key)?;
        validate_name(&operation)?;
        valid_tool_json(&arguments)?;
        if !(1..=MAX_TTL).contains(&ttl_seconds) || task_version < 1 {
            return Err(Error::Invalid("invalid tool task revision or expiry"));
        }
        let id = fingerprint(b"relaydb:agent-tool:call:v1", (agent, &task_id, &call_key))?;
        let request_hash = fingerprint(
            b"relaydb:agent-tool:request:v1",
            (task_version, &operation, &arguments, ttl_seconds),
        )?;
        let policy_id = policy_key(agent, &operation)?;
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some(existing) = self.get::<StoredExecution>(CALLS, id.clone()).await? {
                self.bound_tool_task(&existing.body.call).await?;
                self.current_tool_policy(&existing.body).await?;
                if existing.body.request_hash != request_hash {
                    return Err(Error::IdempotencyConflict);
                }
                return Ok(tool_result(existing.body.call, false, now));
            }
            let policy: Row<AgentExecutionPolicy> = self
                .get(POLICIES, policy_id.clone())
                .await?
                .ok_or(Error::Forbidden)?;
            if !policy.body.enabled {
                return Err(Error::Forbidden);
            }
            let task_row = self.owned_tool_task(&task_id, agent).await?;
            Self::require_active_tool_task(&task_row.body.task, task_version)?;
            let expires_at_ms = now.saturating_add(i64::from(ttl_seconds) * 1000);
            #[cfg(feature = "agent-declarative-execution")]
            let (reservation, expires_at_ms) = {
                let mut task_row = Row {
                    version: task_row.version,
                    body: task_row.body,
                };
                self.reserve_declared_call(
                    &mut task_row,
                    &id,
                    &call_key,
                    &operation,
                    expires_at_ms,
                    now,
                )?
            };
            let execution = StoredExecution {
                call: ToolExecution {
                    id: id.clone(),
                    task_id: task_id.clone(),
                    task_version,
                    agent_id: agent.to_owned(),
                    collection: self.collection.into(),
                    operation: operation.clone(),
                    arguments: Some(arguments.clone()),
                    state: ToolExecutionState::Pending,
                    revision: 1,
                    attempt: 0,
                    lease_until_ms: None,
                    approved: false,
                    approval_required: policy.body.approval_required,
                    result_id: None,
                    result: None,
                    failure_code: None,
                    expires_at_ms,
                },
                policy_version: policy.version,
                request_hash: request_hash.clone(),
                last_action: None,
            };
            let quota = self.get::<ExecutionQuota>(QUOTAS, QUOTA_KEY.into()).await?;
            let retained = quota.as_ref().map_or(0, |row| row.body.retained);
            if retained >= MAX_CALLS {
                return Err(Error::Overloaded);
            }
            let bound = ExecutionQuota {
                retained: retained + 1,
            };
            let quota_write = match quota {
                Some(row) => self.update(QUOTAS, QUOTA_KEY.into(), bound, row.version)?,
                None => self.insert(QUOTAS, QUOTA_KEY.into(), bound)?,
            };
            let writes = vec![self.insert(CALLS, id.clone(), &execution)?, quota_write];
            #[cfg(feature = "agent-declarative-execution")]
            let writes = {
                let mut writes = writes;
                writes.extend(reservation);
                writes
            };
            match self
                .commit_tool(
                    writes,
                    (&task_id, task_row.version),
                    (policy_id.clone(), policy.version),
                    execution.call.expires_at_ms,
                )
                .await
            {
                Ok(()) => return Ok(tool_result(execution.call, false, now)),
                Err(Error::Conflict | Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn transition_tool_call(
        &self,
        id: String,
        expected_revision: i64,
        operation_key: String,
        action: ToolExecutionAction,
        now: i64,
    ) -> Result<ToolExecutionResponse> {
        validate_name(&operation_key)?;
        let admin = matches!(
            action,
            ToolExecutionAction::Approve
                | ToolExecutionAction::Reconcile { .. }
                | ToolExecutionAction::Expire
        ) || (self.tool_admin()
            && matches!(
                action,
                ToolExecutionAction::MarkUnknown { .. } | ToolExecutionAction::Cancel
            ));
        if admin && !self.tool_admin() {
            return Err(Error::Forbidden);
        }
        let hash = fingerprint(
            b"relaydb:agent-tool:transition:v1",
            (expected_revision, &action),
        )?;
        for _ in 0..2 {
            let mut row = self.tool_call_row(&id).await?;
            let task_row = if admin {
                None
            } else {
                Some(self.bound_tool_task(&row.body.call).await?)
            };
            let policy = if admin {
                None
            } else {
                Some(self.current_tool_policy(&row.body).await?)
            };
            if let Some((previous, fingerprint)) = &row.body.last_action
                && previous == &operation_key
            {
                return if fingerprint == &hash {
                    Ok(tool_result(row.body.call, false, now))
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            if row.body.call.revision != expected_revision {
                return Err(Error::VersionConflict);
            }
            let call = &mut row.body.call;
            if now >= call.expires_at_ms
                && !(admin
                    && matches!(
                        action,
                        ToolExecutionAction::Expire
                            | ToolExecutionAction::Reconcile { .. }
                            | ToolExecutionAction::MarkUnknown { .. }
                    ))
            {
                return Err(Error::NotFound);
            }
            let mut fence_expiry = call.expires_at_ms;
            #[cfg(feature = "agent-declarative-execution")]
            let attempt_cap = task_row
                .as_ref()
                .and_then(|row| row.body.task.execution.as_ref())
                .map_or(MAX_ATTEMPTS, |execution| {
                    execution.definition.max_tool_attempts
                });
            #[cfg(not(feature = "agent-declarative-execution"))]
            let attempt_cap = MAX_ATTEMPTS;
            let mut execute = false;
            match &action {
                ToolExecutionAction::Approve
                    if call.state == ToolExecutionState::Pending && call.approval_required =>
                {
                    call.approved = true
                }
                ToolExecutionAction::Start { lease_seconds }
                    if call.state == ToolExecutionState::Pending
                        && (!call.approval_required || call.approved) =>
                {
                    if !(1..=120).contains(lease_seconds) {
                        return Err(Error::Invalid("invalid tool attempt lease"));
                    }
                    let (_, policy) = policy.as_ref().ok_or(Error::Forbidden)?;
                    if call.attempt >= policy.max_attempts.min(attempt_cap) {
                        return Err(Error::Conflict);
                    }
                    call.attempt += 1;
                    call.state = ToolExecutionState::Running;
                    call.lease_until_ms = Some(
                        now.saturating_add(i64::from(*lease_seconds) * 1000)
                            .min(call.expires_at_ms),
                    );
                    fence_expiry = call.lease_until_ms.expect("start sets attempt lease");
                    execute = true;
                }
                ToolExecutionAction::Complete { attempt, result } => {
                    require_started(call, *attempt)?;
                    fence_expiry = call
                        .lease_until_ms
                        .filter(|until| *until > now)
                        .ok_or(Error::Conflict)?;
                    record_tool_outcome(
                        call,
                        ToolReconciliation::Completed {
                            result: result.clone(),
                        },
                    )?;
                }
                ToolExecutionAction::Fail { attempt, code } => {
                    require_started(call, *attempt)?;
                    fence_expiry = call
                        .lease_until_ms
                        .filter(|until| *until > now)
                        .ok_or(Error::Conflict)?;
                    record_tool_outcome(call, ToolReconciliation::Failed { code: code.clone() })?;
                }
                ToolExecutionAction::MarkUnknown { attempt } => {
                    require_started(call, *attempt)?;
                    call.state = ToolExecutionState::Unknown;
                }
                ToolExecutionAction::Reconcile { attempt, outcome }
                    if call.state == ToolExecutionState::Unknown && call.attempt == *attempt =>
                {
                    record_tool_outcome(call, outcome.clone())?
                }
                ToolExecutionAction::Retry
                    if call.state == ToolExecutionState::Failed
                        && policy.as_ref().is_some_and(|(_, policy)| {
                            policy.allow_retry
                                && call.attempt < policy.max_attempts.min(attempt_cap)
                        }) =>
                {
                    call.state = ToolExecutionState::Pending;
                    call.failure_code = None;
                }
                ToolExecutionAction::Cancel
                    if matches!(
                        call.state,
                        ToolExecutionState::Pending
                            | ToolExecutionState::Running
                            | ToolExecutionState::Failed
                    ) =>
                {
                    call.state = if call.state == ToolExecutionState::Running {
                        ToolExecutionState::Unknown
                    } else {
                        ToolExecutionState::Cancelled
                    }
                }
                ToolExecutionAction::Expire if now >= call.expires_at_ms => {
                    if call.state == ToolExecutionState::Running {
                        call.state = ToolExecutionState::Unknown;
                    } else if !retire_tool_payload(call) {
                        return Err(Error::Conflict);
                    }
                }
                _ => return Err(Error::Conflict),
            }
            if call.state != ToolExecutionState::Running {
                call.lease_until_ms = None;
            }
            call.revision = call.revision.checked_add(1).ok_or(Error::Conflict)?;
            row.body.last_action = Some((operation_key.clone(), hash.clone()));
            let writes = vec![self.update(CALLS, id.clone(), &row.body, row.version)?];
            let result = if let (Some(task), Some((policy, _))) = (task_row, policy) {
                self.commit_tool(
                    writes,
                    (&row.body.call.task_id, task.version),
                    (policy, row.body.policy_version),
                    fence_expiry,
                )
                .await
            } else {
                self.commit(writes).await
            };
            match result {
                Ok(()) => {
                    let observed_at = now_ms()?;
                    let execute = execute && fence_expiry > observed_at;
                    return Ok(tool_result(row.body.call, execute, observed_at));
                }
                Err(Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }
}
