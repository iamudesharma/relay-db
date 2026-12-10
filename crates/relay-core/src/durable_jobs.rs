//! Experimental partition-local jobs over the existing transactional document store.
use super::*;
use crate::agent_retention::now_ms;
use crate::events::JOB_NAMESPACE;
use crate::persistent_memory::{MemoryScope, PersistentMemoryRequest, PersistentMemoryResult};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

#[path = "durable_jobs/batch.rs"]
mod batch;
#[cfg(feature = "agent-context-checkpoints")]
#[path = "durable_jobs/context_checkpoint.rs"]
mod context_checkpoint;
#[cfg(feature = "agent-declarative-execution")]
#[path = "durable_jobs/declarative.rs"]
mod declarative;
#[cfg(feature = "agent-declarative-execution")]
pub use declarative::{
    DeclaredExecution, DeclaredStepEvidence, DeclaredStepReceipt, DeclaredTaskDefinition,
    DeclaredTaskStep,
};
#[cfg(feature = "agent-inbox")]
#[path = "durable_jobs/inbox.rs"]
mod inbox;
#[cfg(feature = "agent-task-checkpoints")]
#[path = "durable_jobs/task_checkpoint.rs"]
mod task_checkpoint;
#[cfg(feature = "agent-tool-execution")]
#[path = "durable_jobs/tool_execution.rs"]
mod tool_execution;
#[path = "durable_jobs/workflow.rs"]
mod workflow;
#[cfg(feature = "workflow-runtime")]
pub use crate::events::WORKFLOW_STATUS_TOPIC;
#[cfg(feature = "agent-context-checkpoints")]
pub(crate) use context_checkpoint::ContextReferences;
#[cfg(feature = "agent-context-checkpoints")]
pub use context_checkpoint::{ContextCheckpoint, ContextCheckpointRequest};
#[cfg(feature = "agent-inbox")]
pub use inbox::{
    AgentInboxCapabilities, AgentInboxMessage, AgentInboxRequest, AgentInboxResult,
    AgentInboxState, InboxDelivery,
};
#[cfg(feature = "agent-task-checkpoints")]
pub use task_checkpoint::{
    AgentTask, AgentTaskAction, AgentTaskCapabilities, AgentTaskRequest, AgentTaskState,
    ToolOutcome, ToolReference,
};
#[cfg(feature = "agent-declarative-execution")]
pub use tool_execution::ToolRetentionPage;
#[cfg(feature = "agent-tool-execution")]
pub use tool_execution::{
    AgentExecutionPolicy, ToolExecution, ToolExecutionAction, ToolExecutionRequest,
    ToolExecutionResponse, ToolExecutionState, ToolReconciliation,
};
pub use workflow::{
    Workflow, WorkflowCapabilities, WorkflowSpec, WorkflowState, WorkflowStep, WorkflowStepSpec,
};
#[cfg(feature = "workflow-runtime")]
pub use workflow::{WorkflowCursor, WorkflowTick, WorkflowTickOptions, WorkflowWatchSnapshot};
#[cfg(feature = "workflow-runtime")]
pub use workflow::{
    WorkflowSchedule, WorkflowScheduleControl, WorkflowScheduleSpec, WorkflowScheduleState,
};
#[cfg(feature = "workflow-event-triggers")]
pub use workflow::{
    WorkflowTrigger, WorkflowTriggerControl, WorkflowTriggerEvent, WorkflowTriggerRequest,
    WorkflowTriggerSpec, WorkflowTriggerState,
};

const MAX_RETAINED: u32 = 4096;
const MAX_ACTIVE: u32 = 1024;
const MAX_ACTIVE_BYTES: u32 = 4 << 20;
const MAX_RETAINED_BYTES: u32 = 16 << 20;
const MAX_PAYLOAD: usize = 4096;
const MAX_REPLY: usize = 1024;
const MAX_FAILURE: usize = 512;
const MAX_PAGE: u32 = 16;
const MAX_ATTEMPTS: u8 = 8;
const MAX_MANUAL_RETRIES: u8 = 3;
const MAX_PRIORITY: u8 = 3;
const MAX_RETRY_MS: u32 = 60_000;
const MAX_LEASE_MS: u32 = 120_000;
const SCAN: u32 = 8;
const COMPLETION_ATTEMPTS: usize = 4;
const MAX_BATCH: usize = 8;
const MAX_REQUEST_BYTES: usize = MAX_PAYLOAD + 1024;
/// Maximum encoded request size accepted by the embedded batch API.
pub const MAX_BATCH_REQUEST_BYTES: usize = MAX_BATCH * MAX_REQUEST_BYTES;
#[cfg(feature = "native-storage")]
const DECODED_JOB_BOUND: usize = 128 * 1024;
pub(super) const REQUEST_SLOTS: usize = 4;
#[cfg(feature = "agent-inbox")]
pub(super) const INBOX_WAIT_SLOTS: usize = 8;
pub(super) const WORKER_SLOTS: usize = 1;

pub(super) fn public_collection(namespace: &str) -> Option<&str> {
    namespace
        .strip_prefix(JOB_NAMESPACE)?
        .split_once('/')
        .map(|(_, collection)| collection)
}

/// The local job worker executes only these built-in operations.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobTask {
    Verify {
        payload: Value,
    },
    /// Claimed and completed by an authenticated external worker.
    External {
        handler: String,
        payload: Value,
    },
    PurgeExpiredMemory {
        limit: u32,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    pub idempotency_key: String,
    pub task: JobTask,
    /// Unix time in milliseconds. Omit to schedule at acceptance.
    pub run_at_ms: Option<i64>,
    #[serde(default)]
    pub priority: u8,
    #[serde(default = "default_attempts")]
    pub max_attempts: u8,
    #[serde(default)]
    pub retry_delay_ms: u32,
}

fn default_attempts() -> u8 {
    3
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Blocked,
    Queued,
    Leased,
    Completed,
    Failed,
    Cancelled,
}

impl JobState {
    fn active(self) -> bool {
        matches!(self, Self::Blocked | Self::Queued | Self::Leased)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct JobLease {
    pub worker_id: String,
    pub generation: u16,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct JobFailure {
    pub code: String,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Job {
    pub id: String,
    pub tenant_id: String,
    pub partition_id: String,
    pub collection: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    pub task: JobTask,
    /// Present when an explicit terminal retention policy retired the payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_payloads_retired_at_ms: Option<i64>,
    pub priority: u8,
    pub run_at_ms: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub attempts: u16,
    pub max_attempts: u8,
    pub retry_delay_ms: u32,
    pub state: JobState,
    pub lease: Option<JobLease>,
    pub result: Option<Value>,
    pub failure: Option<JobFailure>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JobRenewal {
    pub id: String,
    pub generation: u16,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JobCompletion {
    pub id: String,
    pub generation: u16,
    pub result: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobRequest {
    Enqueue {
        spec: JobSpec,
    },
    EnqueueMany {
        specs: Vec<JobSpec>,
    },
    Inspect {
        id: String,
    },
    List {
        after: Option<String>,
        limit: u32,
    },
    Claim {
        worker_id: String,
        claim_key: String,
        lease_ms: u32,
    },
    ClaimMany {
        worker_id: String,
        claim_key: String,
        lease_ms: u32,
        limit: usize,
    },
    Renew {
        id: String,
        generation: u16,
        expires_at_ms: i64,
    },
    RenewMany {
        renewals: Vec<JobRenewal>,
    },
    Complete {
        id: String,
        generation: u16,
        result: Value,
    },
    CompleteMany {
        completions: Vec<JobCompletion>,
    },
    Fail {
        id: String,
        generation: u16,
        failure: JobFailure,
        retryable: bool,
    },
    Cancel {
        id: String,
    },
    Retry {
        id: String,
        failed_attempt: u16,
    },
    RunOnce {
        worker_id: String,
        claim_key: String,
    },
    WorkflowEnqueue {
        spec: WorkflowSpec,
    },
    WorkflowEnqueueObserved {
        spec: WorkflowSpec,
    },
    WorkflowInspect {
        id: String,
    },
    WorkflowAdvance {
        id: String,
    },
    WorkflowCancel {
        id: String,
    },
    #[cfg(feature = "agent-task-checkpoints")]
    TaskCheckpoint {
        request: AgentTaskRequest,
    },
    #[cfg(feature = "agent-tool-execution")]
    ToolExecution {
        request: ToolExecutionRequest,
    },
    #[cfg(feature = "agent-inbox")]
    AgentInbox {
        request: AgentInboxRequest,
    },
}

impl JobRequest {
    pub fn is_workflow(&self) -> bool {
        matches!(
            self,
            Self::WorkflowEnqueue { .. }
                | Self::WorkflowEnqueueObserved { .. }
                | Self::WorkflowInspect { .. }
                | Self::WorkflowAdvance { .. }
                | Self::WorkflowCancel { .. }
        )
    }

    fn write(&self) -> bool {
        #[cfg(feature = "agent-tool-execution")]
        if let Self::ToolExecution { request } = self {
            return !matches!(request, ToolExecutionRequest::Inspect { .. });
        }
        #[cfg(feature = "agent-task-checkpoints")]
        if let Self::TaskCheckpoint { request } = self {
            return request.is_write();
        }
        #[cfg(feature = "agent-inbox")]
        if let Self::AgentInbox { request } = self {
            return request.is_write();
        }
        !matches!(
            self,
            Self::Inspect { .. } | Self::List { .. } | Self::WorkflowInspect { .. }
        )
    }

    fn batch_size(&self) -> Option<usize> {
        match self {
            Self::EnqueueMany { specs } => Some(specs.len()),
            Self::ClaimMany { limit, .. } => Some(*limit),
            Self::RenewMany { renewals } => Some(renewals.len()),
            Self::CompleteMany { completions } => Some(completions.len()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobResponse {
    Record {
        job: Box<Job>,
    },
    Claim {
        job: Option<Box<Job>>,
    },
    Batch {
        jobs: Vec<Job>,
    },
    Page {
        jobs: Vec<Job>,
        next_after: Option<String>,
    },
    Workflow {
        workflow: Box<Workflow>,
    },
    #[cfg(feature = "agent-task-checkpoints")]
    TaskCheckpoint {
        checkpoint: Box<AgentTask>,
    },
    #[cfg(feature = "agent-tool-execution")]
    ToolExecution {
        #[serde(flatten)]
        response: Box<ToolExecutionResponse>,
    },
    #[cfg(feature = "agent-inbox")]
    AgentInbox {
        result: Box<AgentInboxResult>,
    },
}

fn record(job: Job) -> JobResponse {
    JobResponse::Record { job: Box::new(job) }
}

#[cfg(feature = "agent-declarative-execution")]
#[derive(Clone, Copy, Debug, Serialize)]
pub struct AgentDeclarativeCapabilities {
    pub version: u8,
    pub max_steps: usize,
    pub max_attempts_per_step: u8,
    pub max_delegations: u8,
    pub max_ttl_seconds: u32,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct JobCapabilities {
    pub experimental: bool,
    pub max_active: u32,
    pub max_retained: u32,
    pub max_active_task_bytes: u32,
    pub max_retained_task_bytes: u32,
    pub max_payload_bytes: usize,
    pub max_page: u32,
    pub max_batch_size: usize,
    pub max_batch_request_bytes: usize,
    pub worker_slots: usize,
    pub request_slots: usize,
    pub job_types: [&'static str; 3],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflows: Option<WorkflowCapabilities>,
    #[cfg(feature = "agent-task-checkpoints")]
    pub agent_task_checkpoints: AgentTaskCapabilities,
    #[cfg(feature = "agent-declarative-execution")]
    pub agent_declarative_execution: AgentDeclarativeCapabilities,
    #[cfg(feature = "agent-inbox")]
    pub agent_inbox: AgentInboxCapabilities,
}

pub fn capabilities() -> JobCapabilities {
    JobCapabilities {
        experimental: true,
        max_active: MAX_ACTIVE,
        max_retained: MAX_RETAINED,
        max_active_task_bytes: MAX_ACTIVE_BYTES,
        max_retained_task_bytes: MAX_RETAINED_BYTES,
        max_payload_bytes: MAX_PAYLOAD,
        max_page: MAX_PAGE,
        max_batch_size: MAX_BATCH,
        max_batch_request_bytes: MAX_BATCH_REQUEST_BYTES,
        worker_slots: WORKER_SLOTS,
        request_slots: REQUEST_SLOTS,
        job_types: ["verify", "purge_expired_memory", "external"],
        workflows: cfg!(feature = "durable-workflows").then(workflow::capabilities),
        #[cfg(feature = "agent-task-checkpoints")]
        agent_task_checkpoints: task_checkpoint::capabilities(),
        #[cfg(feature = "agent-declarative-execution")]
        agent_declarative_execution: AgentDeclarativeCapabilities {
            version: 1,
            max_steps: declarative::MAX_STEPS,
            max_attempts_per_step: declarative::MAX_ATTEMPTS,
            max_delegations: 1,
            max_ttl_seconds: declarative::MAX_TTL_SECONDS,
        },
        #[cfg(feature = "agent-inbox")]
        agent_inbox: inbox::capabilities(),
    }
}

#[derive(Deserialize, Serialize)]
struct StoredJob {
    job: Job,
    fingerprint: String,
    task_bytes: u32,
    cycle_attempts: u8,
    manual_retries: u8,
    lease_credential: Option<String>,
    last_work: Option<WorkReceipt>,
    last_retry: Option<u16>,
}

#[derive(Deserialize, Serialize)]
struct ClaimReceipt {
    id: String,
    worker: String,
    duration: u32,
    generation: u16,
    local: bool,
}

#[derive(Deserialize, Serialize)]
struct WorkReceipt {
    credential: String,
    fingerprint: String,
}

#[derive(Default, Deserialize, Serialize)]
struct Quota {
    active: u32,
    retained: u32,
    active_bytes: u32,
    retained_bytes: u32,
    #[serde(default, skip_serializing_if = "is_zero")]
    schedules: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

struct Row<T> {
    version: i64,
    body: T,
}

impl<T: DeserializeOwned> Row<T> {
    fn decode(row: VersionedDocument) -> Result<Self> {
        Ok(Self {
            version: row.version,
            body: serde_json::from_value(row.document.body)?,
        })
    }
}

#[derive(PartialEq, Eq)]
struct Pointer {
    kind: &'static str,
    key: String,
}

const DUE: [&str; 4] = ["due-0", "due-1", "due-2", "due-3"];
const LEASES: &str = "lease-expiry";

impl StoredJob {
    fn pointer(&self) -> Option<Pointer> {
        let (kind, stamp) = match self.job.state {
            JobState::Queued => (
                *DUE.get(usize::from(self.job.priority))?,
                self.job.run_at_ms,
            ),
            JobState::Leased => (LEASES, self.job.lease.as_ref()?.expires_at_ms),
            _ => return None,
        };
        Some(Pointer {
            kind,
            key: format!("{stamp:016x}-{}", self.job.id),
        })
    }

    fn release(&mut self) {
        self.job.lease = None;
        self.lease_credential = None;
    }

    fn retry_or_fail(&mut self, now: i64, failure: JobFailure, retryable: bool) -> Result<()> {
        self.release();
        self.job.failure = Some(failure);
        if retryable && self.cycle_attempts < self.job.max_attempts {
            self.job.state = JobState::Queued;
            self.job.run_at_ms = add_ms(now, self.job.retry_delay_ms)?;
        } else {
            self.job.state = JobState::Failed;
        }
        Ok(())
    }
}

fn add_ms(now: i64, duration: u32) -> Result<i64> {
    now.checked_add(i64::from(duration))
        .ok_or(Error::Invalid("invalid job timestamp"))
}

fn fingerprint(domain: &[u8], value: impl Serialize) -> Result<String> {
    let mut canonical = serde_json::to_value(value)?;
    canonical.sort_all_objects();
    let mut digest = Sha256::new();
    digest.update(domain);
    serde_json::to_writer(&mut digest, &canonical)?;
    Ok(hex::encode(digest.finalize()))
}

fn validate_job_id(id: &str) -> Result<()> {
    if id.len() == 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Ok(())
    } else {
        Err(Error::Invalid("invalid durable job identifier"))
    }
}

fn validate_claim(worker: &str, key: &str, duration: u32) -> Result<()> {
    validate_name(worker)?;
    validate_name(key)?;
    if !(20..=MAX_LEASE_MS).contains(&duration) {
        return Err(Error::Invalid(
            "job lease must be 20 to 120000 milliseconds",
        ));
    }
    Ok(())
}

struct Store<'a, 'db> {
    tenant: &'a Tenant<'db>,
    collection: &'a str,
}

impl Tenant<'_> {
    /// Execute one scoped durable-job operation on the authenticated partition.
    pub async fn durable_job(
        &self,
        collection: String,
        request: JobRequest,
    ) -> Result<JobResponse> {
        validate_name(&collection)?;
        self.authorize(request.write(), Some(&collection))?;
        let workflow = request.is_workflow();
        if workflow && !cfg!(feature = "durable-workflows") {
            return Err(Error::Invalid(
                "durable workflows are disabled in this build",
            ));
        }
        if matches!(&request, JobRequest::WorkflowEnqueueObserved { .. })
            && !cfg!(feature = "workflow-runtime")
        {
            return Err(Error::Invalid("workflow runtime is disabled in this build"));
        }
        let batch_size = request.batch_size();
        if batch_size.is_some_and(|count| !(1..=MAX_BATCH).contains(&count)) {
            return Err(Error::Invalid("durable job batch must contain 1 to 8 jobs"));
        }
        let byte_limit = if workflow || batch_size.is_some() {
            MAX_BATCH_REQUEST_BYTES
        } else {
            MAX_REQUEST_BYTES
        };
        #[cfg(feature = "agent-task-checkpoints")]
        let byte_limit = match &request {
            JobRequest::TaskCheckpoint { .. } => task_checkpoint::MAX_TASK_REQUEST,
            _ => byte_limit,
        };
        if encoded_size(&request)? > byte_limit {
            return Err(Error::Invalid("durable job request exceeds its byte limit"));
        }
        #[cfg(feature = "agent-inbox")]
        if let JobRequest::AgentInbox {
            request:
                AgentInboxRequest::Watch {
                    task_id,
                    after,
                    limit,
                },
        } = request
        {
            let _admission = self
                .db
                .inbox_waiters
                .try_acquire()
                .map_err(|_| Error::Overloaded)?;
            #[cfg(feature = "native-storage")]
            let _reserved =
                self.reserve_native_request((MAX_PAGE as usize + 1) * DECODED_JOB_BOUND)?;
            let result = Store {
                tenant: self,
                collection: &collection,
            }
            .watch_inbox(&task_id, after.as_deref(), limit)
            .await?;
            self.check_live()?;
            return Ok(JobResponse::AgentInbox {
                result: Box::new(result),
            });
        }
        let _admission = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        #[cfg(feature = "native-storage")]
        let _reserved = self.reserve_native_request(if request.is_retention_page() {
            5 * DECODED_JOB_BOUND
        } else if request.is_page() {
            (MAX_PAGE as usize + 1) * DECODED_JOB_BOUND
        } else if workflow {
            (workflow::MAX_STEPS + 1) * DECODED_JOB_BOUND
        } else {
            (batch_size.unwrap_or(1) + 1) * DECODED_JOB_BOUND
        })?;
        let result = Store {
            tenant: self,
            collection: &collection,
        }
        .run(request)
        .await?;
        self.check_live()?;
        Ok(result)
    }
}

#[cfg(feature = "native-storage")]
impl JobRequest {
    fn is_retention_page(&self) -> bool {
        #[cfg(feature = "agent-declarative-execution")]
        {
            matches!(
                self,
                Self::ToolExecution {
                    request: ToolExecutionRequest::RetirePage { .. }
                }
            )
        }
        #[cfg(not(feature = "agent-declarative-execution"))]
        false
    }

    fn is_page(&self) -> bool {
        #[cfg(feature = "agent-inbox")]
        if let Self::AgentInbox { request } = self {
            return matches!(
                request,
                AgentInboxRequest::List { .. } | AgentInboxRequest::SweepExpired { .. }
            );
        }
        matches!(self, Self::List { .. })
    }
}

impl Store<'_, '_> {
    fn namespace(&self, kind: &str) -> String {
        format!("{JOB_NAMESPACE}{kind}/{}", self.collection)
    }

    async fn get<T: DeserializeOwned>(&self, kind: &str, id: String) -> Result<Option<Row<T>>> {
        let collection = self.namespace(kind);
        let scope = self.tenant.scope.clone();
        self.tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.get(&scope, &collection, &id))
            .await?
            .take()
            .map(Row::decode)
            .transpose()
    }

    async fn list(&self, kind: &str, after: String, limit: u32) -> Result<Vec<VersionedDocument>> {
        let collection = self.namespace(kind);
        let scope = self.tenant.scope.clone();
        Ok(self
            .tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.list(&scope, &collection, &after, limit))
            .await?
            .take())
    }

    async fn job(&self, id: String) -> Result<Row<StoredJob>> {
        validate_job_id(&id)?;
        self.get("jobs", id).await?.ok_or(Error::NotFound)
    }

    fn insert(&self, kind: &str, id: String, body: impl Serialize) -> Result<Mutation> {
        Ok(Mutation::Insert {
            collection: self.namespace(kind),
            document: Document {
                id,
                body: serde_json::to_value(body)?,
            },
        })
    }

    fn update(
        &self,
        kind: &str,
        id: String,
        body: impl Serialize,
        version: i64,
    ) -> Result<Mutation> {
        Ok(Mutation::CompareAndSwap {
            collection: self.namespace(kind),
            document: Document {
                id,
                body: serde_json::to_value(body)?,
            },
            expected_version: version,
        })
    }

    async fn commit(&self, mutations: Vec<Mutation>) -> Result<()> {
        self.tenant
            .transact_checked(mutations, None, WritePriority::Bulk, true, None)
            .await?;
        Ok(())
    }

    async fn quota(&self) -> Result<Option<Row<Quota>>> {
        self.get("quota", "v1".into()).await
    }

    fn quota_write(&self, quota: Quota, version: Option<i64>) -> Result<Mutation> {
        match version {
            Some(version) => self.update("quota", "v1".into(), quota, version),
            None => self.insert("quota", "v1".into(), quota),
        }
    }

    async fn stage_active_releases(
        &self,
        writes: &mut Vec<Mutation>,
        released: Vec<u32>,
    ) -> Result<()> {
        if !released.is_empty() {
            let mut quota = self
                .quota()
                .await?
                .ok_or_else(|| Error::Layout("durable job quota is missing".into()))?;
            for bytes in released {
                release_active(&mut quota.body, bytes)?;
            }
            writes.push(self.quota_write(quota.body, Some(quota.version))?);
        }
        Ok(())
    }

    fn pointer_insert(&self, id: &str, pointer: Pointer) -> Result<Mutation> {
        self.insert(pointer.kind, pointer.key, json!({"id": id}))
    }

    fn stage_update(
        &self,
        writes: &mut Vec<Mutation>,
        row: &Row<StoredJob>,
        old: Option<Pointer>,
    ) -> Result<()> {
        let body = &row.body;
        let id = &body.job.id;
        let current = body.pointer();
        writes.push(self.update("jobs", id.clone(), body, row.version)?);
        if old != current {
            if let Some(prior) = old {
                writes.push(Mutation::Delete {
                    collection: self.namespace(prior.kind),
                    id: prior.key,
                });
            }
            if let Some(next) = current {
                writes.push(self.pointer_insert(id, next)?);
            }
        }
        Ok(())
    }

    async fn save(
        &self,
        row: Row<StoredJob>,
        old: Option<Pointer>,
        was_active: bool,
        extra: Option<Mutation>,
    ) -> Result<Job> {
        let mut writes = Vec::new();
        self.stage_update(&mut writes, &row, old)?;
        let body = row.body;
        if was_active != body.job.state.active() {
            let mut quota = self
                .quota()
                .await?
                .ok_or_else(|| Error::Layout("durable job quota is missing".into()))?;
            if was_active {
                release_active(&mut quota.body, body.task_bytes)?;
            } else {
                reserve_active(&mut quota.body, body.task_bytes)?;
            }
            writes.push(self.quota_write(quota.body, Some(quota.version))?);
        }
        writes.extend(extra);
        self.commit(writes).await?;
        Ok(body.job)
    }

    fn new_job(&self, spec: JobSpec, now: i64) -> Result<StoredJob> {
        validate_name(&spec.idempotency_key)?;
        if spec.priority > MAX_PRIORITY
            || !(1..=MAX_ATTEMPTS).contains(&spec.max_attempts)
            || spec.retry_delay_ms > MAX_RETRY_MS
            || spec.run_at_ms.is_some_and(|at| at < 0)
        {
            return Err(Error::Invalid(
                "job priority, schedule, or retry policy is out of bounds",
            ));
        }
        match &spec.task {
            JobTask::External { handler, .. } if handler.is_empty() || handler.len() > 128 => {
                return Err(Error::Invalid(
                    "external job handler must be 1 to 128 bytes",
                ));
            }
            JobTask::Verify { payload } | JobTask::External { payload, .. }
                if encoded_size(payload)? > MAX_PAYLOAD =>
            {
                return Err(Error::Invalid("job payload exceeds 4 KiB"));
            }
            JobTask::PurgeExpiredMemory { limit } if !(1..=4).contains(limit) => {
                return Err(Error::Invalid("job expiry sweep limit must be 1 to 4"));
            }
            _ => {}
        }
        let id = fingerprint(b"relaydb:jobs:id:v1", &spec.idempotency_key)?;
        let fingerprint = fingerprint(b"relaydb:jobs:spec:v1", &spec)?;
        let task_bytes = u32::try_from(encoded_size(&spec.task)?).map_err(|_| Error::Overloaded)?;
        Ok(StoredJob {
            job: Job {
                id,
                tenant_id: self.tenant.id().to_owned(),
                partition_id: self.tenant.partition_id().to_owned(),
                collection: self.collection.to_owned(),
                workflow_id: None,
                task: spec.task,
                terminal_payloads_retired_at_ms: None,
                priority: spec.priority,
                run_at_ms: spec.run_at_ms.unwrap_or(now),
                created_at_ms: now,
                updated_at_ms: now,
                attempts: 0,
                max_attempts: spec.max_attempts,
                retry_delay_ms: spec.retry_delay_ms,
                state: JobState::Queued,
                lease: None,
                result: None,
                failure: None,
            },
            fingerprint,
            task_bytes,
            cycle_attempts: 0,
            manual_retries: 0,
            lease_credential: None,
            last_work: None,
            last_retry: None,
        })
    }

    fn stage_enqueue(&self, writes: &mut Vec<Mutation>, job: &StoredJob) -> Result<()> {
        let id = &job.job.id;
        writes.push(self.insert("jobs", id.clone(), job)?);
        if job.job.state != JobState::Blocked {
            writes
                .push(self.pointer_insert(id, job.pointer().expect("queued job has due pointer"))?);
        }
        Ok(())
    }

    async fn enqueue(&self, spec: JobSpec, now: i64) -> Result<Job> {
        let job = self.new_job(spec, now)?;
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some(prior) = self.get::<StoredJob>("jobs", job.job.id.clone()).await? {
                return if job.fingerprint == prior.body.fingerprint {
                    Ok(prior.body.job)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            let (version, mut quota) = self
                .quota()
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            reserve_new(&mut quota, job.task_bytes)?;
            let mut writes = Vec::new();
            self.stage_enqueue(&mut writes, &job)?;
            writes.push(self.quota_write(quota, version)?);
            match self.commit(writes).await {
                Ok(()) => return Ok(job.job),
                Err(Error::VersionConflict | Error::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn ready_pointers(&self, kind: &str, now: i64) -> Result<Vec<(String, String)>> {
        Self::due_pointers(self.list(kind, String::new(), SCAN).await?, now)
    }

    fn due_pointers(rows: Vec<VersionedDocument>, now: i64) -> Result<Vec<(String, String)>> {
        let mut result = Vec::new();
        for pointer in rows {
            let key = pointer.document.id;
            let time = key
                .split_once('-')
                .and_then(|(stamp, _)| i64::from_str_radix(stamp, 16).ok())
                .ok_or_else(|| Error::Layout("invalid durable job time pointer".into()))?;
            if time > now {
                break;
            }
            let id = pointer.document.body["id"]
                .as_str()
                .ok_or_else(|| Error::Layout("invalid durable job pointer".into()))?;
            result.push((key, id.to_owned()));
        }
        Ok(result)
    }

    async fn candidate(&self, kind: &str, key: &str, id: String) -> Result<Option<Row<StoredJob>>> {
        Ok(self.get::<StoredJob>("jobs", id).await?.filter(|row| {
            row.body
                .pointer()
                .is_some_and(|current| current.kind == kind && current.key == key)
        }))
    }

    async fn reclaim(&self, now: i64) -> Result<()> {
        for (key, id) in self.ready_pointers(LEASES, now).await? {
            let Some(mut row) = self.candidate(LEASES, &key, id).await? else {
                continue;
            };
            let old = row.body.pointer();
            row.body.retry_or_fail(
                now,
                JobFailure {
                    code: "LEASE_EXPIRED".into(),
                    detail: None,
                },
                true,
            )?;
            row.body.job.updated_at_ms = now;
            match self.save(row, old, true, None).await {
                Ok(_) | Err(Error::VersionConflict | Error::Conflict | Error::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn claim(
        &self,
        worker: String,
        key: String,
        duration: u32,
        now: i64,
        replay_finished: bool,
    ) -> Result<Option<Job>> {
        validate_claim(&worker, &key, duration)?;
        let credential = self.tenant.credential_id();
        let request = fingerprint(b"relaydb:jobs:claim:v1", (credential, key))?;
        let replay = |prior: ClaimReceipt, job: StoredJob| {
            if prior.worker != worker
                || prior.duration != duration
                || prior.local != replay_finished
            {
                return Err(Error::IdempotencyConflict);
            }
            if job.lease_credential.as_deref() == Some(credential)
                && job.job.state == JobState::Leased
                && job.job.lease.as_ref().is_some_and(|lease| {
                    lease.generation == prior.generation && lease.expires_at_ms > now
                })
            {
                return Ok(Some(job.job));
            }
            if replay_finished
                && job.job.attempts == prior.generation
                && !matches!(job.job.state, JobState::Leased | JobState::Cancelled)
                && job
                    .last_work
                    .is_some_and(|receipt| receipt.credential == credential)
            {
                return Ok(Some(job.job));
            }
            Err(Error::VersionConflict)
        };
        if let Some(receipt) = self.get::<ClaimReceipt>("claims", request.clone()).await? {
            let job = self.job(receipt.body.id.clone()).await?.body;
            return replay(receipt.body, job);
        }
        self.reclaim(now).await?;
        for kind in DUE.into_iter().rev() {
            for (key, id) in self.ready_pointers(kind, now).await? {
                let Some(mut row) = self.candidate(kind, &key, id).await? else {
                    continue;
                };
                let old = row.body.pointer();
                if replay_finished && matches!(row.body.job.task, JobTask::External { .. }) {
                    continue;
                }
                let generation =
                    Self::apply_claim(&mut row.body, &worker, credential, duration, now)?;
                let receipt = ClaimReceipt {
                    id: row.body.job.id.clone(),
                    worker: worker.clone(),
                    duration,
                    generation,
                    local: replay_finished,
                };
                let write = self.insert("claims", request.clone(), receipt)?;
                match self.save(row, old, true, Some(write)).await {
                    Ok(job) => return Ok(Some(job)),
                    Err(Error::VersionConflict | Error::Conflict | Error::NotFound) => {
                        if let Some(receipt) =
                            self.get::<ClaimReceipt>("claims", request.clone()).await?
                        {
                            let job = self.job(receipt.body.id.clone()).await?.body;
                            return replay(receipt.body, job);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(None)
    }

    fn apply_claim(
        row: &mut StoredJob,
        worker: &str,
        credential: &str,
        duration: u32,
        now: i64,
    ) -> Result<u16> {
        let job = &mut row.job;
        if row.cycle_attempts >= job.max_attempts {
            return Err(Error::Layout("invalid durable job attempt count".into()));
        }
        let generation = job.attempts.checked_add(1).ok_or(Error::VersionConflict)?;
        job.attempts = generation;
        job.state = JobState::Leased;
        job.updated_at_ms = now;
        job.lease = Some(JobLease {
            worker_id: worker.to_owned(),
            generation,
            expires_at_ms: add_ms(now, duration)?,
        });
        row.cycle_attempts += 1;
        row.lease_credential = Some(credential.to_owned());
        row.last_work = None;
        row.last_retry = None;
        Ok(generation)
    }

    fn authorize_lease(&self, row: &StoredJob, generation: u16, now: i64) -> Result<()> {
        if row.job.state != JobState::Leased
            || row
                .job
                .lease
                .as_ref()
                .is_none_or(|lease| lease.generation != generation || lease.expires_at_ms <= now)
        {
            return Err(Error::VersionConflict);
        }
        if row.lease_credential.as_deref() != Some(self.tenant.credential_id()) {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    async fn renew(&self, id: String, generation: u16, expires: i64, now: i64) -> Result<Job> {
        let mut row = self.job(id).await?;
        let old = row.body.pointer();
        if self.apply_renewal(&mut row.body, generation, expires, now)? {
            return self.save(row, old, true, None).await;
        }
        Ok(row.body.job)
    }

    fn apply_renewal(
        &self,
        row: &mut StoredJob,
        generation: u16,
        expires: i64,
        now: i64,
    ) -> Result<bool> {
        self.authorize_lease(row, generation, now)?;
        let lease = row.job.lease.as_mut().expect("authorized lease");
        if expires == lease.expires_at_ms {
            return Ok(false);
        }
        if expires < lease.expires_at_ms || expires > add_ms(now, MAX_LEASE_MS)? {
            return Err(Error::Invalid("job lease extension is out of bounds"));
        }
        lease.expires_at_ms = expires;
        row.job.updated_at_ms = now;
        Ok(true)
    }

    async fn finish(
        &self,
        id: String,
        generation: u16,
        completion: Completion,
        now: i64,
    ) -> Result<Job> {
        completion.validate()?;
        let mut row = self.job(id).await?;
        let old = row.body.pointer();
        if self.apply_completion(&mut row.body, generation, completion, now)? {
            return self.save(row, old, true, None).await;
        }
        Ok(row.body.job)
    }

    fn apply_completion(
        &self,
        row: &mut StoredJob,
        generation: u16,
        completion: Completion,
        now: i64,
    ) -> Result<bool> {
        let digest = fingerprint(b"relaydb:jobs:finish:v1", (generation, &completion))?;
        if let Some(receipt) = &row.last_work
            && receipt.fingerprint == digest
        {
            return if receipt.credential == self.tenant.credential_id() {
                Ok(false)
            } else {
                Err(Error::Forbidden)
            };
        }
        self.authorize_lease(row, generation, now)?;
        match completion {
            Completion::Success(result) => {
                row.release();
                row.job.state = JobState::Completed;
                row.job.result = Some(result);
                row.job.failure = None;
            }
            Completion::Failure { failure, retryable } => {
                row.retry_or_fail(now, failure, retryable)?
            }
        }
        row.job.updated_at_ms = now;
        row.last_work = Some(WorkReceipt {
            credential: self.tenant.credential_id().to_owned(),
            fingerprint: digest,
        });
        Ok(true)
    }

    async fn cancel(&self, id: String, now: i64) -> Result<Job> {
        let mut row = self.job(id).await?;
        if !row.body.job.state.active() {
            return Ok(row.body.job);
        }
        let old = row.body.pointer();
        row.body.release();
        row.body.job.state = JobState::Cancelled;
        row.body.job.updated_at_ms = now;
        row.body.last_work = None;
        self.save(row, old, true, None).await
    }

    async fn retry(&self, id: String, failed_attempt: u16, now: i64) -> Result<Job> {
        let mut row = self.job(id).await?;
        if row.body.job.workflow_id.is_some() {
            return Err(Error::VersionConflict);
        }
        if row.body.job.state == JobState::Queued && row.body.last_retry == Some(failed_attempt) {
            return Ok(row.body.job);
        }
        if row.body.job.state != JobState::Failed
            || row.body.job.attempts != failed_attempt
            || row.body.manual_retries == MAX_MANUAL_RETRIES
            || row.body.job.terminal_payloads_retired_at_ms.is_some()
        {
            return Err(Error::VersionConflict);
        }
        row.body.manual_retries += 1;
        row.body.cycle_attempts = 0;
        row.body.job.state = JobState::Queued;
        row.body.job.updated_at_ms = now;
        row.body.job.run_at_ms = now;
        row.body.last_work = None;
        row.body.last_retry = Some(failed_attempt);
        self.save(row, None, false, None).await
    }

    async fn perform(&self, task: &JobTask) -> Result<Value> {
        match task {
            JobTask::External { .. } => Err(Error::Invalid("external job requires a handler")),
            JobTask::Verify { payload } => {
                Ok(json!({"sha256": fingerprint(b"relaydb:jobs:verify:v1", payload)?}))
            }
            JobTask::PurgeExpiredMemory { limit } => {
                let operation = PersistentMemoryRequest::PurgeExpired {
                    after: None,
                    limit: Some(*limit),
                };
                let result = self
                    .tenant
                    .persistent_memory(self.collection.to_owned(), MemoryScope::Shared, operation)
                    .await?;
                match result {
                    PersistentMemoryResult::Purged {
                        count, complete, ..
                    } => Ok(json!({"purged": count, "complete": complete})),
                    _ => Err(Error::Layout("unexpected memory expiry result".into())),
                }
            }
        }
    }

    async fn run_once(&self, worker: String, key: String, now: i64) -> Result<Option<Job>> {
        let _worker = self
            .tenant
            .db
            .job_worker
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let Some(job) = self.claim(worker, key, 30_000, now, true).await? else {
            return Ok(None);
        };
        let Some(generation) = job.lease.as_ref().map(|lease| lease.generation) else {
            return Ok(Some(job));
        };
        self.execute_leased(job, generation).await.map(Some)
    }

    async fn execute_leased(&self, job: Job, generation: u16) -> Result<Job> {
        let completion = self.leased_handler_completion(&job, generation).await?;
        for _ in 0..COMPLETION_ATTEMPTS {
            match self
                .finish(job.id.clone(), generation, completion.clone(), now_ms()?)
                .await
            {
                Ok(done) => return Ok(done),
                Err(Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn leased_handler_completion(&self, job: &Job, generation: u16) -> Result<Completion> {
        self.authorize_lease(&self.job(job.id.clone()).await?.body, generation, now_ms()?)?;
        let completion =
            match crate::with_request_deadline(Duration::from_secs(5), self.perform(&job.task))
                .await
            {
                Ok(result) => Completion::Success(result),
                Err(
                    error @ (Error::WriteOutcomeUnknown
                    | Error::WorkerStopped
                    | Error::Forbidden
                    | Error::Unauthorized),
                ) => return Err(error),
                Err(error) => Completion::Failure {
                    failure: JobFailure {
                        code: "HANDLER_FAILED".into(),
                        detail: None,
                    },
                    retryable: matches!(
                        error,
                        Error::Overloaded
                            | Error::GraphOverload(_)
                            | Error::DeadlineExceeded
                            | Error::VersionConflict
                    ),
                },
            };
        Ok(completion)
    }

    async fn run(self, request: JobRequest) -> Result<JobResponse> {
        let now = now_ms()?;
        match request {
            JobRequest::Enqueue { spec } => self.enqueue(spec, now).await.map(record),
            JobRequest::EnqueueMany { specs } => Ok(JobResponse::Batch {
                jobs: self.enqueue_many(specs, now).await?,
            }),
            JobRequest::Inspect { id } => Ok(record(self.job(id).await?.body.job)),
            JobRequest::List { after, limit } => {
                if !(1..=MAX_PAGE).contains(&limit) {
                    return Err(Error::Invalid("job page limit must be 1 to 16"));
                }
                if let Some(id) = &after {
                    validate_job_id(id)?;
                }
                let rows = self
                    .list("jobs", after.unwrap_or_default(), limit + 1)
                    .await?;
                let more = rows.len() > limit as usize;
                let jobs: Vec<Job> = rows
                    .into_iter()
                    .take(limit as usize)
                    .map(|row| Ok(Row::<StoredJob>::decode(row)?.body.job))
                    .collect::<Result<_>>()?;
                let next_after = more.then(|| jobs.last().expect("nonempty job page").id.clone());
                Ok(JobResponse::Page { jobs, next_after })
            }
            JobRequest::Claim {
                worker_id,
                claim_key,
                lease_ms,
            } => Ok(JobResponse::Claim {
                job: self
                    .claim(worker_id, claim_key, lease_ms, now, false)
                    .await?
                    .map(Box::new),
            }),
            JobRequest::ClaimMany {
                worker_id,
                claim_key,
                lease_ms,
                limit,
            } => Ok(JobResponse::Batch {
                jobs: self
                    .claim_many(worker_id, claim_key, lease_ms, limit, now)
                    .await?,
            }),
            JobRequest::Renew {
                id,
                generation,
                expires_at_ms,
            } => self
                .renew(id, generation, expires_at_ms, now)
                .await
                .map(record),
            JobRequest::RenewMany { renewals } => Ok(JobResponse::Batch {
                jobs: self.renew_many(renewals).await?,
            }),
            JobRequest::Complete {
                id,
                generation,
                result,
            } => self
                .finish(id, generation, Completion::Success(result), now)
                .await
                .map(record),
            JobRequest::CompleteMany { completions } => Ok(JobResponse::Batch {
                jobs: self.complete_many(completions).await?,
            }),
            JobRequest::Fail {
                id,
                generation,
                failure,
                retryable,
            } => self
                .finish(
                    id,
                    generation,
                    Completion::Failure { failure, retryable },
                    now,
                )
                .await
                .map(record),
            JobRequest::Cancel { id } => self.cancel(id, now).await.map(record),
            JobRequest::Retry { id, failed_attempt } => {
                self.retry(id, failed_attempt, now).await.map(record)
            }
            JobRequest::RunOnce {
                worker_id,
                claim_key,
            } => Ok(JobResponse::Claim {
                job: self
                    .run_once(worker_id, claim_key, now)
                    .await?
                    .map(Box::new),
            }),
            JobRequest::WorkflowEnqueue { spec } => Ok(workflow::response(
                self.enqueue_workflow(spec, now, false).await?,
            )),
            JobRequest::WorkflowEnqueueObserved { spec } => Ok(workflow::response(
                self.enqueue_workflow(spec, now, true).await?,
            )),
            JobRequest::WorkflowInspect { id } => {
                Ok(workflow::response(self.inspect_workflow(id).await?))
            }
            JobRequest::WorkflowAdvance { id } => Ok(workflow::response(
                self.advance_workflow(id, now, false).await?,
            )),
            JobRequest::WorkflowCancel { id } => Ok(workflow::response(
                self.advance_workflow(id, now, true).await?,
            )),
            #[cfg(feature = "agent-task-checkpoints")]
            JobRequest::TaskCheckpoint { request } => Ok(JobResponse::TaskCheckpoint {
                checkpoint: Box::new(Box::pin(self.task_checkpoint(request, now)).await?),
            }),
            #[cfg(feature = "agent-tool-execution")]
            JobRequest::ToolExecution { request } => Ok(JobResponse::ToolExecution {
                response: Box::new(Box::pin(self.tool_execution(request, now)).await?),
            }),
            #[cfg(feature = "agent-inbox")]
            JobRequest::AgentInbox { request } => Ok(JobResponse::AgentInbox {
                result: Box::new(self.agent_inbox(request, now).await?),
            }),
        }
    }
}

fn reserve_active(quota: &mut Quota, task_bytes: u32) -> Result<()> {
    let active = reserve(quota.active, 1, MAX_ACTIVE)?;
    let bytes = reserve(quota.active_bytes, task_bytes, MAX_ACTIVE_BYTES)?;
    quota.active = active;
    quota.active_bytes = bytes;
    Ok(())
}

fn reserve_new(quota: &mut Quota, task_bytes: u32) -> Result<()> {
    let retained = reserve(quota.retained, 1, MAX_RETAINED)?;
    let retained_bytes = reserve(quota.retained_bytes, task_bytes, MAX_RETAINED_BYTES)?;
    reserve_active(quota, task_bytes)?;
    quota.retained = retained;
    quota.retained_bytes = retained_bytes;
    Ok(())
}

fn release_active(quota: &mut Quota, task_bytes: u32) -> Result<()> {
    let active = quota
        .active
        .checked_sub(1)
        .ok_or_else(|| Error::Layout("durable job quota is inconsistent".into()))?;
    let bytes = quota
        .active_bytes
        .checked_sub(task_bytes)
        .ok_or_else(|| Error::Layout("durable job byte quota is inconsistent".into()))?;
    quota.active = active;
    quota.active_bytes = bytes;
    Ok(())
}

fn reserve(current: u32, added: u32, max: u32) -> Result<u32> {
    current
        .checked_add(added)
        .filter(|next| *next <= max)
        .ok_or(Error::Overloaded)
}

#[cfg(test)]
#[test]
fn rejects_queue_count_and_byte_overruns_without_changing_counters() {
    let mut quota = Quota {
        active: MAX_ACTIVE - 1,
        active_bytes: MAX_ACTIVE_BYTES - 4,
        ..Default::default()
    };
    assert!(matches!(
        reserve_active(&mut quota, 5),
        Err(Error::Overloaded)
    ));
    assert_eq!(quota.active, MAX_ACTIVE - 1);
    reserve_active(&mut quota, 4).unwrap();
    assert!(matches!(
        reserve_active(&mut quota, 0),
        Err(Error::Overloaded)
    ));
    assert_eq!(quota.active_bytes, MAX_ACTIVE_BYTES);
    assert!(matches!(
        reserve(MAX_RETAINED, 1, MAX_RETAINED),
        Err(Error::Overloaded)
    ));
    assert!(matches!(
        reserve(MAX_RETAINED_BYTES, 1, MAX_RETAINED_BYTES),
        Err(Error::Overloaded)
    ));
}

#[derive(Clone, Serialize)]
enum Completion {
    Success(Value),
    Failure {
        failure: JobFailure,
        retryable: bool,
    },
}

impl Completion {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Success(result) if encoded_size(result)? > MAX_REPLY => {
                Err(Error::Invalid("job result exceeds 1 KiB"))
            }
            Self::Failure { failure, .. } => {
                validate_name(&failure.code)?;
                if failure
                    .detail
                    .as_ref()
                    .is_some_and(|detail| detail.len() > MAX_FAILURE)
                {
                    return Err(Error::Invalid("job failure detail exceeds 512 bytes"));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}
