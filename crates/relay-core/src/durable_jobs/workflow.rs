//! Bounded dependency plans over the existing partition-local job queue.
use super::*;
use crate::request_deadline::RequestDeadline;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "workflow-runtime")]
#[path = "workflow_runtime.rs"]
mod runtime;
#[cfg(feature = "workflow-runtime")]
pub use runtime::{WorkflowCursor, WorkflowTick, WorkflowTickOptions, WorkflowWatchSnapshot};
#[cfg(feature = "workflow-runtime")]
#[path = "workflow_schedule.rs"]
mod schedule;
#[cfg(feature = "workflow-runtime")]
pub use schedule::{
    WorkflowSchedule, WorkflowScheduleControl, WorkflowScheduleSpec, WorkflowScheduleState,
};
#[cfg(feature = "workflow-event-triggers")]
#[path = "workflow_trigger.rs"]
mod trigger;
#[cfg(feature = "workflow-event-triggers")]
pub use trigger::{
    WorkflowTrigger, WorkflowTriggerControl, WorkflowTriggerEvent, WorkflowTriggerRequest,
    WorkflowTriggerSpec, WorkflowTriggerState,
};

const WORKFLOWS: &str = "workflows";
const FORMAT: u8 = 1;
pub(super) const MAX_STEPS: usize = 8;
const MAX_DEPENDENCIES: usize = 4;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowSpec {
    pub idempotency_key: String,
    pub steps: Vec<WorkflowStepSpec>,
    /// An optional document mutation in the same authorized collection.
    pub document: Option<Mutation>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowStepSpec {
    pub key: String,
    #[serde(default)]
    pub dependencies: Vec<String>,
    pub task: JobTask,
    pub run_at_ms: Option<i64>,
    #[serde(default)]
    pub priority: u8,
    #[serde(default = "default_attempts")]
    pub max_attempts: u8,
    #[serde(default)]
    pub retry_delay_ms: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowState {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorkflowStep {
    pub key: String,
    pub job_id: String,
    pub dependencies: Vec<String>,
    pub state: JobState,
    pub attempts: u16,
    pub failure: Option<JobFailure>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Workflow {
    pub definition_version: u8,
    pub id: String,
    pub tenant_id: String,
    pub partition_id: String,
    pub collection: String,
    pub state: WorkflowState,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_payloads_retired_at_ms: Option<i64>,
    pub steps: Vec<WorkflowStep>,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct WorkflowCapabilities {
    pub experimental: bool,
    pub definition_version: u8,
    pub max_steps: usize,
    pub max_dependencies_per_step: usize,
    pub max_request_bytes: usize,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub autonomous_runtime: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub event_triggers: bool,
}

pub(super) fn capabilities() -> WorkflowCapabilities {
    WorkflowCapabilities {
        experimental: true,
        definition_version: FORMAT,
        max_steps: MAX_STEPS,
        max_dependencies_per_step: MAX_DEPENDENCIES,
        max_request_bytes: MAX_BATCH_REQUEST_BYTES,
        autonomous_runtime: cfg!(feature = "workflow-runtime"),
        event_triggers: cfg!(feature = "workflow-event-triggers"),
    }
}

pub(super) fn response(workflow: Workflow) -> JobResponse {
    JobResponse::Workflow {
        workflow: Box::new(workflow),
    }
}

#[derive(Deserialize, Serialize)]
struct PlanStep {
    key: String,
    job_id: String,
    dependencies: Vec<usize>,
}

#[derive(Deserialize, Serialize)]
struct StoredWorkflow {
    definition_version: u8,
    fingerprint: String,
    state: WorkflowState,
    steps: Vec<PlanStep>,
    created_at_ms: i64,
    updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    observe_status: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    terminal_payloads_retired_at_ms: Option<i64>,
}

type WorkflowSnapshot = (Row<StoredWorkflow>, Vec<Row<StoredJob>>);

fn plan(steps: Vec<WorkflowStepSpec>) -> Result<BTreeMap<String, WorkflowStepSpec>> {
    if !(1..=MAX_STEPS).contains(&steps.len()) {
        return Err(Error::Invalid("durable workflow must contain 1 to 8 steps"));
    }
    let mut pending = BTreeMap::new();
    for step in steps {
        validate_name(&step.key)?;
        if step.dependencies.len() > MAX_DEPENDENCIES {
            return Err(Error::Invalid("workflow step exceeds four dependencies"));
        }
        let mut seen = BTreeSet::new();
        for dependency in &step.dependencies {
            validate_name(dependency)?;
            if !seen.insert(dependency) {
                return Err(Error::Invalid("duplicate workflow dependency"));
            }
        }
        if pending.insert(step.key.clone(), step).is_some() {
            return Err(Error::Invalid("duplicate workflow step"));
        }
    }
    if pending
        .values()
        .flat_map(|step| &step.dependencies)
        .any(|dependency| !pending.contains_key(dependency))
    {
        return Err(Error::Invalid("workflow dependency does not name a step"));
    }
    Ok(pending)
}

fn mutation_collection(mutation: &Mutation) -> &str {
    match mutation {
        Mutation::Insert { collection, .. }
        | Mutation::Update { collection, .. }
        | Mutation::Upsert { collection, .. }
        | Mutation::CompareAndSwap { collection, .. }
        | Mutation::Delete { collection, .. } => collection,
    }
}

impl Store<'_, '_> {
    fn workflow_view<'a>(
        &self,
        id: String,
        row: &StoredWorkflow,
        jobs: impl Iterator<Item = &'a StoredJob>,
    ) -> Workflow {
        Workflow {
            definition_version: row.definition_version,
            id,
            tenant_id: self.tenant.id().to_owned(),
            partition_id: self.tenant.partition_id().to_owned(),
            collection: self.collection.to_owned(),
            state: row.state,
            created_at_ms: row.created_at_ms,
            updated_at_ms: row.updated_at_ms,
            terminal_payloads_retired_at_ms: row.terminal_payloads_retired_at_ms,
            steps: row
                .steps
                .iter()
                .zip(jobs)
                .map(|(step, job)| WorkflowStep {
                    key: step.key.clone(),
                    job_id: step.job_id.clone(),
                    dependencies: step
                        .dependencies
                        .iter()
                        .map(|&index| row.steps[index].key.clone())
                        .collect(),
                    state: job.job.state,
                    attempts: job.job.attempts,
                    failure: job.job.failure.clone(),
                })
                .collect(),
        }
    }

    fn prepare_workflow(
        &self,
        id: &str,
        digest: String,
        steps: Vec<WorkflowStepSpec>,
        now: i64,
        observe_status: bool,
    ) -> Result<(StoredWorkflow, Vec<StoredJob>)> {
        let mut pending = plan(steps)?;
        let mut order = BTreeMap::new();
        let mut jobs = Vec::new();
        let mut steps = Vec::new();
        while !pending.is_empty() {
            let key = pending
                .iter()
                .find(|(_, node)| {
                    node.dependencies
                        .iter()
                        .all(|dependency| order.contains_key(dependency))
                })
                .map(|(key, _)| key.clone())
                .ok_or(Error::Invalid("workflow dependencies contain a cycle"))?;
            let node = pending.remove(&key).expect("step selected from pending");
            let job_id = fingerprint(b"relaydb:jobs:workflow-step:v1", (id, &key))?;
            let mut job = self.new_job(
                JobSpec {
                    idempotency_key: job_id.clone(),
                    task: node.task,
                    run_at_ms: node.run_at_ms,
                    priority: node.priority,
                    max_attempts: node.max_attempts,
                    retry_delay_ms: node.retry_delay_ms,
                },
                now,
            )?;
            let dependencies: Vec<usize> = node
                .dependencies
                .iter()
                .map(|dependency| order[dependency])
                .collect();
            order.insert(key.clone(), jobs.len());
            job.job.id = job_id.clone();
            job.job.workflow_id = Some(id.into());
            if !dependencies.is_empty() {
                job.job.state = JobState::Blocked;
            }
            steps.push(PlanStep {
                key,
                job_id,
                dependencies,
            });
            jobs.push(job);
        }
        let workflow = StoredWorkflow {
            definition_version: FORMAT,
            fingerprint: digest,
            state: WorkflowState::Running,
            steps,
            created_at_ms: now,
            updated_at_ms: now,
            observe_status,
            terminal_payloads_retired_at_ms: None,
        };
        Ok((workflow, jobs))
    }

    async fn workflow_snapshot(&self, id: String) -> Result<Option<WorkflowSnapshot>> {
        let workflows = self.namespace(WORKFLOWS);
        let jobs = self.namespace("jobs");
        let deadline = RequestDeadline::current();
        self.with_job_snapshot(move |snapshot| {
            let Some(raw) = snapshot.get(&workflows, &id)? else {
                return Ok(None);
            };
            let row: Row<StoredWorkflow> = Row::decode(raw)?;
            if row.body.definition_version != FORMAT
                || !(1..=MAX_STEPS).contains(&row.body.steps.len())
                || row.body.steps.iter().enumerate().any(|(index, step)| {
                    step.dependencies.len() > MAX_DEPENDENCIES
                        || step
                            .dependencies
                            .iter()
                            .any(|&predecessor| predecessor >= index)
                })
            {
                return Err(Error::Layout("invalid durable workflow plan".into()));
            }
            let ids = row
                .body
                .steps
                .iter()
                .map(|step| step.job_id.clone())
                .collect::<Vec<_>>();
            let mut check = || deadline.as_ref().map_or(Ok(()), RequestDeadline::check);
            let jobs = snapshot
                .get_many(&jobs, &ids, &mut check)?
                .into_iter()
                .zip(ids)
                .map(|(raw, job_id)| {
                    let raw =
                        raw.ok_or_else(|| Error::Layout("durable workflow job is missing".into()))?;
                    let job: Row<StoredJob> = Row::decode(raw)?;
                    if job.body.job.workflow_id.as_deref() != Some(id.as_str())
                        || job.body.job.id != job_id
                    {
                        return Err(Error::Layout(
                            "invalid durable workflow job association".into(),
                        ));
                    }
                    Ok(job)
                })
                .collect::<Result<_>>()?;
            Ok(Some((row, jobs)))
        })
        .await
    }

    pub(super) async fn enqueue_workflow(
        &self,
        spec: WorkflowSpec,
        now: i64,
        observe_status: bool,
    ) -> Result<Workflow> {
        let id = fingerprint(b"relaydb:jobs:workflow-id:v1", &spec.idempotency_key)?;
        self.enqueue_workflow_at(id, spec, now, observe_status, None)
            .await
            .map(|(workflow, _)| workflow)
    }

    async fn enqueue_workflow_at(
        &self,
        id: String,
        spec: WorkflowSpec,
        now: i64,
        observe_status: bool,
        source_checkpoint: Option<Mutation>,
    ) -> Result<(Workflow, bool)> {
        validate_name(&spec.idempotency_key)?;
        if spec
            .document
            .as_ref()
            .is_some_and(|document| mutation_collection(document) != self.collection)
        {
            return Err(Error::Forbidden);
        }
        let domain = if observe_status {
            b"relaydb:jobs:observed-workflow-spec:v1".as_slice()
        } else {
            b"relaydb:jobs:workflow-spec:v1".as_slice()
        };
        let digest = fingerprint(domain, &spec)?;
        let (workflow, jobs) =
            self.prepare_workflow(&id, digest, spec.steps, now, observe_status)?;
        let draft = self.workflow_view(id.clone(), &workflow, jobs.iter());
        let mut conflict = Error::VersionConflict;
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some((prior, jobs)) = self.workflow_snapshot(id.clone()).await? {
                if prior.body.fingerprint != workflow.fingerprint {
                    return Err(Error::IdempotencyConflict);
                }
                return Ok((
                    self.workflow_view(id, &prior.body, jobs.iter().map(|row| &row.body)),
                    false,
                ));
            }
            let (version, mut quota) = self
                .quota()
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            let mut writes = vec![self.insert(WORKFLOWS, id.clone(), &workflow)?];
            for job in &jobs {
                reserve_new(&mut quota, job.task_bytes)?;
                self.stage_enqueue(&mut writes, job)?;
            }
            writes.push(self.quota_write(quota, version)?);
            writes.extend(spec.document.clone());
            if workflow.observe_status {
                writes.push(self.workflow_status(&id, workflow.state));
            }
            writes.extend(source_checkpoint.clone());
            match self.commit(writes).await {
                Ok(()) => return Ok((draft, true)),
                Err(error @ (Error::Conflict | Error::VersionConflict)) => conflict = error,
                Err(error) => return Err(error),
            }
        }
        Err(conflict)
    }

    pub(super) async fn inspect_workflow(&self, id: String) -> Result<Workflow> {
        validate_job_id(&id)?;
        let (row, jobs) = self
            .workflow_snapshot(id.clone())
            .await?
            .ok_or(Error::NotFound)?;
        Ok(self.workflow_view(id, &row.body, jobs.iter().map(|row| &row.body)))
    }

    #[cfg(feature = "agent-task-checkpoints")]
    pub(super) async fn require_checkpoint_workflow(&self, id: &str) -> Result<()> {
        validate_job_id(id)?;
        self.get::<StoredWorkflow>(WORKFLOWS, id.to_owned())
            .await?
            .ok_or(Error::NotFound)?;
        Ok(())
    }

    fn workflow_status(&self, id: &str, state: WorkflowState) -> Mutation {
        Mutation::Upsert {
            collection: self.namespace("workflow-status"),
            document: Document {
                id: id.to_owned(),
                body: json!({"conversation_id": state}),
            },
        }
    }

    pub(super) async fn advance_workflow(
        &self,
        id: String,
        now: i64,
        cancel: bool,
    ) -> Result<Workflow> {
        validate_job_id(&id)?;
        for _ in 0..COMPLETION_ATTEMPTS {
            let (mut row, mut jobs) = self
                .workflow_snapshot(id.clone())
                .await?
                .ok_or(Error::NotFound)?;
            if row.body.state != WorkflowState::Running {
                return Ok(self.workflow_view(id, &row.body, jobs.iter().map(|row| &row.body)));
            }
            let (mut writes, released) =
                self.stage_reconciliation(&id, &mut row, &mut jobs, now, cancel)?;
            if writes.is_empty() {
                return Ok(self.workflow_view(id, &row.body, jobs.iter().map(|row| &row.body)));
            }
            self.stage_active_releases(&mut writes, released).await?;
            match self.commit(writes).await {
                Ok(()) => {
                    return Ok(self.workflow_view(id, &row.body, jobs.iter().map(|row| &row.body)));
                }
                Err(Error::Conflict | Error::VersionConflict | Error::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    fn stage_reconciliation(
        &self,
        id: &str,
        row: &mut Row<StoredWorkflow>,
        jobs: &mut [Row<StoredJob>],
        now: i64,
        cancel: bool,
    ) -> Result<(Vec<Mutation>, Vec<u32>)> {
        let cancelling = cancel && jobs.iter().any(|job| job.body.job.state.active());
        let mut writes = Vec::new();
        let mut released = Vec::new();
        for (index, step) in row.body.steps.iter().enumerate() {
            let state = jobs[index].body.job.state;
            if !state.active() {
                continue;
            }
            let dependency_states = || {
                step.dependencies
                    .iter()
                    .map(|&index| jobs[index].body.job.state)
            };
            let failed_dependency = state == JobState::Blocked
                && dependency_states()
                    .any(|state| matches!(state, JobState::Failed | JobState::Cancelled));
            let ready = state == JobState::Blocked
                && dependency_states().all(|state| state == JobState::Completed);
            if !cancelling && !failed_dependency && !ready {
                continue;
            }
            let job = &mut jobs[index];
            let old = job.body.pointer();
            if cancelling || failed_dependency {
                job.body.release();
                job.body.job.state = JobState::Cancelled;
                job.body.job.failure = Some(JobFailure {
                    code: (if cancelling {
                        "WORKFLOW_CANCELLED"
                    } else {
                        "DEPENDENCY_FAILED"
                    })
                    .into(),
                    detail: None,
                });
                job.body.last_work = None;
                released.push(job.body.task_bytes);
            } else {
                job.body.job.state = JobState::Queued;
            }
            job.body.job.updated_at_ms = now.max(job.body.job.updated_at_ms);
            self.stage_update(&mut writes, job, old)?;
        }
        let next = if cancelling {
            WorkflowState::Cancelled
        } else if jobs.iter().any(|job| job.body.job.state.active()) {
            WorkflowState::Running
        } else if jobs
            .iter()
            .all(|job| job.body.job.state == JobState::Completed)
        {
            WorkflowState::Completed
        } else {
            WorkflowState::Failed
        };
        if !writes.is_empty() || next != row.body.state {
            row.body.state = next;
            row.body.updated_at_ms = now.max(row.body.updated_at_ms);
            writes.push(self.update(WORKFLOWS, id.to_owned(), &row.body, row.version)?);
            if row.body.observe_status {
                writes.push(self.workflow_status(id, next));
            }
        }
        Ok((writes, released))
    }
}
