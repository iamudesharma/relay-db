//! Explicitly scoped, bounded execution over the existing workflow and job records.
use super::*;
use crate::{EventFilter, StreamCursor};

pub(super) const MAX_SCAN: u32 = 8;
const HANDLER_LEASE_MS: u32 = 30_000;
const MIN_RETENTION_MS: i64 = 1_000;
const MAX_RETENTION_MS: i64 = 10 * 365 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowTickOptions {
    pub worker_id: String,
    #[serde(default)]
    pub retain_terminal_ms: Option<i64>,
    /// Commit a built-in completion and its related workflow changes together.
    #[serde(default)]
    pub batch_reconciliation: bool,
    /// Advance one registered trigger using the same bounded runtime tick.
    #[cfg(feature = "workflow-event-triggers")]
    #[serde(default)]
    pub event_triggers: bool,
}

impl WorkflowTickOptions {
    pub fn new(worker_id: String) -> Self {
        Self {
            worker_id,
            retain_terminal_ms: None,
            batch_reconciliation: false,
            #[cfg(feature = "workflow-event-triggers")]
            event_triggers: false,
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.worker_id)?;
        if self
            .retain_terminal_ms
            .is_some_and(|age| !(MIN_RETENTION_MS..=MAX_RETENTION_MS).contains(&age))
        {
            return Err(Error::Invalid(
                "terminal retention must be 1 second to 10 years",
            ));
        }
        Ok(())
    }
}

/// A round-robin discovery hint. The stored workflows remain the source of truth.
#[derive(Debug, Default)]
pub struct WorkflowCursor {
    scope: Option<(String, String, String)>,
    workflows_after: String,
    terminal_jobs_after: String,
    schedules_after: String,
    #[cfg(feature = "workflow-event-triggers")]
    triggers_after: String,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct WorkflowTick {
    pub scanned_workflows: u32,
    pub reconciled_workflows: u32,
    pub handled_jobs: u32,
    pub scheduled_workflows: u32,
    pub schedule_refusals: u32,
    pub reclaimed_leases: u32,
    pub retired_workflows: u32,
    pub retired_jobs: u32,
    pub wrapped_workflows: bool,
    #[cfg(feature = "workflow-event-triggers")]
    #[serde(skip_serializing_if = "super::is_zero")]
    pub triggered_workflows: u32,
}

#[derive(Debug, Serialize)]
pub struct WorkflowWatchSnapshot {
    pub workflow: Workflow,
    pub cursor: StreamCursor,
    pub filter: EventFilter,
}

impl Tenant<'_> {
    /// Reconcile one page and run at most one built-in handler in this scope.
    pub async fn advance_workflows(
        &self,
        collection: &str,
        options: &WorkflowTickOptions,
        cursor: &mut WorkflowCursor,
    ) -> Result<WorkflowTick> {
        validate_name(collection)?;
        options.validate()?;
        self.authorize(true, Some(collection))?;
        let scope = (self.id(), self.partition_id(), collection);
        if let Some((tenant, partition, previous)) = &cursor.scope {
            if scope != (tenant.as_str(), partition.as_str(), previous.as_str()) {
                return Err(Error::Invalid(
                    "workflow discovery cursor belongs to another scope",
                ));
            }
        } else {
            cursor.scope = Some((scope.0.into(), scope.1.into(), scope.2.into()));
        }
        let _admission = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        #[cfg(feature = "native-storage")]
        let _reserved = self.reserve_native_request((2 * MAX_STEPS + 1) * DECODED_JOB_BOUND)?;
        let store = Store {
            tenant: self,
            collection,
        };
        let outcome = store.workflow_tick(options, cursor).await?;
        self.check_live()?;
        Ok(outcome)
    }

    /// Obtain initial status and a matching partition cursor for an observed workflow.
    pub async fn workflow_watch_snapshot(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<WorkflowWatchSnapshot> {
        validate_name(collection)?;
        validate_job_id(id)?;
        self.authorize(false, Some(collection))?;
        let _admission = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        #[cfg(feature = "native-storage")]
        let _reserved = self.reserve_native_request((MAX_STEPS + 1) * DECODED_JOB_BOUND)?;
        let store = Store {
            tenant: self,
            collection,
        };
        for _ in 0..COMPLETION_ATTEMPTS {
            let cursor = self.event_head().await?;
            let (row, jobs) = store
                .workflow_snapshot(id.to_owned())
                .await?
                .ok_or(Error::NotFound)?;
            if !row.body.observe_status {
                return Err(Error::Invalid(
                    "workflow status observation was not enabled",
                ));
            }
            if cursor == self.event_head().await? {
                let workflow =
                    store.workflow_view(id.to_owned(), &row.body, jobs.iter().map(|job| &job.body));
                let filter = EventFilter {
                    collection: Some(collection.to_owned()),
                    record_id: Some(id.to_owned()),
                    topic: Some(crate::events::WORKFLOW_STATUS_TOPIC.into()),
                    ..EventFilter::default()
                };
                return Ok(WorkflowWatchSnapshot {
                    workflow,
                    cursor,
                    filter,
                });
            }
        }
        Err(Error::ResyncRequired)
    }
}

fn unavailable(error: &Error) -> bool {
    matches!(
        error,
        Error::VersionConflict | Error::Conflict | Error::NotFound
    )
}

enum StepAction {
    Idle,
    Handled { reconciled: bool },
    Reclaimed,
}

impl Store<'_, '_> {
    async fn workflow_tick(
        &self,
        options: &WorkflowTickOptions,
        cursor: &mut WorkflowCursor,
    ) -> Result<WorkflowTick> {
        let mut result = WorkflowTick::default();
        match self.activate_schedules(&mut cursor.schedules_after).await {
            Ok(scheduled) => result.scheduled_workflows = scheduled,
            // Existing steps can release capacity even when a recurring
            // template could not enqueue its next occurrence.
            Err(Error::Overloaded | Error::StorageFull) => result.schedule_refusals = 1,
            Err(error) => return Err(error),
        }
        let rows = self
            .list(WORKFLOWS, cursor.workflows_after.clone(), MAX_SCAN)
            .await?;
        let wrapped = rows.len() < MAX_SCAN as usize;
        let mut ran_at = None;
        let cutoff = options
            .retain_terminal_ms
            .map(|ms| now_ms().map(|now| now.saturating_sub(ms)))
            .transpose()?;
        for raw in rows {
            let id = raw.document.id.clone();
            let row: Row<StoredWorkflow> = Row::decode(raw)?;
            result.scanned_workflows += 1;
            if row.body.state == WorkflowState::Running {
                let workflow = self.advance_workflow(id.clone(), now_ms()?, false).await?;
                result.reconciled_workflows += 1;
                if ran_at.is_none() && workflow.state == WorkflowState::Running {
                    match self.run_workflow_step(&workflow, options).await? {
                        StepAction::Idle => {}
                        action => {
                            result.handled_jobs =
                                u32::from(matches!(action, StepAction::Handled { .. }));
                            result.reclaimed_leases =
                                u32::from(matches!(action, StepAction::Reclaimed));
                            if !matches!(action, StepAction::Handled { reconciled: true }) {
                                self.advance_workflow(id.clone(), now_ms()?, false).await?;
                            }
                            ran_at = Some(id.clone());
                        }
                    }
                }
            } else if result.retired_workflows == 0
                && row.body.terminal_payloads_retired_at_ms.is_none()
                && let Some(cutoff) = cutoff
                && row.body.updated_at_ms <= cutoff
            {
                let retired = self.retire_workflow(id.clone(), cutoff).await?;
                result.retired_workflows = u32::from(retired != 0);
                result.retired_jobs += retired;
            }
            cursor.workflows_after = id;
        }
        if let Some(after) = ran_at {
            // Resume after the workflow given the handler slot, even if all
            // remaining entries fit in this discovery page.
            cursor.workflows_after = after;
        } else if wrapped {
            cursor.workflows_after.clear();
            result.wrapped_workflows = true;
        }
        if let Some(cutoff) = cutoff {
            result.retired_jobs += self.retire_standalone(cursor, cutoff).await?;
        }
        #[cfg(feature = "workflow-event-triggers")]
        if options.event_triggers {
            result.triggered_workflows = self.advance_trigger(&mut cursor.triggers_after).await?;
        }
        Ok(result)
    }

    async fn run_workflow_step(
        &self,
        workflow: &Workflow,
        options: &WorkflowTickOptions,
    ) -> Result<StepAction> {
        let _worker = self
            .tenant
            .db
            .job_worker
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        for step in &workflow.steps {
            if !matches!(step.state, JobState::Queued | JobState::Leased) {
                continue;
            }
            let mut row = self.job(step.job_id.clone()).await?;
            if row.body.job.workflow_id.as_deref() != Some(workflow.id.as_str()) {
                return Err(Error::Layout(
                    "invalid durable workflow job association".into(),
                ));
            }
            let now = now_ms()?;
            let old = row.body.pointer();
            if row.body.job.state == JobState::Leased
                && row
                    .body
                    .job
                    .lease
                    .as_ref()
                    .is_some_and(|lease| lease.expires_at_ms <= now)
            {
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
                    Ok(_) => return Ok(StepAction::Reclaimed),
                    Err(error) if unavailable(&error) => continue,
                    Err(error) => return Err(error),
                }
            }
            if row.body.job.state != JobState::Queued
                || row.body.job.run_at_ms > now
                || matches!(row.body.job.task, JobTask::External { .. })
            {
                continue;
            }
            let generation = Self::apply_claim(
                &mut row.body,
                &options.worker_id,
                self.tenant.credential_id(),
                HANDLER_LEASE_MS,
                now,
            )?;
            // A scheduler has no external claim key. Its durable lease and
            // fencing generation recover an interrupted or lost reply.
            let job = match self.save(row, old, true, None).await {
                Ok(job) => job,
                Err(error) if unavailable(&error) => continue,
                Err(error) => return Err(error),
            };
            let result = if options.batch_reconciliation {
                self.complete_workflow_step(&workflow.id, &job, generation)
                    .await
            } else {
                self.execute_leased(job, generation).await.map(|_| ())
            };
            return match result {
                Ok(()) => Ok(StepAction::Handled {
                    reconciled: options.batch_reconciliation,
                }),
                Err(Error::VersionConflict) => Ok(StepAction::Handled { reconciled: false }),
                Err(error) => Err(error),
            };
        }
        Ok(StepAction::Idle)
    }

    async fn complete_workflow_step(&self, id: &str, job: &Job, generation: u16) -> Result<()> {
        let completion = self.leased_handler_completion(job, generation).await?;
        completion.validate()?;
        for _ in 0..COMPLETION_ATTEMPTS {
            let (mut row, mut jobs) = self
                .workflow_snapshot(id.to_owned())
                .await?
                .ok_or(Error::NotFound)?;
            if row.body.state != WorkflowState::Running {
                return Err(Error::VersionConflict);
            }
            let finished = jobs
                .iter_mut()
                .find(|candidate| candidate.body.job.id == job.id)
                .ok_or_else(|| Error::Layout("leased workflow job is missing".into()))?;
            let now = now_ms()?;
            let prior = finished.body.pointer();
            let mut writes = Vec::new();
            let mut finished_bytes = None;
            if self.apply_completion(&mut finished.body, generation, completion.clone(), now)? {
                self.stage_update(&mut writes, finished, prior)?;
                if !finished.body.job.state.active() {
                    finished_bytes = Some(finished.body.task_bytes);
                }
            }
            let (reconciliation, mut released) =
                self.stage_reconciliation(id, &mut row, &mut jobs, now, false)?;
            writes.extend(reconciliation);
            if writes.is_empty() {
                return Ok(());
            }
            released.extend(finished_bytes);
            self.stage_active_releases(&mut writes, released).await?;
            match self.commit(writes).await {
                Ok(()) => return Ok(()),
                Err(error) if unavailable(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn retire_standalone(&self, cursor: &mut WorkflowCursor, cutoff: i64) -> Result<u32> {
        let rows = self
            .list("jobs", cursor.terminal_jobs_after.clone(), MAX_SCAN)
            .await?;
        let wrapped = rows.len() < MAX_SCAN as usize;
        for raw in rows {
            let id = raw.document.id.clone();
            let mut row: Row<StoredJob> = Row::decode(raw)?;
            cursor.terminal_jobs_after = id;
            if row.body.job.workflow_id.is_some()
                || row.body.job.state.active()
                || row.body.job.terminal_payloads_retired_at_ms.is_some()
                || row.body.job.updated_at_ms > cutoff
            {
                continue;
            }
            let released = retire_payload(&mut row.body, now_ms()?)?;
            let mut mutations =
                vec![self.update("jobs", row.body.job.id.clone(), &row.body, row.version)?];
            self.stage_retirement_quota(&mut mutations, released)
                .await?;
            return match self.commit(mutations).await {
                Ok(()) => Ok(1),
                Err(error) if unavailable(&error) => Ok(0),
                Err(error) => Err(error),
            };
        }
        if wrapped {
            cursor.terminal_jobs_after.clear();
        }
        Ok(0)
    }

    async fn stage_retirement_quota(
        &self,
        writes: &mut Vec<Mutation>,
        released: u32,
    ) -> Result<()> {
        if released == 0 {
            return Ok(());
        }
        let mut quota = self
            .quota()
            .await?
            .ok_or_else(|| Error::Layout("durable job quota is missing".into()))?;
        quota.body.retained_bytes = quota
            .body
            .retained_bytes
            .checked_sub(released)
            .ok_or_else(|| Error::Layout("invalid retained durable job bytes".into()))?;
        writes.push(self.quota_write(quota.body, Some(quota.version))?);
        Ok(())
    }

    async fn retire_workflow(&self, id: String, cutoff: i64) -> Result<u32> {
        let Some((mut row, jobs)) = self.workflow_snapshot(id.clone()).await? else {
            return Ok(0);
        };
        if row.body.state == WorkflowState::Running
            || row.body.terminal_payloads_retired_at_ms.is_some()
            || row.body.updated_at_ms > cutoff
            || jobs.iter().any(|job| job.body.job.state.active())
        {
            return Ok(0);
        }
        let now = now_ms()?;
        row.body.terminal_payloads_retired_at_ms = Some(now);
        let mut writes = vec![self.update(WORKFLOWS, id, &row.body, row.version)?];
        let mut released = 0;
        let count = jobs.len() as u32;
        for mut job in jobs {
            released += retire_payload(&mut job.body, now)?;
            writes.push(self.update("jobs", job.body.job.id.clone(), &job.body, job.version)?);
        }
        self.stage_retirement_quota(&mut writes, released).await?;
        match self.commit(writes).await {
            Ok(()) => Ok(count),
            Err(error) if unavailable(&error) => Ok(0),
            Err(error) => Err(error),
        }
    }
}

fn retire_payload(stored: &mut StoredJob, now: i64) -> Result<u32> {
    let job = &mut stored.job;
    if let JobTask::Verify { payload } | JobTask::External { payload, .. } = &mut job.task {
        *payload = Value::Null;
    }
    job.result = None;
    if let Some(failure) = &mut job.failure {
        failure.detail = None;
    }
    job.terminal_payloads_retired_at_ms = Some(now);
    let new_bytes = u32::try_from(encoded_size(&job.task)?).map_err(|_| Error::Overloaded)?;
    // A one-character JSON value can be shorter than `null`. Keep its
    // existing conservative charge and release only positive differences.
    let released = stored.task_bytes.saturating_sub(new_bytes);
    stored.task_bytes -= released;
    Ok(released)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable_jobs::WorkflowScheduleSpec;

    #[tokio::test]
    async fn full_schedule_admission_does_not_block_current_workflow() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = crate::Options::new(dir.path());
        options.native_storage = !cfg!(feature = "sqlite-backend");
        let db = crate::Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("workflow-quota".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let steps = vec![WorkflowStepSpec {
            key: "verify".into(),
            dependencies: Vec::new(),
            task: JobTask::Verify {
                payload: json!("test"),
            },
            run_at_ms: None,
            priority: 0,
            max_attempts: 2,
            retry_delay_ms: 0,
        }];
        let queued = owner
            .durable_job(
                "flows".into(),
                JobRequest::WorkflowEnqueue {
                    spec: WorkflowSpec {
                        idempotency_key: "existing".into(),
                        steps: steps.clone(),
                        document: None,
                    },
                },
            )
            .await
            .unwrap();
        let JobResponse::Workflow { workflow } = queued else {
            panic!("expected queued workflow");
        };
        let scheduled = owner
            .schedule_workflow(
                "flows",
                WorkflowScheduleSpec {
                    idempotency_key: "arriving".into(),
                    steps,
                    first_at_ms: 0,
                    interval_ms: None,
                    observe_status: false,
                },
            )
            .await
            .unwrap();
        let store = Store {
            tenant: &owner,
            collection: "flows",
        };
        let mut quota = store.quota().await.unwrap().unwrap();
        // Fill the admission counter without allocating thousands of records
        // solely to reproduce the scheduler's full-quota ordering.
        quota.body.active = MAX_ACTIVE;
        store
            .commit(vec![
                store.quota_write(quota.body, Some(quota.version)).unwrap(),
            ])
            .await
            .unwrap();

        let options = WorkflowTickOptions::new("runtime".into());
        let mut cursor = WorkflowCursor::default();
        let tick = owner
            .advance_workflows("flows", &options, &mut cursor)
            .await
            .unwrap();
        assert_eq!(tick.schedule_refusals, 1);
        assert_eq!(tick.handled_jobs, 1);
        assert_eq!(
            store
                .inspect_workflow(workflow.id.clone())
                .await
                .unwrap()
                .state,
            WorkflowState::Completed
        );
        assert_eq!(
            owner
                .inspect_workflow_schedule("flows", &scheduled.id)
                .await
                .unwrap(),
            scheduled
        );
        assert_eq!(
            store.quota().await.unwrap().unwrap().body.active,
            MAX_ACTIVE - 1
        );
        db.close().await.unwrap();
    }
}
