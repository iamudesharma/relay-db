//! Schedule records and their workflow enqueue share one shard transaction.
use super::*;

const SCHEDULES: &str = "workflow-schedules";
const MAX_SCHEDULES: u32 = 64;
const MAX_TEMPLATE_BYTES: usize = 24 * 1024;
const MIN_INTERVAL_MS: i64 = 1_000;
const MAX_INTERVAL_MS: i64 = 365 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowScheduleSpec {
    pub idempotency_key: String,
    pub steps: Vec<WorkflowStepSpec>,
    /// The first eligible Unix timestamp in milliseconds.
    pub first_at_ms: i64,
    /// When absent this schedule is dispatched only once.
    pub interval_ms: Option<i64>,
    #[serde(default)]
    pub observe_status: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowScheduleState {
    Scheduled,
    Paused,
    Cancelled,
    Dispatched,
}

#[derive(Clone, Copy, Debug)]
pub enum WorkflowScheduleControl {
    Pause,
    Resume,
    Cancel,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct WorkflowSchedule {
    pub id: String,
    pub state: WorkflowScheduleState,
    pub interval_ms: Option<i64>,
    pub next_at_ms: Option<i64>,
    pub last_workflow_id: Option<String>,
    pub last_slot_ms: Option<i64>,
}

#[derive(Deserialize, Serialize)]
struct StoredSchedule {
    view: WorkflowSchedule,
    fingerprint: String,
    steps: Vec<WorkflowStepSpec>,
    observe_status: bool,
}

impl Tenant<'_> {
    /// Configure one durable one-shot or recurring workflow template.
    pub async fn schedule_workflow(
        &self,
        collection: &str,
        spec: WorkflowScheduleSpec,
    ) -> Result<WorkflowSchedule> {
        validate_name(collection)?;
        self.authorize(true, Some(collection))?;
        let _permit = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        #[cfg(feature = "native-storage")]
        let _reserved = self.reserve_native_request((MAX_STEPS + 1) * DECODED_JOB_BOUND)?;
        let candidate = Store {
            tenant: self,
            collection,
        }
        .create_schedule(spec)
        .await?;
        self.check_live()?;
        Ok(candidate)
    }

    pub async fn inspect_workflow_schedule(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<WorkflowSchedule> {
        validate_name(collection)?;
        validate_job_id(id)?;
        self.authorize(false, Some(collection))?;
        let _permit = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let store = Store {
            tenant: self,
            collection,
        };
        let row = store
            .get::<StoredSchedule>(SCHEDULES, id.to_owned())
            .await?
            .ok_or(Error::NotFound)?;
        self.check_live()?;
        Ok(row.body.view)
    }

    pub async fn control_workflow_schedule(
        &self,
        collection: &str,
        id: &str,
        control: WorkflowScheduleControl,
    ) -> Result<WorkflowSchedule> {
        validate_name(collection)?;
        validate_job_id(id)?;
        self.authorize(true, Some(collection))?;
        let _permit = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let store = Store {
            tenant: self,
            collection,
        };
        let status = store.change_schedule(id, control).await?;
        self.check_live()?;
        Ok(status)
    }
}

impl Store<'_, '_> {
    async fn create_schedule(&self, spec: WorkflowScheduleSpec) -> Result<WorkflowSchedule> {
        validate_name(&spec.idempotency_key)?;
        if spec.first_at_ms < 0
            || spec
                .interval_ms
                .is_some_and(|value| !(MIN_INTERVAL_MS..=MAX_INTERVAL_MS).contains(&value))
        {
            return Err(Error::Invalid(
                "workflow schedule timestamp or interval is out of bounds",
            ));
        }
        if encoded_size(&spec)? > MAX_TEMPLATE_BYTES {
            return Err(Error::Invalid("workflow schedule template exceeds 24 KiB"));
        }
        let id = fingerprint(
            b"relaydb:jobs:workflow-schedule-id:v1",
            &spec.idempotency_key,
        )?;
        let signature = fingerprint(b"relaydb:jobs:workflow-schedule-spec:v1", &spec)?;
        self.prepare_workflow(
            &id,
            signature.clone(),
            spec.steps.clone(),
            now_ms()?,
            spec.observe_status,
        )?;
        let stored = StoredSchedule {
            view: WorkflowSchedule {
                id: id.clone(),
                state: WorkflowScheduleState::Scheduled,
                interval_ms: spec.interval_ms,
                next_at_ms: Some(spec.first_at_ms),
                last_workflow_id: None,
                last_slot_ms: None,
            },
            fingerprint: signature,
            steps: spec.steps,
            observe_status: spec.observe_status,
        };
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some(prior) = self.get::<StoredSchedule>(SCHEDULES, id.clone()).await? {
                return if prior.body.fingerprint == stored.fingerprint {
                    Ok(prior.body.view)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            let (version, mut quota) = self
                .quota()
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            quota.schedules = reserve(quota.schedules, 1, MAX_SCHEDULES)?;
            let mutations = vec![
                self.insert(SCHEDULES, id.clone(), &stored)?,
                self.quota_write(quota, version)?,
            ];
            match self.commit(mutations).await {
                Ok(()) => return Ok(stored.view),
                Err(Error::Conflict | Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn change_schedule(
        &self,
        id: &str,
        control: WorkflowScheduleControl,
    ) -> Result<WorkflowSchedule> {
        use WorkflowScheduleState::{Cancelled, Dispatched, Paused, Scheduled};
        for _ in 0..COMPLETION_ATTEMPTS {
            let mut row = self
                .get::<StoredSchedule>(SCHEDULES, id.to_owned())
                .await?
                .ok_or(Error::NotFound)?;
            let state = row.body.view.state;
            let next = match (state, control) {
                (Cancelled | Dispatched, _) => state,
                (_, WorkflowScheduleControl::Cancel) => Cancelled,
                (_, WorkflowScheduleControl::Pause) => Paused,
                (_, WorkflowScheduleControl::Resume) => Scheduled,
            };
            if state == next {
                return Ok(row.body.view);
            }
            row.body.view.state = next;
            if next == Cancelled {
                row.body.view.next_at_ms = None;
                row.body.steps.clear();
            }
            match self
                .commit(vec![self.update(
                    SCHEDULES,
                    id.to_owned(),
                    &row.body,
                    row.version,
                )?])
                .await
            {
                Ok(()) => return Ok(row.body.view),
                Err(Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    pub(super) async fn activate_schedules(&self, after: &mut String) -> Result<u32> {
        let rows = self
            .list(SCHEDULES, after.clone(), super::runtime::MAX_SCAN)
            .await?;
        let wrapped = rows.len() < super::runtime::MAX_SCAN as usize;
        let now = now_ms()?;
        for raw in rows {
            let id = raw.document.id.clone();
            let row: Row<StoredSchedule> = Row::decode(raw)?;
            *after = id.clone();
            if row.body.view.id != id {
                return Err(Error::Layout("invalid workflow schedule identity".into()));
            }
            if row.body.view.state == WorkflowScheduleState::Scheduled
                && let Some(at) = row.body.view.next_at_ms
                && at <= now
            {
                return match self.dispatch_schedule(row, at, now).await {
                    Ok(()) => Ok(1),
                    Err(Error::VersionConflict | Error::Conflict | Error::NotFound) => Ok(0),
                    Err(error) => Err(error),
                };
            }
        }
        if wrapped {
            after.clear();
        }
        Ok(0)
    }

    async fn dispatch_schedule(
        &self,
        mut row: Row<StoredSchedule>,
        first_due: i64,
        now: i64,
    ) -> Result<()> {
        let interval = row.body.view.interval_ms;
        if first_due < 0
            || interval.is_some_and(|period| !(MIN_INTERVAL_MS..=MAX_INTERVAL_MS).contains(&period))
        {
            return Err(Error::Layout(
                "invalid durable workflow schedule interval".into(),
            ));
        }
        // Coalesce past intervals into the latest eligible slot. Project
        // from the persisted interval anchor even when restarting late.
        let slot = interval.map_or(first_due, |period| now - (now - first_due) % period);
        let id = &row.body.view.id;
        let workflow_id = fingerprint(b"relaydb:jobs:from-workflow-schedule:v1", (id, slot))?;
        let next = interval.and_then(|period| slot.checked_add(period));
        let steps = if next.is_some() {
            row.body.steps.clone()
        } else {
            row.body.view.state = WorkflowScheduleState::Dispatched;
            std::mem::take(&mut row.body.steps)
        };
        let spec = WorkflowSpec {
            idempotency_key: workflow_id.clone(),
            steps,
            document: None,
        };
        row.body.view.next_at_ms = next;
        row.body.view.last_slot_ms = Some(slot);
        row.body.view.last_workflow_id = Some(workflow_id.clone());
        let update = self.update(SCHEDULES, id.clone(), &row.body, row.version)?;
        self.enqueue_workflow_at(
            workflow_id,
            spec,
            now,
            row.body.observe_status,
            Some(update),
        )
        .await?;
        Ok(())
    }
}
