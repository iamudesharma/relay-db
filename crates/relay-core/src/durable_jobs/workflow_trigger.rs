//! Partition-local durable event triggers and their atomic workflow checkpoints.
use super::*;
use crate::{ChangeEvent, EventFilter, StreamCursor, VoiceLifecycleTransition};

const TRIGGERS: &str = "workflow-triggers";
const TRIGGER_QUOTA: &str = "workflow-trigger-quota";
const QUOTA_RECORD: &str = "v1";
const TRIGGER_FORMAT: u8 = 1;
const MAX_TRIGGERS: u32 = 16;
const MAX_TRIGGER_BYTES: usize = 16 * 1024;
const EVENT_PAGE: u32 = 8;
const DISCOVERY_PAGE: u32 = 8;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowTriggerEvent {
    DocumentCommitted { record_id: Option<String> },
    WorkflowTerminal { workflow_id: Option<String> },
    ConversationFinalized { session_id: Option<String> },
    SessionEnded { session_id: Option<String> },
    SessionExpired { session_id: Option<String> },
    SessionCleanup { session_id: Option<String> },
}

impl WorkflowTriggerEvent {
    fn validate(&self, collection: &str) -> Result<()> {
        match self {
            Self::DocumentCommitted { record_id } => {
                record_id.as_deref().map_or(Ok(()), validate_name)
            }
            Self::WorkflowTerminal { workflow_id } => {
                workflow_id.as_deref().map_or(Ok(()), validate_job_id)
            }
            Self::ConversationFinalized { session_id }
            | Self::SessionEnded { session_id }
            | Self::SessionExpired { session_id }
            | Self::SessionCleanup { session_id } => {
                if collection != "voice" {
                    return Err(Error::Invalid(
                        "voice trigger requires the voice collection",
                    ));
                }
                session_id.as_deref().map_or(Ok(()), validate_name)
            }
        }
    }

    fn filter(&self, collection: &str) -> EventFilter {
        let (record_id, topic) = match self {
            Self::DocumentCommitted { record_id } => (record_id.clone(), None),
            Self::WorkflowTerminal { workflow_id } => {
                (workflow_id.clone(), Some(WORKFLOW_STATUS_TOPIC.into()))
            }
            Self::ConversationFinalized { session_id }
            | Self::SessionEnded { session_id }
            | Self::SessionExpired { session_id }
            | Self::SessionCleanup { session_id } => (session_id.clone(), None),
        };
        EventFilter {
            collection: Some(collection.into()),
            record_id,
            topic,
            ..EventFilter::default()
        }
    }

    fn matches(&self, event: &ChangeEvent) -> bool {
        match self {
            Self::DocumentCommitted { .. } => matches!(
                event.operation.as_str(),
                "insert" | "update" | "upsert" | "delete"
            ),
            Self::WorkflowTerminal { .. } => {
                event.is_workflow_status()
                    && matches!(
                        event.conversation_id.as_deref(),
                        Some("completed" | "failed" | "cancelled")
                    )
            }
            Self::ConversationFinalized { .. } => event.operation == "finalize_turn",
            Self::SessionEnded { .. } => {
                event.operation == VoiceLifecycleTransition::End.operation()
            }
            Self::SessionExpired { .. } => {
                event.operation == VoiceLifecycleTransition::Expire.operation()
            }
            Self::SessionCleanup { .. } => {
                event.operation == VoiceLifecycleTransition::Cleanup.operation()
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowTriggerSpec {
    pub idempotency_key: String,
    pub event: WorkflowTriggerEvent,
    /// Trigger actions are silent Verify-only workflows without a document mutation.
    pub steps: Vec<WorkflowStepSpec>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowTriggerState {
    Active,
    Paused,
    ResyncRequired,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowTriggerControl {
    Pause,
    Resume,
    /// Explicitly discard the unread gap and resume at the current head.
    RestartAtHead,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowTriggerRequest {
    Register {
        spec: WorkflowTriggerSpec,
    },
    Inspect {
        id: String,
    },
    Control {
        id: String,
        control: WorkflowTriggerControl,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct WorkflowTrigger {
    pub definition_version: u8,
    pub id: String,
    pub state: WorkflowTriggerState,
    pub cursor: StreamCursor,
    pub last_event_id: Option<String>,
    pub last_workflow_id: Option<String>,
    pub retry_at_ms: Option<i64>,
}

#[derive(Deserialize, Serialize)]
struct StoredTrigger {
    view: WorkflowTrigger,
    signature: String,
    event: WorkflowTriggerEvent,
    steps: Vec<WorkflowStepSpec>,
    failures: u8,
}

#[derive(Default, Deserialize, Serialize)]
struct TriggerQuota {
    registered: u32,
}

impl Tenant<'_> {
    /// Register, inspect or control one trigger for the authenticated collection.
    pub async fn workflow_trigger(
        &self,
        collection: &str,
        request: WorkflowTriggerRequest,
    ) -> Result<WorkflowTrigger> {
        validate_name(collection)?;
        self.authorize(
            !matches!(&request, WorkflowTriggerRequest::Inspect { .. }),
            Some(collection),
        )?;
        if encoded_size(&request)? > MAX_TRIGGER_BYTES {
            return Err(Error::Invalid("workflow trigger exceeds 16 KiB"));
        }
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
        let trigger = match request {
            WorkflowTriggerRequest::Register { spec } => store.register_trigger(spec).await?,
            WorkflowTriggerRequest::Inspect { id } => {
                store.trigger(&id).await?.ok_or(Error::NotFound)?.body.view
            }
            WorkflowTriggerRequest::Control { id, control } => {
                store.control_trigger(&id, control).await?
            }
        };
        self.check_live()?;
        Ok(trigger)
    }
}

impl Store<'_, '_> {
    async fn trigger(&self, id: &str) -> Result<Option<Row<StoredTrigger>>> {
        validate_job_id(id)?;
        self.get::<StoredTrigger>(TRIGGERS, id.into())
            .await?
            .map(|row| {
                Self::check_trigger(&row.body, id)?;
                Ok(row)
            })
            .transpose()
    }

    fn check_trigger(trigger: &StoredTrigger, id: &str) -> Result<()> {
        if trigger.view.id != id || trigger.view.definition_version != TRIGGER_FORMAT {
            return Err(Error::Layout("invalid workflow trigger identity".into()));
        }
        Ok(())
    }

    async fn register_trigger(&self, spec: WorkflowTriggerSpec) -> Result<WorkflowTrigger> {
        validate_name(&spec.idempotency_key)?;
        spec.event.validate(self.collection)?;
        let id = fingerprint(b"relaydb:workflow-trigger:v1", &spec.idempotency_key)?;
        let signature = fingerprint(b"relaydb:workflow-trigger-spec:v1", &spec)?;
        if spec
            .steps
            .iter()
            .any(|step| !matches!(step.task, JobTask::Verify { .. }))
        {
            return Err(Error::Invalid("trigger workflows accept only verify tasks"));
        }
        self.prepare_workflow(&id, signature.clone(), spec.steps.clone(), now_ms()?, false)?;
        let trigger = StoredTrigger {
            view: WorkflowTrigger {
                definition_version: TRIGGER_FORMAT,
                id: id.clone(),
                state: WorkflowTriggerState::Active,
                cursor: self.tenant.event_head().await?,
                last_event_id: None,
                last_workflow_id: None,
                retry_at_ms: None,
            },
            signature,
            event: spec.event,
            steps: spec.steps,
            failures: 0,
        };
        for _ in 0..COMPLETION_ATTEMPTS {
            if let Some(prior) = self.trigger(&id).await? {
                return if prior.body.signature == trigger.signature {
                    Ok(prior.body.view)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            let (version, mut quota) = self
                .get::<TriggerQuota>(TRIGGER_QUOTA, QUOTA_RECORD.into())
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            quota.registered = reserve(quota.registered, 1, MAX_TRIGGERS)?;
            // Keep the count outside the older shared job quota record. Its
            // writers can continue round-tripping their existing format.
            let capacity = match version {
                Some(version) => self.update(TRIGGER_QUOTA, QUOTA_RECORD.into(), quota, version)?,
                None => self.insert(TRIGGER_QUOTA, QUOTA_RECORD.into(), quota)?,
            };
            let mutations = vec![self.insert(TRIGGERS, id.clone(), &trigger)?, capacity];
            match self.commit(mutations).await {
                Ok(()) => return Ok(trigger.view),
                Err(Error::Conflict | Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn control_trigger(
        &self,
        id: &str,
        control: WorkflowTriggerControl,
    ) -> Result<WorkflowTrigger> {
        use WorkflowTriggerControl::{Pause, RestartAtHead, Resume};
        use WorkflowTriggerState::{Active, Paused, ResyncRequired};

        for _ in 0..COMPLETION_ATTEMPTS {
            let mut row = self.trigger(id).await?.ok_or(Error::NotFound)?;
            match (control, row.body.view.state) {
                (Pause, Paused) | (Resume, Active) => return Ok(row.body.view),
                (Pause, Active) => row.body.view.state = Paused,
                (Resume, Paused) => row.body.view.state = Active,
                (RestartAtHead, ResyncRequired) => {
                    row.body.view.cursor = self.tenant.event_head().await?;
                    row.body.view.state = Active;
                }
                (_, ResyncRequired) => return Err(Error::ResyncRequired),
                (RestartAtHead, _) => {
                    return Err(Error::Invalid("only a resync-required trigger can restart"));
                }
            }
            row.body.view.retry_at_ms = None;
            row.body.failures = 0;
            if self.save_trigger(&row).await? {
                return Ok(row.body.view);
            }
        }
        Err(Error::VersionConflict)
    }

    async fn save_trigger(&self, row: &Row<StoredTrigger>) -> Result<bool> {
        let write = self.update(TRIGGERS, row.body.view.id.clone(), &row.body, row.version)?;
        match self.commit(vec![write]).await {
            Ok(()) => Ok(true),
            Err(Error::Conflict | Error::VersionConflict) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn advance_trigger(&self, after: &mut String) -> Result<u32> {
        let rows = self.list(TRIGGERS, after.clone(), DISCOVERY_PAGE).await?;
        let wrapped = rows.len() < DISCOVERY_PAGE as usize;
        let now = now_ms()?;
        for raw in rows {
            let id = raw.document.id.clone();
            let row: Row<StoredTrigger> = Row::decode(raw)?;
            Self::check_trigger(&row.body, &id)?;
            *after = id;
            if row.body.view.state == WorkflowTriggerState::Active
                && row.body.view.retry_at_ms.is_none_or(|retry| retry <= now)
            {
                return self.dispatch_trigger(row, now).await;
            }
        }
        if wrapped {
            after.clear();
        }
        Ok(0)
    }

    async fn dispatch_trigger(&self, mut row: Row<StoredTrigger>, now: i64) -> Result<u32> {
        let page = self
            .tenant
            .read_events(
                Some(row.body.view.cursor.clone()),
                row.body.event.filter(self.collection),
                EVENT_PAGE,
            )
            .await;
        let page = match page {
            Ok(page) => page,
            Err(Error::ResyncRequired) => {
                row.body.view.state = WorkflowTriggerState::ResyncRequired;
                self.save_trigger(&row).await?;
                return Ok(0);
            }
            Err(error) => return Err(error),
        };
        let Some(event) = page
            .events
            .iter()
            .find(|event| row.body.event.matches(event))
        else {
            if page.cursor != row.body.view.cursor {
                row.body.view.cursor = page.cursor;
                self.save_trigger(&row).await?;
            }
            return Ok(0);
        };

        let spec_key = fingerprint(
            b"relaydb:trigger-dispatch-key:v1",
            (&row.body.view.id, &event.event_id),
        )?;
        let workflow_id = fingerprint(b"relaydb:trigger-dispatch-workflow:v1", &spec_key)?;
        let mut checkpoint = row.body;
        checkpoint.view.cursor.sequence = event.sequence;
        checkpoint.view.last_event_id = Some(event.event_id.clone());
        checkpoint.view.last_workflow_id = Some(workflow_id.clone());
        checkpoint.view.retry_at_ms = None;
        checkpoint.failures = 0;
        let next = self.update(
            TRIGGERS,
            checkpoint.view.id.clone(),
            &checkpoint,
            row.version,
        )?;
        let spec = WorkflowSpec {
            idempotency_key: spec_key,
            steps: checkpoint.steps,
            document: None,
        };
        match self
            .enqueue_workflow_at(workflow_id, spec, now, false, Some(next))
            .await
        {
            Ok((_, created)) => Ok(u32::from(created)),
            Err(Error::Conflict | Error::VersionConflict) => Ok(0),
            Err(Error::Overloaded | Error::StorageFull) => {
                // The action's checkpoint did not commit. Preserve the original cursor.
                if let Some(mut prior) = self.trigger(&checkpoint.view.id).await?
                    && prior.version == row.version
                {
                    prior.body.failures = prior.body.failures.saturating_add(1).min(6);
                    prior.body.view.retry_at_ms =
                        Some(add_ms(now, 250 << (prior.body.failures - 1))?);
                    match self.save_trigger(&prior).await {
                        Ok(_) | Err(Error::Overloaded | Error::StorageFull) => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(0)
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn trigger_backoff_preserves_the_cursor_until_capacity_returns() {
        for native in [
            #[cfg(feature = "sqlite-backend")]
            false,
            #[cfg(feature = "native-storage")]
            true,
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut options = Options::new(root.path());
            options.native_storage = native;
            #[cfg(feature = "native-shared-wal")]
            if native {
                options.native_durability = NativeDurability::Global;
            }
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("trigger-backoff".into()).await.unwrap();
            let owner = db.authenticate(&key).await.unwrap();
            let collection = "notes";
            let request = serde_json::from_value(json!({"op":"register","spec":{
                "idempotency_key":"reschedule",
                "event":{"kind":"document_committed"},
                "steps":[{"key":"one","task":{"kind":"verify","payload":true}}]
            }}))
            .unwrap();
            let created = owner.workflow_trigger(collection, request).await.unwrap();
            let store = Store {
                tenant: &owner,
                collection,
            };
            let quota = Quota {
                active: MAX_ACTIVE,
                ..Quota::default()
            };
            store
                .commit(vec![store.quota_write(quota, None).unwrap()])
                .await
                .unwrap();
            owner
                .transact(vec![Mutation::Insert {
                    collection: collection.into(),
                    document: Document {
                        id: "source".into(),
                        body: json!({}),
                    },
                }])
                .await
                .unwrap();
            let mut tick = WorkflowTickOptions::new("worker".into());
            tick.event_triggers = true;
            let mut cursor = WorkflowCursor::default();
            assert_eq!(
                owner
                    .advance_workflows(collection, &tick, &mut cursor)
                    .await
                    .unwrap()
                    .triggered_workflows,
                0
            );
            let refused = store.trigger(&created.id).await.unwrap().unwrap().body.view;
            assert_eq!(refused.cursor, created.cursor);
            assert!(refused.retry_at_ms.is_some());
            assert!(refused.last_workflow_id.is_none());
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let owner = db.authenticate(&key).await.unwrap();
            let store = Store {
                tenant: &owner,
                collection,
            };
            assert_eq!(
                store.trigger(&created.id).await.unwrap().unwrap().body.view,
                refused
            );
            let mut quota = store.quota().await.unwrap().unwrap();
            quota.body.active = 0;
            store
                .commit(vec![
                    store.quota_write(quota.body, Some(quota.version)).unwrap(),
                ])
                .await
                .unwrap();
            let left = refused
                .retry_at_ms
                .unwrap()
                .saturating_sub(now_ms().unwrap())
                .max(0);
            tokio::time::sleep(Duration::from_millis(left as u64 + 5)).await;
            assert_eq!(
                owner
                    .advance_workflows(collection, &tick, &mut WorkflowCursor::default())
                    .await
                    .unwrap()
                    .triggered_workflows,
                1
            );
            let retried = store.trigger(&created.id).await.unwrap().unwrap().body.view;
            assert!(retried.last_workflow_id.is_some());
            assert!(retried.retry_at_ms.is_none());
            db.close().await.unwrap();
        }
    }
}
