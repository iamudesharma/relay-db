//! One bounded, reference-only checkpoint for the current registered task owner.
use super::*;

const CHECKPOINTS: &str = "context-checkpoints-v1";
const MAX_MANIFEST: usize = 8 << 10;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContextCheckpointRequest {
    Save { ttl_seconds: u32 },
    Resume { id: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContextCheckpoint {
    pub id: String,
    pub task_id: String,
    pub task_version: i64,
    pub expires_at_ms: i64,
}

#[derive(Deserialize, Serialize)]
struct StoredContextCheckpoint {
    checkpoint: ContextCheckpoint,
    agent_id: String,
    collection_scope: Option<String>,
    selector_digest: String,
    references: Value,
}

pub(crate) struct ContextReferences {
    pub selector_digest: String,
    pub references: Value,
    pub source_expiry: Option<i64>,
}

impl Tenant<'_> {
    pub(crate) async fn durable_context_checkpoint(
        &self,
        collection: &str,
        task_id: &str,
        task_version: i64,
        request: ContextCheckpointRequest,
        sources: ContextReferences,
    ) -> Result<ContextCheckpoint> {
        let save = matches!(request, ContextCheckpointRequest::Save { .. });
        self.authorize(save, Some(collection))?;
        let _admission = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let agent = self.grant.agent_id.as_deref().ok_or(Error::Forbidden)?;
        let store = Store {
            tenant: self,
            collection,
        };
        let task = store.task(task_id).await?.ok_or(Error::NotFound)?;
        if task.body.task.owner_agent_id != agent {
            return Err(Error::NotFound);
        }
        if task.body.task.state != AgentTaskState::Active || task.body.task.version != task_version
        {
            return Err(Error::ResyncRequired);
        }
        if encoded_size(&sources.references)? > MAX_MANIFEST {
            return Err(Error::Overloaded);
        }
        let current = store
            .get::<StoredContextCheckpoint>(CHECKPOINTS, task_id.to_owned())
            .await?;
        let now = now_ms()?;
        #[cfg(feature = "agent-declarative-execution")]
        if task.body.task.execution.as_ref().is_some_and(|execution| {
            execution.expires_at_ms <= now
                || execution.reserved_call_id.as_deref()
                    != sources
                        .references
                        .get("declared_reservation")
                        .and_then(Value::as_str)
        }) {
            return Err(Error::ResyncRequired);
        }
        let collection_scope = self.authorized_collection().map(str::to_owned);
        let result = match request {
            ContextCheckpointRequest::Resume { id } => {
                validate_job_id(&id)?;
                let stored = current.ok_or(Error::NotFound)?.body;
                if stored.checkpoint.id != id || stored.agent_id != agent {
                    return Err(Error::NotFound);
                }
                if stored.collection_scope != collection_scope
                    || stored.checkpoint.task_id != task_id
                    || stored.checkpoint.task_version != task_version
                    || stored.checkpoint.expires_at_ms <= now
                    || sources.source_expiry.is_some_and(|until| until <= now)
                    || stored.selector_digest != sources.selector_digest
                    || stored.references != sources.references
                {
                    return Err(Error::ResyncRequired);
                }
                stored.checkpoint
            }
            ContextCheckpointRequest::Save { ttl_seconds } => {
                if !(1..=3600).contains(&ttl_seconds) {
                    return Err(Error::Invalid(
                        "context checkpoint TTL must be 1 to 3600 seconds",
                    ));
                }
                let expires = now.saturating_add(i64::from(ttl_seconds) * 1000);
                let expires_at_ms = sources
                    .source_expiry
                    .map_or(expires, |until| until.min(expires));
                if expires_at_ms <= now {
                    return Err(Error::ResyncRequired);
                }
                let id = fingerprint(
                    b"relaydb:agent-context:checkpoint:v1",
                    (
                        agent,
                        task_id,
                        task_version,
                        expires_at_ms,
                        &sources.selector_digest,
                        &sources.references,
                    ),
                )?;
                let stored = StoredContextCheckpoint {
                    checkpoint: ContextCheckpoint {
                        id,
                        task_id: task_id.to_owned(),
                        task_version,
                        expires_at_ms,
                    },
                    agent_id: agent.to_owned(),
                    collection_scope,
                    selector_digest: sources.selector_digest,
                    references: sources.references,
                };
                let mutation = match current {
                    Some(row) => {
                        store.update(CHECKPOINTS, task_id.to_owned(), &stored, row.version)?
                    }
                    None => store.insert(CHECKPOINTS, task_id.to_owned(), &stored)?,
                };
                let fence = DocumentReadFence::new(
                    [(
                        store.namespace(task_checkpoint::RECORDS),
                        task_id.to_owned(),
                        task.version,
                    )],
                    expires_at_ms,
                );
                self.transact_checked(
                    vec![mutation],
                    None,
                    WritePriority::Bulk,
                    true,
                    Some(CommitSource::Documents(fence)),
                )
                .await?;
                stored.checkpoint
            }
        };
        self.check_live()?;
        Ok(result)
    }
}
