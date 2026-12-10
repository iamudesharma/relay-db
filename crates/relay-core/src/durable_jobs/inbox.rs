//! Experimental same-partition task messages over the existing job store.
use super::*;
use crate::storage::DocumentReadFence;

const MESSAGES: &str = "agent-inbox-v1-messages";
const IDENTITIES: &str = "agent-inbox-v1-identities";
const RECEIPTS: &str = "agent-inbox-v1-receipts";
const EXPIRY: &str = "agent-inbox-v1-expiry";
const QUOTAS: &str = "agent-inbox-v1-quotas";
const CURSORS: &str = "agent-inbox-v1-cursors";
const QUOTA_KEY: &str = "v1";
const MAX_RETAINED: u32 = 512;
const MAX_PAYLOAD: usize = 2048;
const MAX_LIFETIME_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const MAX_SWEEP: u32 = 7;
const WATCH_MILLIS: u64 = 750;
const MAX_WAKE_CHECKS: u32 = 4;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct AgentInboxCapabilities {
    pub experimental: bool,
    pub format_version: u8,
    pub max_retained_per_collection: u32,
    pub max_payload_bytes: usize,
    pub max_page: u32,
    pub max_sweep: u32,
    pub max_lifetime_ms: i64,
    pub watch_max_ms: u64,
    pub version_fenced_acknowledgement: bool,
}

pub(super) fn capabilities() -> AgentInboxCapabilities {
    AgentInboxCapabilities {
        experimental: true,
        format_version: 1,
        max_retained_per_collection: MAX_RETAINED,
        max_payload_bytes: MAX_PAYLOAD,
        max_page: MAX_PAGE,
        max_sweep: MAX_SWEEP,
        max_lifetime_ms: MAX_LIFETIME_MS,
        watch_max_ms: WATCH_MILLIS,
        version_fenced_acknowledgement: true,
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentInboxState {
    Pending,
    Acknowledged,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AgentInboxMessage {
    pub id: String,
    /// Opaque, ordered within the authorized recipient/task inbox.
    pub cursor: String,
    pub task_id: String,
    pub sender_agent_id: String,
    pub recipient_agent_id: String,
    pub payload: Value,
    pub state: AgentInboxState,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentInboxRequest {
    Send {
        task_id: String,
        recipient_agent_id: String,
        idempotency_key: String,
        expires_at_ms: i64,
        payload: Value,
    },
    List {
        task_id: String,
        after: Option<String>,
        limit: u32,
    },
    Watch {
        task_id: String,
        after: Option<String>,
        limit: u32,
    },
    Acknowledge {
        id: String,
    },
    AcknowledgeFenced {
        id: String,
        revision: i64,
    },
    Cancel {
        id: String,
    },
    SweepExpired {
        limit: u32,
    },
}

impl AgentInboxRequest {
    pub(super) fn is_write(&self) -> bool {
        !matches!(self, Self::List { .. } | Self::Watch { .. })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentInboxResult {
    Message {
        message: AgentInboxMessage,
    },
    Page {
        messages: Vec<AgentInboxMessage>,
        /// Last examined cursor when another page may contain results.
        next_after: Option<String>,
    },
    Notification {
        deliveries: Vec<InboxDelivery>,
        next_after: Option<String>,
        unread_in_page: usize,
    },
    Swept {
        removed: u32,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InboxDelivery {
    pub message: AgentInboxMessage,
    pub revision: i64,
}

#[cfg(feature = "unified-agent-context")]
impl Tenant<'_> {
    pub(crate) async fn context_inbox_page(
        &self,
        collection: &str,
        task_id: &str,
        limit: u32,
    ) -> Result<(Vec<InboxDelivery>, Option<String>)> {
        validate_name(collection)?;
        self.authorize(false, Some(collection))?;
        let agent = self.grant.agent_id.as_deref().ok_or(Error::Forbidden)?;
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::Invalid("invalid agent inbox page limit"));
        }
        let _admission = self
            .db
            .job_requests
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let _reserved = self.reserve_native_request((limit as usize + 1) * DECODED_JOB_BOUND)?;
        let page = Store {
            tenant: self,
            collection,
        }
        .list_inbox(task_id, agent, None, limit)
        .await?;
        self.check_live()?;
        Ok(page)
    }
}

#[derive(Deserialize, Serialize)]
struct StoredMessage {
    message: AgentInboxMessage,
    receipt_id: String,
    request_hash: String,
}

#[derive(Deserialize, Serialize)]
struct MessagePointer {
    key: String,
}

#[derive(Default, Deserialize, Serialize)]
struct InboxQuota {
    retained: u32,
}

#[derive(Default, Deserialize, Serialize)]
struct InboxCursor {
    last: u64,
}

fn lower_hex(value: &str, width: usize) -> bool {
    value.len() == width
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn inbox_prefix(task_id: &str, recipient: &str) -> String {
    format!("{task_id}.{recipient}.")
}

fn message_key(message: &AgentInboxMessage) -> String {
    inbox_prefix(&message.task_id, &message.recipient_agent_id) + &message.cursor
}

fn expiry_key(message: &AgentInboxMessage) -> String {
    format!("{:016x}.{}", message.expires_at_ms, message.id)
}

impl StoredMessage {
    fn check_key(&self, key: &str) -> Result<()> {
        if !lower_hex(&self.message.cursor, 16) || message_key(&self.message) != key {
            return Err(Error::Layout("invalid agent inbox record".into()));
        }
        Ok(())
    }
}

impl Store<'_, '_> {
    pub(super) async fn agent_inbox(
        &self,
        request: AgentInboxRequest,
        now: i64,
    ) -> Result<AgentInboxResult> {
        if let AgentInboxRequest::SweepExpired { limit } = request {
            if self.tenant.authorized_collection().is_some() {
                return Err(Error::Forbidden);
            }
            return self.sweep_inbox(limit, now).await;
        }
        let agent = self
            .tenant
            .grant
            .agent_id
            .as_deref()
            .ok_or(Error::Forbidden)?;
        let message = match request {
            AgentInboxRequest::Send {
                task_id,
                recipient_agent_id,
                idempotency_key,
                expires_at_ms,
                payload,
            } => {
                validate_job_id(&task_id)?;
                validate_name(&idempotency_key)?;
                if encoded_size(&payload)? > MAX_PAYLOAD {
                    return Err(Error::Invalid("agent inbox payload exceeds 2 KiB"));
                }
                let request_hash = fingerprint(
                    b"relaydb:agent-inbox:request:v1",
                    (&recipient_agent_id, expires_at_ms, &payload),
                )?;
                let receipt_id = fingerprint(
                    b"relaydb:agent-inbox:receipt:v1",
                    (&task_id, agent, &idempotency_key),
                )?;
                let id = fingerprint(b"relaydb:agent-inbox:id:v1", (&receipt_id, expires_at_ms))?;
                let message = AgentInboxMessage {
                    id,
                    cursor: String::new(),
                    task_id,
                    sender_agent_id: agent.into(),
                    recipient_agent_id,
                    payload,
                    state: AgentInboxState::Pending,
                    created_at_ms: now,
                    updated_at_ms: now,
                    expires_at_ms,
                };
                self.send_inbox(
                    StoredMessage {
                        message,
                        receipt_id,
                        request_hash,
                    },
                    now,
                )
                .await?
            }
            AgentInboxRequest::List {
                task_id,
                after,
                limit,
            } => {
                let (deliveries, next_after) = self
                    .list_inbox(&task_id, agent, after.as_deref(), limit)
                    .await?;
                return Ok(AgentInboxResult::Page {
                    messages: deliveries
                        .into_iter()
                        .map(|delivery| delivery.message)
                        .collect(),
                    next_after,
                });
            }
            AgentInboxRequest::Acknowledge { id } => {
                self.transition_inbox(&id, agent, AgentInboxState::Acknowledged, now, None)
                    .await?
            }
            AgentInboxRequest::AcknowledgeFenced { id, revision } => {
                if revision <= 0 {
                    return Err(Error::Invalid("invalid agent inbox revision"));
                }
                self.transition_inbox(
                    &id,
                    agent,
                    AgentInboxState::Acknowledged,
                    now,
                    Some(revision),
                )
                .await?
            }
            AgentInboxRequest::Cancel { id } => {
                self.transition_inbox(&id, agent, AgentInboxState::Cancelled, now, None)
                    .await?
            }
            AgentInboxRequest::Watch { .. } => unreachable!("watch dispatched with wait admission"),
            AgentInboxRequest::SweepExpired { .. } => unreachable!("sweep dispatched above"),
        };
        Ok(AgentInboxResult::Message { message })
    }

    async fn send_inbox(&self, mut stored: StoredMessage, now: i64) -> Result<AgentInboxMessage> {
        let expires_at = stored.message.expires_at_ms;
        if expires_at <= now || expires_at.saturating_sub(now) > MAX_LIFETIME_MS {
            return Err(Error::Invalid(
                "agent inbox expiry must be within the next seven days",
            ));
        }
        let mut conflict = Error::VersionConflict;
        for _ in 0..COMPLETION_ATTEMPTS {
            let (quota_version, mut quota) = self.inbox_quota().await?;
            if let Some(row) = self.inbox_message(RECEIPTS, &stored.receipt_id).await? {
                if row.body.message.sender_agent_id != stored.message.sender_agent_id
                    || row.body.message.expires_at_ms <= now_ms()?
                {
                    return Err(Error::NotFound);
                }
                return if row.body.request_hash == stored.request_hash {
                    Ok(row.body.message)
                } else {
                    Err(Error::IdempotencyConflict)
                };
            }
            let task = self
                .task(&stored.message.task_id)
                .await?
                .ok_or(Error::NotFound)?;
            let task_id = task.body.task.id;
            let owner = task.body.task.owner_agent_id;
            let peer = task.body.task.pending_agent_id.as_deref();
            let sender = stored.message.sender_agent_id.as_str();
            let recipient = stored.message.recipient_agent_id.as_str();
            if task.body.task.state != AgentTaskState::Active
                || !((owner == sender && peer == Some(recipient))
                    || (owner == recipient && peer == Some(sender)))
            {
                return Err(Error::NotFound);
            }
            self.active_inbox_recipient(recipient).await?;
            if quota.retained >= MAX_RETAINED {
                return Err(Error::Overloaded);
            }
            quota.retained += 1;
            let (cursor_version, mut cursor) = self
                .get::<InboxCursor>(CURSORS, task_id.clone())
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            cursor.last = cursor.last.checked_add(1).ok_or(Error::Overloaded)?;
            stored.message.cursor = format!("{:016x}", cursor.last);
            let pointer = MessagePointer {
                key: message_key(&stored.message),
            };
            let cursor_write = match cursor_version {
                Some(version) => self.update(CURSORS, task_id.clone(), cursor, version)?,
                None => self.insert(CURSORS, task_id.clone(), cursor)?,
            };
            let writes = vec![
                self.inbox_quota_write(quota, quota_version)?,
                cursor_write,
                self.insert(MESSAGES, pointer.key.clone(), &stored)?,
                self.insert(IDENTITIES, stored.message.id.clone(), &pointer)?,
                self.insert(RECEIPTS, stored.receipt_id.clone(), &pointer)?,
                self.insert(EXPIRY, expiry_key(&stored.message), &pointer)?,
            ];
            let fence = DocumentReadFence::new(
                [(
                    self.namespace(task_checkpoint::RECORDS),
                    task_id,
                    task.version,
                )],
                expires_at,
            );
            match self.commit_inbox(writes, fence).await {
                Ok(()) => return Ok(stored.message),
                Err(error @ (Error::Conflict | Error::VersionConflict)) => conflict = error,
                Err(error) => return Err(error),
            }
        }
        Err(conflict)
    }

    async fn active_inbox_recipient(&self, id: &str) -> Result<()> {
        // Catalog IDs are 32 lowercase hex digits with an optional "agent-" prefix.
        // Every possible ID sharing the first 31 digits is within this ordered page.
        if !lower_hex(id.strip_prefix("agent-").unwrap_or(id), 32) {
            return Err(Error::NotFound);
        }
        let prefix = Some(id[..id.len() - 1].to_owned());
        let page = self
            .tenant
            .db
            .agent_identities(
                self.tenant.id().into(),
                self.tenant.partition_id().into(),
                prefix,
                16,
            )
            .await?;
        if page
            .identities
            .iter()
            .any(|identity| identity.id == id && identity.disabled_at.is_none())
        {
            Ok(())
        } else {
            Err(Error::NotFound)
        }
    }

    async fn inbox_message(&self, kind: &str, id: &str) -> Result<Option<Row<StoredMessage>>> {
        let Some(pointer) = self.get::<MessagePointer>(kind, id.into()).await? else {
            return Ok(None);
        };
        let key = pointer.body.key;
        let Some(row) = self.get::<StoredMessage>(MESSAGES, key.clone()).await? else {
            // A concurrent expiry sweep can run between the two point reads.
            return Ok(None);
        };
        row.body.check_key(&key)?;
        let expected = if kind == RECEIPTS {
            &row.body.receipt_id
        } else {
            &row.body.message.id
        };
        if expected != id {
            return Err(Error::Layout("invalid agent inbox identity pointer".into()));
        }
        Ok(Some(row))
    }

    async fn list_inbox(
        &self,
        task_id: &str,
        agent: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<InboxDelivery>, Option<String>)> {
        validate_job_id(task_id)?;
        if !(1..=MAX_PAGE).contains(&limit) || after.is_some_and(|after| !lower_hex(after, 16)) {
            return Err(Error::Invalid("invalid agent inbox page limit or cursor"));
        }
        let prefix = inbox_prefix(task_id, agent);
        let rows = self
            .list(
                MESSAGES,
                prefix.clone() + after.unwrap_or_default(),
                limit + 1,
            )
            .await?;
        let now = now_ms()?;
        let mut deliveries = Vec::new();
        let mut last = None;
        for (index, raw) in rows
            .into_iter()
            .take_while(|row| row.document.id.starts_with(&prefix))
            .enumerate()
        {
            if index == limit as usize {
                return Ok((deliveries, last));
            }
            let key = raw.document.id.clone();
            let row = Row::<StoredMessage>::decode(raw)?;
            row.body.check_key(&key)?;
            let message = row.body.message;
            last = Some(message.cursor.clone());
            if message.expires_at_ms > now && message.state != AgentInboxState::Cancelled {
                deliveries.push(InboxDelivery {
                    message,
                    revision: row.version,
                });
            }
        }
        Ok((deliveries, None))
    }

    pub(super) async fn watch_inbox(
        &self,
        task_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<AgentInboxResult> {
        let agent = self
            .tenant
            .grant
            .agent_id
            .as_deref()
            .ok_or(Error::Forbidden)?;
        let mut changes = self.tenant.shard.changes.subscribe();
        let mut revocations = self.tenant.db.revocations();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(WATCH_MILLIS);
        for attempt in 0.. {
            self.tenant.check_live()?;
            let (deliveries, next_after) = self.list_inbox(task_id, agent, after, limit).await?;
            if !deliveries.is_empty()
                || next_after.is_some()
                || tokio::time::Instant::now() >= deadline
            {
                let unread_in_page = deliveries
                    .iter()
                    .filter(|delivery| delivery.message.state == AgentInboxState::Pending)
                    .count();
                return Ok(AgentInboxResult::Notification {
                    deliveries,
                    next_after,
                    unread_in_page,
                });
            }
            if attempt == MAX_WAKE_CHECKS {
                tokio::time::sleep_until(deadline).await;
            } else {
                tokio::select! {
                    _ = changes.changed() => {}
                    _ = revocations.changed() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
        }
        unreachable!("watch returns at deadline")
    }

    async fn transition_inbox(
        &self,
        id: &str,
        agent: &str,
        target: AgentInboxState,
        now: i64,
        expected_revision: Option<i64>,
    ) -> Result<AgentInboxMessage> {
        validate_job_id(id)?;
        let mut conflict = Error::VersionConflict;
        for _ in 0..COMPLETION_ATTEMPTS {
            let mut row = self
                .inbox_message(IDENTITIES, id)
                .await?
                .ok_or(Error::NotFound)?;
            let message = &mut row.body.message;
            let authorized = match target {
                AgentInboxState::Acknowledged => message.recipient_agent_id == agent,
                AgentInboxState::Cancelled => message.sender_agent_id == agent,
                AgentInboxState::Pending => false,
            };
            if !authorized || message.expires_at_ms <= now_ms()? {
                return Err(Error::NotFound);
            }
            if expected_revision.is_some_and(|revision| row.version != revision) {
                return Err(Error::VersionConflict);
            }
            if message.state == target {
                return Ok(row.body.message);
            }
            if message.state != AgentInboxState::Pending {
                return Err(Error::Conflict);
            }
            message.state = target;
            message.updated_at_ms = message.updated_at_ms.max(now);
            let key = message_key(message);
            let fence = DocumentReadFence::new(
                [(self.namespace(MESSAGES), key.clone(), row.version)],
                message.expires_at_ms,
            );
            let write = self.update(MESSAGES, key, &row.body, row.version)?;
            match self.commit_inbox(vec![write], fence).await {
                Ok(()) => return Ok(row.body.message),
                Err(error @ (Error::Conflict | Error::VersionConflict)) => conflict = error,
                Err(error) => return Err(error),
            }
        }
        Err(conflict)
    }

    async fn sweep_inbox(&self, limit: u32, now: i64) -> Result<AgentInboxResult> {
        if !(1..=MAX_SWEEP).contains(&limit) {
            return Err(Error::Invalid("agent inbox sweep limit must be 1 to 7"));
        }
        let (quota_version, mut quota) = self.inbox_quota().await?;
        let rows = self.list(EXPIRY, String::new(), limit).await?;
        let mut writes = Vec::with_capacity(limit as usize * 4 + 1);
        let mut removed = 0;
        for row in rows {
            let key = row.document.id.clone();
            let Some((stamp, id)) = key.split_once('.') else {
                return Err(Error::Layout("invalid agent inbox expiry key".into()));
            };
            if !lower_hex(stamp, 16) || !lower_hex(id, 64) {
                return Err(Error::Layout("invalid agent inbox expiry key".into()));
            }
            let expiry = i64::from_str_radix(stamp, 16)
                .map_err(|_| Error::Layout("invalid agent inbox expiry timestamp".into()))?;
            if expiry > now {
                break;
            }
            let pointer = Row::<MessagePointer>::decode(row)?.body;
            let body = self
                .inbox_message(IDENTITIES, id)
                .await?
                .ok_or(Error::VersionConflict)?
                .body;
            if message_key(&body.message) != pointer.key || expiry_key(&body.message) != key {
                return Err(Error::Layout("invalid agent inbox expiry pointer".into()));
            }
            writes.extend(
                [
                    (MESSAGES, pointer.key),
                    (IDENTITIES, id.into()),
                    (RECEIPTS, body.receipt_id),
                    (EXPIRY, key),
                ]
                .map(|(kind, id)| Mutation::Delete {
                    collection: self.namespace(kind),
                    id,
                }),
            );
            removed += 1;
        }
        if removed != 0 {
            quota.retained = quota
                .retained
                .checked_sub(removed)
                .ok_or(Error::VersionConflict)?;
            writes.push(self.inbox_quota_write(quota, quota_version)?);
            self.commit(writes).await?;
        }
        Ok(AgentInboxResult::Swept { removed })
    }

    async fn inbox_quota(&self) -> Result<(Option<i64>, InboxQuota)> {
        Ok(self
            .get::<InboxQuota>(QUOTAS, QUOTA_KEY.into())
            .await?
            .map(|row| (Some(row.version), row.body))
            .unwrap_or_default())
    }

    fn inbox_quota_write(&self, quota: InboxQuota, version: Option<i64>) -> Result<Mutation> {
        match version {
            Some(version) => self.update(QUOTAS, QUOTA_KEY.into(), quota, version),
            None => self.insert(QUOTAS, QUOTA_KEY.into(), quota),
        }
    }

    async fn commit_inbox(&self, writes: Vec<Mutation>, fence: DocumentReadFence) -> Result<()> {
        self.tenant
            .transact_checked(
                writes,
                None,
                WritePriority::Bulk,
                true,
                Some(CommitSource::Documents(fence)),
            )
            .await?;
        self.tenant.shard.changes.send_replace(());
        Ok(())
    }
}
