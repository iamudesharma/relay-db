#[cfg(feature = "sqlite-backend")]
use std::{collections::VecDeque, sync::Mutex};

#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(feature = "sqlite-backend")]
use crate::Mutation;
#[cfg(any(feature = "sqlite-backend", feature = "native-storage"))]
use crate::{Error, storage::Scope};
use crate::{Result, ShardId};

#[cfg(feature = "sqlite-backend")]
const RETAINED_EVENTS: i64 = 4096;

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION: &str = "
ALTER TABLE shard_identity ADD COLUMN generation TEXT;
UPDATE shard_identity SET generation = lower(hex(randomblob(16)));
CREATE TABLE change_events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    partition_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    collection TEXT NOT NULL,
    record_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL
) STRICT;
CREATE INDEX change_events_partition ON change_events(tenant_id, partition_id, sequence);
CREATE TABLE change_watermarks (
    tenant_id TEXT NOT NULL,
    partition_id TEXT NOT NULL,
    head INTEGER NOT NULL,
    floor INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, partition_id)
) STRICT, WITHOUT ROWID;";

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION_FILTERS: &str = "
ALTER TABLE change_events ADD COLUMN conversation_id TEXT;
ALTER TABLE change_events ADD COLUMN topic TEXT;
ALTER TABLE change_events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1;";

/// Track each partition's retained-event count so steady-state pruning scans
/// only the events it evicts instead of seeking past the whole retention window.
/// A separate table keeps the migration idempotent for layouts that already
/// contain the newer watermark columns.
#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION_RETENTION: &str = "
CREATE TABLE IF NOT EXISTS change_retention(
    tenant_id TEXT NOT NULL,
    partition_id TEXT NOT NULL,
    retained INTEGER NOT NULL,
    PRIMARY KEY(tenant_id, partition_id)
) STRICT, WITHOUT ROWID;
INSERT OR IGNORE INTO change_retention
    SELECT tenant_id, partition_id, count(*) FROM change_events
    GROUP BY tenant_id, partition_id;";

#[derive(Clone, Default)]
pub(crate) struct Labels {
    pub conversation_id: Option<String>,
    pub topic: Option<String>,
}

impl Labels {
    pub fn from_body(body: &serde_json::Value) -> Self {
        let label = |key| {
            body.get(key)
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.is_empty() && value.len() <= 128 && !value.contains('\0'))
                .map(str::to_owned)
        };
        Self {
            conversation_id: label("conversation_id"),
            topic: label("topic"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamCursor {
    pub shard_id: ShardId,
    pub generation: String,
    pub stream_id: String,
    pub sequence: i64,
}

#[cfg(any(feature = "sqlite-backend", feature = "native-storage"))]
mod replay_gate;

#[cfg(any(feature = "sqlite-backend", feature = "native-storage"))]
impl StreamCursor {
    pub(crate) fn replay_start<N: Copy + Default + Ord + TryFrom<i64>>(
        &self,
        after: Option<&Self>,
        floor: N,
        head: N,
    ) -> Result<N> {
        let after = after.map(|after| {
            (
                after.sequence,
                after.shard_id == self.shard_id
                    && after.generation == self.generation
                    && after.stream_id == self.stream_id,
            )
        });
        replay_gate::start(after, floor, head).ok_or(Error::ResyncRequired)
    }
}

#[cfg(any(feature = "sqlite-backend", feature = "native-storage"))]
pub(crate) fn stream_identity(scope: &Scope, generation: &str, fence: Option<&[u8]>) -> String {
    let mut digest = Sha256::new();
    digest.update(generation.as_bytes());
    digest.update(scope.tenant.as_bytes());
    digest.update([0]);
    digest.update(scope.partition.as_bytes());
    if let Some(fence) = fence {
        digest.update([0]);
        digest.update(fence);
    }
    hex::encode(digest.finalize())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EventFilter {
    pub collection: Option<String>,
    pub record_id: Option<String>,
    pub conversation_id: Option<String>,
    pub topic: Option<String>,
}

impl EventFilter {
    pub fn fingerprint(&self) -> Result<String> {
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(self)?)))
    }

    #[cfg(any(feature = "sqlite-backend", feature = "native-storage"))]
    pub(crate) fn matches_event(&self, event: &ChangeEvent) -> bool {
        [
            (self.collection.as_deref(), Some(event.collection.as_str())),
            (self.record_id.as_deref(), Some(event.record_id.as_str())),
            (
                self.conversation_id.as_deref(),
                event.conversation_id.as_deref(),
            ),
            (self.topic.as_deref(), event.topic.as_deref()),
        ]
        .into_iter()
        .all(|(filter, value)| filter.is_none_or(|filter| Some(filter) == value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeEvent {
    pub event_id: String,
    pub tenant_id: String,
    pub partition_id: String,
    pub shard_id: ShardId,
    pub occurred_at_ms: i64,
    pub schema_version: u32,
    pub transaction_id: String,
    pub sequence: i64,
    pub collection: String,
    pub record_id: String,
    pub operation: String,
    pub conversation_id: Option<String>,
    pub topic: Option<String>,
}

impl ChangeEvent {
    /// System-authored workflow progress, separate from document mutations.
    pub fn is_workflow_status(&self) -> bool {
        self.operation == WORKFLOW_STATUS_OPERATION
    }
}

/// Topic used for authorized workflow progress replay.
pub const WORKFLOW_STATUS_TOPIC: &str = "relaydb.workflow.status.v1";
pub(crate) const WORKFLOW_STATUS_OPERATION: &str = "workflow_status";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventPage {
    pub events: Vec<ChangeEvent>,
    pub cursor: StreamCursor,
    pub has_more: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionOffset {
    pub partition_id: String,
    pub after: Option<StreamCursor>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PartitionEvents {
    pub partition_id: String,
    pub page: EventPage,
}

#[cfg(feature = "sqlite-backend")]
const RING_CAPACITY: usize = 256;

#[cfg(feature = "sqlite-backend")]
#[derive(Default)]
pub(crate) struct ChangeRing(Mutex<VecDeque<ChangeEvent>>);

#[cfg(feature = "sqlite-backend")]
impl ChangeRing {
    pub fn publish(&self, events: Vec<ChangeEvent>) {
        let mut ring = self.0.lock().expect("change ring mutex poisoned");
        for event in events {
            if ring.len() == RING_CAPACITY {
                ring.pop_front();
            }
            ring.push_back(event);
        }
    }

    #[cfg(feature = "sqlite-backend")]
    fn read(
        &self,
        scope: &Scope,
        after: i64,
        head: i64,
        filter: &EventFilter,
        limit: u32,
    ) -> Option<Vec<ChangeEvent>> {
        if after == head {
            return Some(Vec::new());
        }
        let ring = self.0.lock().expect("change ring mutex poisoned");
        if after < ring.front()?.sequence - 1 || ring.back()?.sequence < head {
            return None;
        }
        Some(
            ring.iter()
                .filter(|event| {
                    after < event.sequence
                        && event.sequence <= head
                        && event.tenant_id == scope.tenant
                        && event.partition_id == scope.partition
                        && filter.matches_event(event)
                })
                .take((limit + 1) as usize)
                .cloned()
                .collect(),
        )
    }
}

pub(crate) const JOB_NAMESPACE: &str = "\0relay-jobs/v1/";
pub(crate) const MATERIALIZED_QUERY_NAMESPACE: &str = "\0relay-materialized/v1/";
const WORKFLOW_STATUS_NAMESPACE: &str = "\0relay-jobs/v1/workflow-status/";

pub(crate) fn workflow_status_collection(collection: &str) -> Option<&str> {
    collection.strip_prefix(WORKFLOW_STATUS_NAMESPACE)
}

pub(crate) fn silent_collection(collection: &str) -> bool {
    collection.starts_with(crate::persistent_memory::NAMESPACE)
        || (collection.starts_with(JOB_NAMESPACE)
            && workflow_status_collection(collection).is_none())
        || collection.starts_with(crate::document_query::optimizer_stats::NAMESPACE)
        || collection.starts_with(MATERIALIZED_QUERY_NAMESPACE)
}

pub(crate) fn silent_batch(mutations: &[crate::Mutation]) -> bool {
    !mutations.is_empty()
        && mutations.iter().all(|mutation| match mutation {
            crate::Mutation::Insert { collection, .. }
            | crate::Mutation::Update { collection, .. }
            | crate::Mutation::Upsert { collection, .. }
            | crate::Mutation::CompareAndSwap { collection, .. }
            | crate::Mutation::Delete { collection, .. } => silent_collection(collection),
        })
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn record_batch(
    db: &Connection,
    shard_id: ShardId,
    scope: &Scope,
    mutations: &[Mutation],
    labels: Vec<Labels>,
) -> Result<Vec<ChangeEvent>> {
    if silent_batch(mutations) {
        return Ok(Vec::new());
    }
    let rows = mutations
        .iter()
        .zip(labels)
        .filter_map(|(mutation, mut labels)| {
            let (collection, id, operation) = match mutation {
                Mutation::Insert {
                    collection,
                    document,
                } => (collection, &document.id, "insert"),
                Mutation::Update {
                    collection,
                    document,
                }
                | Mutation::CompareAndSwap {
                    collection,
                    document,
                    ..
                } => (collection, &document.id, "update"),
                Mutation::Upsert {
                    collection,
                    document,
                } => (collection, &document.id, "upsert"),
                Mutation::Delete { collection, id } => (collection, id, "delete"),
            };
            let collection = collection.as_str();
            if silent_collection(collection) {
                return None;
            }
            if let Some(public) = workflow_status_collection(collection) {
                labels.topic = Some(WORKFLOW_STATUS_TOPIC.into());
                return Some((public, id.as_str(), WORKFLOW_STATUS_OPERATION, labels));
            }
            #[cfg(feature = "native-multimodel")]
            let collection = crate::native_adapter::models::public_collection(collection);
            Some((collection, id.as_str(), operation, labels))
        });
    record_events(db, shard_id, scope, rows)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn record_turn(
    db: &Connection,
    shard: ShardId,
    scope: &Scope,
    fence: &crate::SessionFence,
    conversation_id: String,
) -> Result<Vec<ChangeEvent>> {
    record_voice(db, shard, scope, fence, conversation_id, "finalize_turn")
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn record_voice(
    db: &Connection,
    shard: ShardId,
    scope: &Scope,
    fence: &crate::SessionFence,
    conversation_id: String,
    operation: &'static str,
) -> Result<Vec<ChangeEvent>> {
    record_events(
        db,
        shard,
        scope,
        std::iter::once((
            "voice",
            fence.session_id.as_str(),
            operation,
            Labels {
                conversation_id: Some(conversation_id),
                topic: Some(fence.event_topic()),
            },
        )),
    )
}

#[cfg(feature = "sqlite-backend")]
fn record_events<'a>(
    db: &Connection,
    shard_id: ShardId,
    scope: &Scope,
    rows: impl Iterator<Item = (&'a str, &'a str, &'a str, Labels)>,
) -> Result<Vec<ChangeEvent>> {
    let (transaction_id, occurred_at_ms): (String, i64) = db.query_row(
        "SELECT lower(hex(randomblob(16))), CAST(unixepoch('subsec') * 1000 AS INTEGER)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut insert = db.prepare(
        "INSERT INTO change_events (tenant_id, partition_id, event_id, transaction_id,
          collection, record_id, operation, occurred_at_ms, conversation_id, topic, schema_version)
         VALUES (?1, ?2, lower(hex(randomblob(16))), ?3, ?4, ?5, ?6, ?7, ?8, ?9, 2) RETURNING sequence, event_id",
    )?;
    let mut events = Vec::with_capacity(rows.size_hint().1.unwrap_or(0));
    for (collection, id, operation, labels) in rows {
        let (sequence, event_id) = insert.query_row(
            params![
                scope.tenant,
                scope.partition,
                transaction_id,
                collection,
                id,
                operation,
                occurred_at_ms,
                labels.conversation_id,
                labels.topic
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        events.push(ChangeEvent {
            sequence,
            event_id,
            shard_id,
            occurred_at_ms,
            schema_version: 2,
            conversation_id: labels.conversation_id,
            topic: labels.topic,
            tenant_id: scope.tenant.clone(),
            partition_id: scope.partition.clone(),
            collection: collection.into(),
            transaction_id: transaction_id.clone(),
            record_id: id.into(),
            operation: operation.into(),
        });
    }
    let head = events
        .last()
        .ok_or(Error::Invalid("change batch is empty"))?
        .sequence;
    let keep = db
        .prepare_cached(
            "SELECT max_events FROM partition_retention WHERE tenant_id=?1 AND partition_id=?2",
        )?
        .query_row(params![scope.tenant, scope.partition], |row| row.get(0))
        .optional()?
        .unwrap_or(RETAINED_EVENTS);
    let (current_floor, retained) = retention_state(db, scope)?.unwrap_or_default();
    let (floor, retained) = prune_oldest(
        db,
        scope,
        current_floor,
        retained + events.len() as i64,
        keep,
    )?;
    db.prepare_cached(
        "INSERT INTO change_watermarks VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(tenant_id, partition_id) DO UPDATE
         SET head=excluded.head, floor=max(floor, excluded.floor)",
    )?
    .execute(params![scope.tenant, scope.partition, head, floor])?;
    save_retained_count(db, scope, retained)?;
    Ok(events)
}

#[cfg(feature = "sqlite-backend")]
fn retention_state(db: &Connection, scope: &Scope) -> Result<Option<(i64, i64)>> {
    Ok(db
        .prepare_cached(
            "SELECT w.floor, coalesce(r.retained, 0)
             FROM change_watermarks w
             LEFT JOIN change_retention r
               ON r.tenant_id=w.tenant_id AND r.partition_id=w.partition_id
             WHERE w.tenant_id=?1 AND w.partition_id=?2",
        )?
        .query_row(params![scope.tenant, scope.partition], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?)
}

#[cfg(feature = "sqlite-backend")]
fn save_retained_count(db: &Connection, scope: &Scope, retained: i64) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO change_retention VALUES (?1, ?2, ?3)
         ON CONFLICT(tenant_id, partition_id) DO UPDATE SET retained=excluded.retained",
    )?
    .execute(params![scope.tenant, scope.partition, retained])?;
    Ok(())
}

/// Delete the oldest events until at most `keep` remain. `retained` is the
/// number of events above `floor` before this call. The scan is bounded by the
/// evicted rows, not the full retention window.
#[cfg(feature = "sqlite-backend")]
fn prune_oldest(
    db: &Connection,
    scope: &Scope,
    floor: i64,
    retained: i64,
    keep: i64,
) -> Result<(i64, i64)> {
    if retained <= keep {
        return Ok((floor, retained));
    }
    let evict = retained - keep;
    let cutoff: Option<i64> = db
        .prepare_cached(
            "SELECT max(sequence) FROM (
             SELECT sequence FROM change_events
             WHERE tenant_id=?1 AND partition_id=?2 AND sequence>?3
             ORDER BY sequence LIMIT ?4)",
        )?
        .query_row(
            params![scope.tenant, scope.partition, floor, evict],
            |row| row.get(0),
        )?;
    let Some(cutoff) = cutoff else {
        return Ok((floor, retained));
    };
    db.prepare_cached(
        "DELETE FROM change_events WHERE tenant_id=?1 AND partition_id=?2
         AND sequence>?3 AND sequence<=?4",
    )?
    .execute(params![scope.tenant, scope.partition, floor, cutoff])?;
    Ok((floor.max(cutoff), keep))
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn set_retention(db: &Connection, scope: &Scope, count: u32) -> Result<()> {
    db.execute(
        "INSERT INTO partition_retention VALUES (?1,?2,?3)
         ON CONFLICT(tenant_id, partition_id) DO UPDATE SET max_events=excluded.max_events",
        params![scope.tenant, scope.partition, count],
    )?;
    if let Some((floor, retained)) = retention_state(db, scope)? {
        let (floor, retained) = prune_oldest(db, scope, floor, retained, i64::from(count))?;
        db.prepare_cached(
            "UPDATE change_watermarks SET floor=max(floor, ?3)
             WHERE tenant_id=?1 AND partition_id=?2",
        )?
        .execute(params![scope.tenant, scope.partition, floor])?;
        save_retained_count(db, scope, retained)?;
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn position(db: &Connection, scope: &Scope) -> Result<(StreamCursor, i64)> {
    let (shard_id, generation, head, floor, partition_generation): (
        ShardId,
        String,
        Option<i64>,
        Option<i64>,
        Option<String>,
    ) = db.query_row(
        "SELECT s.id, s.generation, w.head, w.floor, ps.generation
         FROM shard_identity s
         LEFT JOIN change_watermarks w
           ON w.tenant_id=?1 AND w.partition_id=?2
         LEFT JOIN partition_streams ps
           ON ps.tenant_id=?1 AND ps.partition_id=?2",
        params![scope.tenant, scope.partition],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    let (head, floor) = (head.unwrap_or_default(), floor.unwrap_or_default());
    let stream_id = stream_identity(
        scope,
        &generation,
        partition_generation.as_deref().map(str::as_bytes),
    );
    let cursor = StreamCursor {
        shard_id,
        generation,
        stream_id,
        sequence: head,
    };
    Ok((cursor, floor))
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn replay(
    db: &Connection,
    ring: &ChangeRing,
    scope: &Scope,
    after: Option<&StreamCursor>,
    filter: &EventFilter,
    limit: u32,
    tail: bool,
) -> Result<EventPage> {
    let tx = db.unchecked_transaction()?;
    let (mut cursor, floor) = position(&tx, scope)?;
    let head = cursor.sequence;
    let shard_id = cursor.shard_id;
    if tail {
        return Ok(EventPage {
            events: vec![],
            cursor,
            has_more: false,
        });
    }
    let sequence = cursor.replay_start(after, floor, head)?;
    let mut events = if let Some(events) = ring.read(scope, sequence, head, filter, limit) {
        events
    } else {
        let conversation_predicate = if filter.conversation_id.is_some() {
            "conversation_id=?6"
        } else {
            "?6 IS NULL"
        };
        let mut query = tx.prepare(&format!(
            "SELECT sequence, event_id, transaction_id, collection, record_id, operation, occurred_at_ms,
                    conversation_id, topic, schema_version
             FROM change_events WHERE tenant_id=?1 AND partition_id=?2 AND sequence>?3
             AND (?4 IS NULL OR collection=?4) AND (?5 IS NULL OR record_id=?5)
             AND {conversation_predicate} AND (?7 IS NULL OR topic=?7)
             ORDER BY sequence LIMIT ?8",
        ))?;
        query
            .query_map(
                params![
                    scope.tenant,
                    scope.partition,
                    sequence,
                    filter.collection,
                    filter.record_id,
                    filter.conversation_id,
                    filter.topic,
                    limit + 1
                ],
                |row| {
                    Ok(ChangeEvent {
                        sequence: row.get(0)?,
                        event_id: row.get(1)?,
                        tenant_id: scope.tenant.clone(),
                        partition_id: scope.partition.clone(),
                        shard_id,
                        occurred_at_ms: row.get(6)?,
                        schema_version: row.get(9)?,
                        conversation_id: row.get(7)?,
                        topic: row.get(8)?,
                        transaction_id: row.get(2)?,
                        collection: row.get(3)?,
                        record_id: row.get(4)?,
                        operation: row.get(5)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let has_more = events.len() > limit as usize;
    if has_more {
        events.pop();
        cursor.sequence = events.last().expect("page limit is positive").sequence;
    }
    Ok(EventPage {
        events,
        cursor,
        has_more,
    })
}
