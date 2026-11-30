use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};
use serde::Serialize;

use crate::{Error, Result, ShardId, catalog::shard_path, sqlite};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointMode {
    Passive,
    Restart,
    Truncate,
}

#[derive(Debug, Serialize)]
pub struct CheckpointReport {
    /// A null shard identifies the catalog.
    pub shard: Option<ShardId>,
    pub busy: bool,
    pub wal_pages: i64,
    pub checkpointed_pages: i64,
}

fn files(root: &Path, ids: &[ShardId]) -> impl Iterator<Item = (Option<ShardId>, PathBuf)> {
    std::iter::once((None, root.join("catalog.db")))
        .chain(ids.iter().map(|&id| (Some(id), shard_path(root, id))))
}

pub(crate) fn checkpoint(
    root: &Path,
    ids: &[ShardId],
    mode: CheckpointMode,
) -> Result<Vec<CheckpointReport>> {
    let sql = match mode {
        CheckpointMode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
        CheckpointMode::Restart => "PRAGMA wal_checkpoint(RESTART)",
        CheckpointMode::Truncate => "PRAGMA wal_checkpoint(TRUNCATE)",
    };
    files(root, ids)
        .map(|(shard, path)| {
            let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            connection.busy_timeout(std::time::Duration::from_secs(2))?;
            let (busy, wal_pages, checkpointed_pages) = connection.query_row(sql, [], |row| {
                Ok((row.get::<_, bool>(0)?, row.get(1)?, row.get(2)?))
            })?;
            Ok(CheckpointReport {
                shard,
                busy,
                wal_pages,
                checkpointed_pages,
            })
        })
        .collect()
}

pub(crate) fn doctor(root: &Path, ids: &[ShardId]) -> Result<()> {
    for (_, path) in files(root, ids) {
        let connection = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let integrity: String =
            connection.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        if integrity != "ok" || connection.prepare("PRAGMA foreign_key_check")?.exists([])? {
            return Err(Error::Layout(format!(
                "integrity check failed for {}",
                path.display()
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct ShardPlacement {
    pub shard: ShardId,
    pub weight: u32,
    pub partitions: u32,
}

#[derive(Debug, Serialize)]
pub struct AuditEntry {
    pub id: i64,
    pub occurred_at: i64,
    pub action: String,
    pub tenant: String,
    pub resource: String,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnlineMigration {
    ConversationEventIndex,
}

impl OnlineMigration {
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::ConversationEventIndex => "conversation_event_index",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Self::ConversationEventIndex => {
                "CREATE INDEX IF NOT EXISTS change_events_conversation
                 ON change_events(tenant_id, partition_id, conversation_id, sequence)
                 WHERE conversation_id IS NOT NULL"
            }
        }
    }
}

pub(crate) fn migrate(
    root: &Path,
    ids: &[ShardId],
    migration: OnlineMigration,
) -> Result<Vec<ShardId>> {
    let mut applied = Vec::new();
    for &id in ids {
        let mut db = sqlite::open_writer(&shard_path(root, id))?;
        let tx = db.transaction()?;
        let novel = tx.execute(
            "INSERT INTO online_migrations VALUES (?1) ON CONFLICT(id) DO NOTHING",
            [migration.id()],
        )? != 0;
        tx.execute_batch(migration.sql())?;
        tx.commit()?;
        if novel {
            applied.push(id);
        }
    }
    Ok(applied)
}
