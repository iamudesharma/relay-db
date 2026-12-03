use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, params};

use crate::{Error, Result};

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION: &str = "
    ALTER TABLE memory_entries ADD COLUMN agent_retention_until_ms INTEGER
    GENERATED ALWAYS AS (
        CASE WHEN instr(collection, char(0) || 'agent_memory_v1/') = 1 AND json_valid(text)
             THEN CASE WHEN json_type(text, '$.retention_until_ms') = 'integer'
                       THEN json_extract(text, '$.retention_until_ms') END END
    ) VIRTUAL;
    CREATE INDEX memory_agent_retention ON memory_entries(agent_retention_until_ms,row_id)
        WHERE agent_retention_until_ms IS NOT NULL;";

pub(crate) fn now_ms() -> Result<i64> {
    let epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Invalid("clock precedes the Unix epoch"))?;
    i64::try_from(epoch.as_millis()).map_err(|_| Error::Invalid("invalid clock"))
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn sweep(db: &Connection, now: i64, limit: u32) -> Result<usize> {
    let mut delete = db.prepare(
        "DELETE FROM memory_entries WHERE row_id IN (
            SELECT row_id FROM memory_entries WHERE agent_retention_until_ms <= ?1
            ORDER BY agent_retention_until_ms,row_id LIMIT ?2
         ) RETURNING row_id",
    )?;
    let rows = delete
        .query_map(params![now, limit], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row_id in &rows {
        db.execute("DELETE FROM memory_terms WHERE rowid=?1", [row_id])?;
    }
    Ok(rows.len())
}

#[cfg(feature = "native-storage")]
pub(crate) fn expiry(text: &str) -> Option<i64> {
    let metadata: serde_json::Value = serde_json::from_str(text).ok()?;
    metadata["retention_until_ms"].as_i64()
}
