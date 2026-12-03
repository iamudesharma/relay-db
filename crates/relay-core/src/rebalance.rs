#[cfg(feature = "sqlite-backend")]
use std::path::Path;

use crate::{ShardId, storage::Scope};

#[cfg(feature = "sqlite-backend")]
use rusqlite::{OptionalExtension, Transaction, params};

#[cfg(feature = "sqlite-backend")]
use crate::{
    Error, Result,
    catalog::{Catalog, shard_path},
    memory, sqlite,
};

#[cfg(feature = "sqlite-backend")]
pub(crate) const SHARD_MIGRATION: &str = "
CREATE TABLE online_migrations(
    id TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;
CREATE TABLE partition_retention(
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL,
    max_events INTEGER NOT NULL CHECK(max_events BETWEEN 1 AND 4096),
    PRIMARY KEY(tenant_id, partition_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE partition_streams(
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, generation TEXT NOT NULL,
    PRIMARY KEY(tenant_id, partition_id)
) STRICT, WITHOUT ROWID;
";

#[cfg(feature = "sqlite-backend")]
pub(crate) const CATALOG_MIGRATION: &str = "
CREATE TABLE admin_audit(
    id INTEGER PRIMARY KEY AUTOINCREMENT, occurred_at INTEGER NOT NULL, action TEXT NOT NULL,
    tenant TEXT NOT NULL, resource TEXT NOT NULL, detail TEXT NOT NULL
) STRICT;
ALTER TABLE shards ADD COLUMN weight INTEGER NOT NULL DEFAULT 1 CHECK(weight BETWEEN 1 AND 100);
CREATE TABLE tenant_purges(
    tenant_id TEXT PRIMARY KEY REFERENCES tenants(id)
) STRICT, WITHOUT ROWID;
CREATE TABLE partition_moves(
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL,
    source INTEGER NOT NULL REFERENCES shards(id), target INTEGER NOT NULL REFERENCES shards(id),
    PRIMARY KEY(tenant_id, partition_id),
    FOREIGN KEY(tenant_id, partition_id) REFERENCES partitions(tenant_id, id),
    CHECK(source <> target)
) STRICT, WITHOUT ROWID;
";

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct PartitionMove {
    pub scope: Scope,
    pub source: ShardId,
    pub target: ShardId,
}

#[cfg(feature = "sqlite-backend")]
const FILTER: &str = "tenant_id=?1 AND partition_id=?2";
// Keep this inventory in sync with shard migrations.
#[cfg(feature = "sqlite-backend")]
const TABLES: [(&str, Option<&str>); 15] = [
    ("documents", None),
    ("graph_keys", None),
    ("document_revision", None),
    ("idempotency", None),
    ("voice_sessions", None),
    ("voice_transitions", None),
    ("voice_turns", None),
    ("voice_context_versions", None),
    ("voice_snapshots", None),
    ("voice_memories", None),
    ("voice_tool_calls", None),
    ("memory_entries", Some("row_id")),
    ("change_events", Some("sequence")),
    ("partition_retention", None),
    ("change_retention", None),
];

#[cfg(feature = "sqlite-backend")]
pub(crate) fn recover(root: &Path, catalog: &mut Catalog) -> Result<()> {
    recover_moves(root, catalog)?;
    while let Some(tenant) = catalog.next_pending_purge()? {
        recover_purge(root, catalog, &tenant)?;
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn recover_moves(root: &Path, catalog: &mut Catalog) -> Result<()> {
    for record in catalog.pending_moves()? {
        let active = catalog.partition_shard(&record.scope.tenant, &record.scope.partition)?;
        let discard = if active == record.source {
            record.target
        } else if active == record.target {
            record.source
        } else {
            return Err(Error::Layout(
                "partition move journal contradicts routing".into(),
            ));
        };
        clean(root, &record.scope, discard)?;
        catalog.finish_move(&record.scope)?;
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn recover_purge(root: &Path, catalog: &mut Catalog, tenant: &str) -> Result<()> {
    crate::derived_vector_files::purge(root, tenant)?;
    catalog.visit_partitions(tenant, |partition, shard| {
        clean(
            root,
            &Scope {
                tenant: tenant.to_owned(),
                partition,
            },
            shard,
        )
    })?;
    catalog.finish_purge(tenant)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn relocate(
    root: &Path,
    catalog: &mut Catalog,
    scope: Scope,
    target: ShardId,
) -> Result<()> {
    recover(root, catalog)?;
    let source = catalog.partition_shard(&scope.tenant, &scope.partition)?;
    if source == target {
        return Ok(());
    }
    let record = PartitionMove {
        scope,
        source,
        target,
    };
    catalog.begin_move(&record)?;
    let result = copy(root, &record).and_then(|()| catalog.cut_over(&record));
    recover(root, catalog)?;
    result
}

#[cfg(feature = "sqlite-backend")]
fn copy(root: &Path, record: &PartitionMove) -> Result<()> {
    let source = shard_path(root, record.source);
    let target = shard_path(root, record.target);
    let mut db = sqlite::open_writer(&target)?;
    db.execute(
        "ATTACH DATABASE ?1 AS source",
        [source
            .to_str()
            .ok_or(Error::Invalid("shard paths must be UTF-8 to relocate"))?],
    )?;
    let tx = db.transaction()?;
    let bind = [&record.scope.tenant, &record.scope.partition];
    for (table, excluded) in TABLES {
        let columns = columns(&tx, table, excluded)?;
        let order = if excluded == Some("sequence") {
            " ORDER BY sequence"
        } else {
            ""
        };
        let from = format!("SELECT {columns} FROM source.{table} WHERE {FILTER}");
        let into = format!("SELECT {columns} FROM main.{table} WHERE {FILTER}");
        tx.execute(
            &format!("INSERT INTO main.{table} ({columns}) {from}{order}"),
            bind,
        )?;
        if tx.prepare(&format!("{from} EXCEPT {into}"))?.exists(bind)?
            || tx.prepare(&format!("{into} EXCEPT {from}"))?.exists(bind)?
            || tx.query_row(
                &format!(
                    "SELECT (SELECT count(*) FROM ({from})) <> (SELECT count(*) FROM ({into}))"
                ),
                bind,
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(Error::Layout(format!(
                "partition copy verification failed for {table}"
            )));
        }
    }
    let original_floor: Option<i64> = tx
        .query_row(
            &format!("SELECT floor FROM source.change_watermarks WHERE {FILTER}"),
            bind,
            |row| row.get(0),
        )
        .optional()?;
    if let Some(floor) = original_floor {
        let (first, last): (Option<i64>, Option<i64>) = tx.query_row(
            &format!("SELECT min(sequence), max(sequence) FROM main.change_events WHERE {FILTER}"),
            bind,
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let boundary = if floor > 0 {
            if let Some(first) = first {
                first - 1
            } else {
                // A nonzero floor with an empty retained log still requires resynchronization.
                let sequence: Option<i64> = tx
                    .query_row(
                        "SELECT seq FROM main.sqlite_sequence WHERE name='change_events'",
                        [],
                        |row| row.get(0),
                    )
                    .optional()?;
                sequence.unwrap_or(0).max(1)
            }
        } else {
            0
        };
        if first.is_none() && boundary > 0 {
            // Ensure any future event sequence follows the watermark.
            let changed = tx.execute(
                "UPDATE main.sqlite_sequence SET seq=max(seq,?1) WHERE name='change_events'",
                [boundary],
            )?;
            if changed == 0 {
                tx.execute(
                    "INSERT INTO main.sqlite_sequence(name,seq) VALUES ('change_events',?1)",
                    [boundary],
                )?;
            }
        }
        tx.execute(
            "INSERT INTO main.change_watermarks VALUES (?1,?2,?3,?4)",
            params![bind[0], bind[1], last.unwrap_or(boundary), boundary],
        )?;
    }
    tx.execute(
        "INSERT INTO main.partition_streams VALUES (?1,?2,lower(hex(randomblob(16))))",
        bind,
    )?;
    // Invalidate voice ownership, while preserving durable history.
    sqlite::recover_voice(&tx, Some(&record.scope))?;
    memory::index_scope(&tx, &record.scope)?;
    tx.commit()?;
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn clean(root: &Path, scope: &Scope, id: ShardId) -> Result<()> {
    let mut db = sqlite::open_writer(&shard_path(root, id))?;
    let tx = db.transaction()?;
    let bind = [&scope.tenant, &scope.partition];
    tx.execute(&format!("DELETE FROM memory_terms WHERE rowid IN (SELECT row_id FROM memory_entries WHERE {FILTER})"), bind)?;
    for table in TABLES
        .iter()
        .map(|(table, _)| *table)
        .chain(["change_watermarks", "partition_streams"])
    {
        tx.execute(&format!("DELETE FROM {table} WHERE {FILTER}"), bind)?;
    }
    tx.commit()?;
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
fn columns(tx: &Transaction<'_>, table: &str, excluded: Option<&str>) -> Result<String> {
    let mut statement = tx.prepare(&format!("PRAGMA main.table_info({table})"))?;
    let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
    let mut selected = Vec::new();
    for column in columns {
        let column = column?;
        if Some(column.as_str()) != excluded {
            selected.push(format!("\"{}\"", column.replace('"', "\"\"")));
        }
    }
    Ok(selected.join(","))
}

#[cfg(all(test, feature = "sqlite-backend"))]
mod tests {
    use super::*;
    use crate::{Database, Document, Mutation, Options};
    use serde_json::json;

    pub async fn copy_interruption(cutover: bool) {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.initial_shards = 2;
        let db = Database::open(options.clone()).await.unwrap();
        let (source, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let target = 2;
        let record = PartitionMove {
            scope: Scope {
                tenant: "tenant".into(),
                partition: "default".into(),
            },
            source,
            target,
        };
        let client = db.authenticate(&key).await.unwrap();
        client
            .transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "id".into(),
                    body: json!({"durable":true}),
                },
            }])
            .await
            .unwrap();
        db.close().await.unwrap();

        let mut catalog = Catalog::open(dir.path(), false).unwrap();
        catalog.begin_move(&record).unwrap();
        copy(dir.path(), &record).unwrap();
        if cutover {
            catalog.cut_over(&record).unwrap();
        }
        drop(catalog);

        let db = Database::open(options).await.unwrap();
        let client = db.authenticate(&key).await.unwrap();
        let (active, discarded) = if cutover {
            (target, source)
        } else {
            (source, target)
        };
        assert_eq!(client.shard_id(), active);
        assert!(
            client
                .get("notes".into(), "id".into())
                .await
                .unwrap()
                .is_some()
        );
        db.close().await.unwrap();
        let raw = rusqlite::Connection::open(shard_path(dir.path(), discarded)).unwrap();
        let count: i64 = raw
            .query_row("SELECT count(*) FROM documents", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);
        assert!(
            Catalog::open(dir.path(), false)
                .unwrap()
                .pending_moves()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn startup_discards_a_copy_before_catalog_cutover() {
        copy_interruption(false).await;
    }

    #[tokio::test]
    async fn startup_discards_the_old_copy_after_catalog_cutover() {
        copy_interruption(true).await;
    }
}
