use std::{path::Path, time::Duration};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    params, params_from_iter,
    types::{Value, ValueRef},
};

use crate::{
    Document, Error, Mutation, Result, ShardId, SqlRows, SqlValue,
    storage::{ShardReader, ShardWriter},
};

const SHARD_APPLICATION_ID: u32 = 0x52445348;
const MAX_SQL_BYTES: usize = 1024 * 1024;

pub(crate) struct SqliteReader(Connection);
pub(crate) struct SqliteWriter(Connection);

pub(crate) fn open_writer(path: &Path) -> Result<Connection> {
    if rusqlite::version_number() < 3_051_003 {
        return Err(Error::Layout(
            "SQLite 3.51.3 or later is required for WAL".into(),
        ));
    }
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(2))?;
    let mode: String = connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if mode != "wal" {
        return Err(Error::Layout("SQLite failed to enable WAL".into()));
    }
    connection.execute_batch(
        "PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;
         PRAGMA trusted_schema = OFF; PRAGMA cache_size = -512;",
    )?;
    Ok(connection)
}

pub(crate) fn initialize(
    connection: &mut Connection,
    application_id: u32,
    allow_create: bool,
    schema: &str,
) -> Result<()> {
    let current_id: u32 = connection.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    match (current_id, version) {
        (id, 1) if id == application_id => Ok(()),
        (0, 0) if allow_create => {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute_batch(schema)?;
            transaction.pragma_update(None, "application_id", application_id)?;
            transaction.pragma_update(None, "user_version", 1)?;
            transaction.commit()?;
            Ok(())
        }
        _ => Err(Error::Layout(format!(
            "unexpected SQLite application ID {current_id:#x} or schema version {version}"
        ))),
    }
}

impl SqliteWriter {
    pub fn open(path: &Path, shard: ShardId, allow_create: bool) -> Result<Self> {
        if !allow_create && !path.is_file() {
            return Err(Error::Layout(format!(
                "missing cataloged shard {shard}: {}",
                path.display()
            )));
        }

        let mut connection = open_writer(path)?;
        initialize(
            &mut connection,
            SHARD_APPLICATION_ID,
            allow_create,
            &format!(
                "CREATE TABLE shard_identity (id INTEGER PRIMARY KEY) STRICT;
             INSERT INTO shard_identity (id) VALUES ({shard});
             CREATE TABLE documents (
                 tenant_id TEXT NOT NULL,
                 collection TEXT NOT NULL,
                 id TEXT NOT NULL,
                 body TEXT NOT NULL,
                 PRIMARY KEY (tenant_id, collection, id)
             ) STRICT, WITHOUT ROWID;"
            ),
        )?;
        let stored_id: ShardId =
            connection.query_row("SELECT id FROM shard_identity", [], |r| r.get(0))?;
        if stored_id != shard {
            return Err(Error::Layout(format!(
                "shard {shard} contains shard {stored_id}"
            )));
        }
        if allow_create
            && connection.query_row("SELECT EXISTS (SELECT 1 FROM documents)", [], |r| {
                r.get::<_, bool>(0)
            })?
        {
            return Err(Error::Layout(format!(
                "unpublished shard {shard} already contains records"
            )));
        }

        Ok(Self(connection))
    }
}

impl SqliteReader {
    pub fn open(path: &Path) -> Result<Self> {
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        connection.busy_timeout(Duration::from_secs(2))?;
        connection.execute_batch(
            "PRAGMA query_only = ON; PRAGMA trusted_schema = OFF; PRAGMA cache_size = -512;",
        )?;
        connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_SQL_BYTES as i32)?;
        Ok(Self(connection))
    }

    fn read_document(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String)> {
        Ok((row.get(0)?, row.get(1)?))
    }

    fn decode_document((id, body): (String, String)) -> Result<Document> {
        Ok(Document {
            id,
            body: serde_json::from_str(&body)?,
        })
    }

    fn select(&self, sql: &str, parameters: &[Value], limit: u32) -> Result<SqlRows> {
        let mut statement = self.0.prepare(sql)?;
        if !statement.readonly() || statement.column_count() == 0 {
            return Err(Error::Invalid("expected a read-only SELECT"));
        }
        let columns: Vec<String> = statement
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut cursor = statement.query(params_from_iter(parameters))?;
        let mut rows = Vec::new();
        let mut byte_count = 0;
        while let Some(row) = cursor.next()? {
            if rows.len() == limit as usize {
                return Err(Error::Invalid(
                    "SQL row limit exceeded; add a LIMIT or narrower predicate",
                ));
            }
            let mut values = Vec::with_capacity(columns.len());
            for index in 0..columns.len() {
                let value = match row.get_ref(index)? {
                    ValueRef::Null => SqlValue::Null,
                    ValueRef::Integer(value) => SqlValue::Integer(value),
                    ValueRef::Real(value) if value.is_finite() => SqlValue::Real(value),
                    ValueRef::Real(_) => {
                        return Err(Error::Invalid("SQL returned a non-finite number"));
                    }
                    ValueRef::Text(value) => {
                        byte_count += value.len();
                        SqlValue::Text(
                            std::str::from_utf8(value)
                                .map_err(|_| Error::Invalid("SQL returned non-UTF-8 text"))?
                                .into(),
                        )
                    }
                    ValueRef::Blob(value) => {
                        byte_count += value.len();
                        SqlValue::Blob(value.to_vec())
                    }
                };
                if byte_count > MAX_SQL_BYTES {
                    return Err(Error::Invalid("SQL result exceeds the byte limit"));
                }
                values.push(value);
            }
            rows.push(values);
        }
        Ok(SqlRows { columns, rows })
    }
}

impl ShardReader for SqliteReader {
    fn get(&self, tenant: &str, collection: &str, id: &str) -> Result<Option<Document>> {
        self.0.query_row(
            "SELECT id, body FROM documents WHERE tenant_id = ?1 AND collection = ?2 AND id = ?3",
            params![tenant, collection, id],
            Self::read_document,
        ).optional()?.map(Self::decode_document).transpose()
    }

    fn list(
        &self,
        tenant: &str,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<Vec<Document>> {
        let mut statement = self.0.prepare(
            "SELECT id, body FROM documents
             WHERE tenant_id = ?1 AND collection = ?2 AND id > ?3 ORDER BY id LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![tenant, collection, after_id, limit],
            Self::read_document,
        )?;
        rows.map(|row| Self::decode_document(row?)).collect()
    }

    fn query(&self, sql: &str, parameters: &[SqlValue], limit: u32) -> Result<SqlRows> {
        let parameters: Vec<_> = parameters
            .iter()
            .map(|value| match value {
                SqlValue::Null => Value::Null,
                SqlValue::Integer(value) => Value::Integer(*value),
                SqlValue::Real(value) => Value::Real(*value),
                SqlValue::Text(value) => Value::Text(value.clone()),
                SqlValue::Blob(value) => Value::Blob(value.clone()),
            })
            .collect();

        self.0
            .authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Select | AuthAction::Recursive => Authorization::Allow,
                AuthAction::Read {
                    table_name: "documents",
                    ..
                } if context.database_name.is_none_or(|db| db == "main") => Authorization::Allow,
                AuthAction::Function {
                    function_name:
                        "count" | "min" | "max" | "sum" | "avg" | "length" | "json_extract",
                } => Authorization::Allow,
                _ => Authorization::Deny,
            }))?;

        // Interrupt expensive SQL even when it returns few rows.
        let mut ticks = 0;
        let result = self
            .0
            .progress_handler(
                1_000,
                Some(move || {
                    ticks += 1;
                    ticks >= 1_000
                }),
            )
            .map_err(Error::from)
            .and_then(|()| self.select(sql, &parameters, limit));
        let clear_progress = self.0.progress_handler(0, None::<fn() -> bool>);
        self.0
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
        clear_progress?;
        result
    }
}

impl ShardWriter for SqliteWriter {
    fn transact(&mut self, tenant: &str, mutations: &[Mutation]) -> Result<()> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for mutation in mutations {
            let changed = match mutation {
                Mutation::Insert { collection, document } => {
                    let changed = transaction.execute(
                        "INSERT INTO documents VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
                        params![tenant, collection, document.id, serde_json::to_string(&document.body)?],
                    )?;
                    if changed == 0 {
                        return Err(Error::Conflict);
                    }
                    changed
                }
                Mutation::Update { collection, document } => transaction.execute(
                    "UPDATE documents SET body = ?4 WHERE tenant_id = ?1 AND collection = ?2 AND id = ?3",
                    params![tenant, collection, document.id, serde_json::to_string(&document.body)?],
                )?,
                Mutation::Upsert { collection, document } => transaction.execute(
                    "INSERT INTO documents VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (tenant_id, collection, id) DO UPDATE SET body = excluded.body",
                    params![tenant, collection, document.id, serde_json::to_string(&document.body)?],
                )?,
                Mutation::Delete { collection, id } => transaction.execute(
                    "DELETE FROM documents WHERE tenant_id = ?1 AND collection = ?2 AND id = ?3",
                    params![tenant, collection, id],
                )?,
            };

            if changed == 0 {
                return Err(Error::NotFound);
            }
        }
        transaction.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::Worker;
    use serde_json::json;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn independent_writer_workers_commit_while_other_shard_is_writing() {
        let dir = tempfile::tempdir().unwrap();
        let first = SqliteWriter::open(&dir.path().join("first.db"), 1, true).unwrap();
        let first = Worker::start("first-test-writer".into(), first, 1).unwrap();
        let second = SqliteWriter::open(&dir.path().join("second.db"), 2, true).unwrap();
        let second = Worker::start("second-test-writer".into(), second, 1).unwrap();
        let (started, first_is_writing) = oneshot::channel();
        let (release, second_committed) = oneshot::channel();

        let held = first.call(move |writer| {
            let tx = writer
                .0
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "INSERT INTO documents VALUES ('tenant', 'messages', 'first', '{}')",
                [],
            )?;
            started.send(()).map_err(|_| Error::WorkerStopped)?;
            second_committed
                .blocking_recv()
                .map_err(|_| Error::WorkerStopped)?;
            tx.commit()?;
            Ok(())
        });
        let independent = async {
            first_is_writing.await.unwrap();
            let result = second
                .call(|writer| {
                    writer.transact(
                        "tenant",
                        &[Mutation::Insert {
                            collection: "messages".into(),
                            document: Document {
                                id: "second".into(),
                                body: json!({}),
                            },
                        }],
                    )
                })
                .await;
            release.send(()).unwrap();
            result
        };

        let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(held, independent)
        })
        .await
        .unwrap();
        first_result.unwrap();
        second_result.unwrap();
    }
}
