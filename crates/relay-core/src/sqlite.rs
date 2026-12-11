use std::{path::Path, sync::Arc, time::Duration};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, TransactionBehavior,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    params, params_from_iter,
    types::{Value, ValueRef},
};

use crate::{
    AlignmentPoint, CommitReceipt, Document, Error, EventFilter, EventPage, MemoryRequest,
    MemoryResult, Mutation, Result, SessionFence, ShardId, SqlRows, SqlValue, SqliteDurability,
    StreamCursor, VersionedDocument, VoiceAction, VoiceResult, VoiceSession, VoiceTurn, events,
    memory,
    storage::{
        DocumentReadFence, DocumentSnapshot, GroupEntry, Idempotency, MemoryDiscovery, ReadReply,
        Scope, ShardReader, ShardWriter,
    },
    voice::SessionCoordinator,
    voice::{self, Gate},
    voice_runtime,
};

#[cfg(feature = "native-multimodel")]
#[path = "sqlite_graph.rs"]
mod graph;
#[path = "document_query_sqlite.rs"]
mod structured_documents;

pub(crate) const SHARD_APPLICATION_ID: u32 = 0x52445348;
pub(crate) const SHARD_SCHEMA_VERSION: u32 = 11;
const MAX_SQL_BYTES: usize = 1024 * 1024;
const READER_BUSY_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct SqliteReader(Connection, Arc<events::ChangeRing>);
pub(crate) struct SqliteWriter(Connection, Arc<events::ChangeRing>, ShardId);

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        if matches!(&error, rusqlite::Error::SqliteFailure(details, _)
            if details.code == rusqlite::ErrorCode::DiskFull)
        {
            Self::StorageFull
        } else {
            Self::Storage(Box::new(error))
        }
    }
}

pub(crate) fn verify_capabilities() -> Result<()> {
    use rusqlite::backup::{Backup, StepResult};

    let source = Connection::open_in_memory()?;
    let mut destination = Connection::open_in_memory()?;
    source.execute_batch(
        "CREATE VIRTUAL TABLE probe USING fts5(body);
                          INSERT INTO probe VALUES ('relaydb');",
    )?;
    let jsonb: bool =
        source.query_row("SELECT json_valid(jsonb('{}'), 8)", [], |row| row.get(0))?;
    if !jsonb
        || !matches!(
            Backup::new(&source, &mut destination)?.step(-1)?,
            StepResult::Done
        )
    {
        return Err(Error::Layout(
            "SQLite JSONB or backup capability check failed".into(),
        ));
    }
    let fts_matches: i64 = destination.query_row(
        "SELECT count(*) FROM probe WHERE probe MATCH 'relaydb'",
        [],
        |row| row.get(0),
    )?;
    destination.authorizer(Some(|_: AuthContext<'_>| Authorization::Deny))?;
    if fts_matches != 1
        || !matches!(
            destination.prepare("SELECT 1"),
            Err(rusqlite::Error::SqliteFailure(error, _))
                if error.code == rusqlite::ErrorCode::AuthorizationForStatementDenied
        )
    {
        return Err(Error::Layout(
            "SQLite FTS5 or authorizer capability check failed".into(),
        ));
    }
    Ok(())
}

pub(crate) fn open_writer(path: &Path) -> Result<Connection> {
    if rusqlite::version_number() < 3_054_000 {
        return Err(Error::Layout(
            "SQLite 3.54.0 or later is required for WAL".into(),
        ));
    }
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(2))?;
    connection.set_prepared_statement_cache_capacity(64);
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
    migrations: &[&str],
) -> Result<()> {
    let current_id: u32 = connection.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let create = current_id == 0 && version == 0 && allow_create;
    let latest = migrations.len() as u32;
    if !create && (current_id != application_id || !(1..=latest).contains(&version)) {
        let path = connection.path().unwrap_or("<unknown>");
        return Err(Error::Layout(format!(
            "{path}: SQLite application ID {current_id:#x} or schema version {version} is incompatible with application ID {application_id:#x} and supported versions 1–{latest}"
        )));
    }
    if version == latest {
        return Ok(());
    }

    let path = connection.path().unwrap_or("<unknown>").to_owned();
    let migration_error = |stage: &str, error: rusqlite::Error| match Error::from(error) {
        Error::StorageFull => Error::StorageFull,
        error => Error::Layout(format!(
            "{path}: SQLite migration from schema {version} to {latest} failed at {stage}: {error}"
        )),
    };
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| migration_error("begin", error))?;
    if create {
        transaction
            .pragma_update(None, "application_id", application_id)
            .map_err(|error| migration_error("application identity", error))?;
    }
    for (index, migration) in migrations.iter().enumerate().skip(version as usize) {
        transaction
            .execute_batch(migration)
            .map_err(|error| migration_error(&format!("schema step {}", index + 1), error))?;
    }
    transaction
        .pragma_update(None, "user_version", latest)
        .map_err(|error| migration_error("schema version", error))?;
    transaction
        .commit()
        .map_err(|error| migration_error("commit", error))?;
    Ok(())
}

impl SqliteWriter {
    pub(crate) fn configure_durability(&self, profile: SqliteDurability) -> Result<()> {
        let synchronization = match profile {
            SqliteDurability::Strict => "FULL",
            SqliteDurability::Balanced => "NORMAL",
        };
        self.0.pragma_update(None, "synchronous", synchronization)?;
        Ok(())
    }

    #[cfg(feature = "native-storage")]
    pub(crate) fn enable_fullfsync(&self) -> Result<()> {
        self.0
            .execute_batch("PRAGMA fullfsync=ON; PRAGMA checkpoint_fullfsync=ON;")?;
        for name in ["fullfsync", "checkpoint_fullfsync"] {
            if self
                .0
                .pragma_query_value(None, name, |row| row.get::<_, i64>(0))?
                != 1
            {
                return Err(Error::Layout(format!("SQLite did not enable {name}")));
            }
        }
        Ok(())
    }

    pub fn open(
        path: &Path,
        shard: ShardId,
        allow_create: bool,
        ring: Arc<events::ChangeRing>,
        recover: bool,
    ) -> Result<Self> {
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
            &[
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
                "
            ALTER TABLE documents RENAME TO documents_v1;
            CREATE TABLE documents (
                tenant_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                collection TEXT NOT NULL,
                id TEXT NOT NULL,
                body TEXT NOT NULL,
                version INTEGER NOT NULL CHECK (version > 0),
                PRIMARY KEY (tenant_id, partition_id, collection, id)
            ) STRICT, WITHOUT ROWID;
            INSERT INTO documents
                SELECT tenant_id, 'default', collection, id, body, 1 FROM documents_v1;
            DROP TABLE documents_v1;
            CREATE TABLE document_revision (
                tenant_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                version INTEGER NOT NULL CHECK (version > 0),
                PRIMARY KEY (tenant_id, partition_id)
            ) STRICT, WITHOUT ROWID;
            CREATE TABLE idempotency (
                tenant_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                key TEXT NOT NULL,
                fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
                response TEXT NOT NULL,
                PRIMARY KEY (tenant_id, partition_id, key)
            ) STRICT, WITHOUT ROWID;",
                events::MIGRATION,
                events::MIGRATION_FILTERS,
                voice::MIGRATION,
                voice_runtime::MIGRATION,
                memory::MIGRATION,
                crate::rebalance::SHARD_MIGRATION,
                events::MIGRATION_RETENTION,
                "CREATE TABLE graph_keys (
                   tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, key BLOB NOT NULL, value BLOB NOT NULL,
                   PRIMARY KEY (tenant_id, partition_id, key)
                 ) STRICT, WITHOUT ROWID;",
                crate::agent_retention::MIGRATION,
            ],
        )?;
        let stored_id: ShardId =
            connection.query_row("SELECT id FROM shard_identity", [], |r| r.get(0))?;
        if stored_id != shard {
            return Err(Error::Layout(format!(
                "shard {shard} contains shard {stored_id}"
            )));
        }
        if allow_create
            && connection.query_row(
                "SELECT EXISTS (SELECT 1 FROM documents UNION ALL SELECT 1 FROM idempotency UNION ALL SELECT 1 FROM document_revision UNION ALL SELECT 1 FROM change_watermarks UNION ALL SELECT 1 FROM voice_sessions UNION ALL SELECT 1 FROM memory_entries)",
                [],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Error::Layout(format!(
                "unpublished shard {shard} already contains records"
            )));
        }

        if recover {
            let recovery = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            recover_voice(&recovery, None)?;
            recovery.commit()?;
        }
        Ok(Self(connection, ring, shard))
    }
}

pub(crate) fn recover_voice(connection: &Connection, scope: Option<&Scope>) -> Result<()> {
    let now = crate::credentials::unix_seconds()? as i64;
    let tenant = scope.map(|scope| &scope.tenant);
    let partition = scope.map(|scope| &scope.partition);
    connection.execute(
        "INSERT INTO voice_context_versions
         SELECT tenant_id,partition_id,1 FROM voice_sessions
         WHERE expires_at>?1 AND (?2 IS NULL OR (tenant_id=?2 AND partition_id=?3))
         GROUP BY tenant_id,partition_id
         ON CONFLICT(tenant_id,partition_id) DO UPDATE SET version=version+1",
        rusqlite::params![now, tenant, partition],
    )?;
    connection.execute(
        "UPDATE voice_sessions AS s
         SET turn_epoch=turn_epoch+EXISTS (
             SELECT 1 FROM voice_turns t
             WHERE t.tenant_id=s.tenant_id AND t.partition_id=s.partition_id
               AND t.session_id=s.session_id AND t.generation=s.generation
               AND t.turn_epoch=s.turn_epoch
         ), generation=lower(hex(randomblob(16))), lease_expires_at=0
         WHERE expires_at>?1 AND (?2 IS NULL OR (tenant_id=?2 AND partition_id=?3))",
        rusqlite::params![now, tenant, partition],
    )?;
    Ok(())
}

impl SqliteReader {
    pub fn open(path: &Path, ring: Arc<events::ChangeRing>) -> Result<Self> {
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        connection.busy_timeout(READER_BUSY_TIMEOUT)?;
        connection.execute_batch(
            "PRAGMA query_only = ON; PRAGMA trusted_schema = OFF; PRAGMA cache_size = -512;",
        )?;
        connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_SQL_BYTES as i32)?;
        Ok(Self(connection, ring))
    }

    fn read_document(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String, i64)> {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    }

    fn decode_document((id, body, version): (String, String, i64)) -> Result<VersionedDocument> {
        Ok(VersionedDocument {
            document: Document {
                id,
                body: serde_json::from_str(&body)?,
            },
            version,
        })
    }

    fn select(&self, sql: &str, parameters: &[Value], limit: u32) -> Result<SqlRows> {
        let mut statement = self.0.prepare(sql)?;
        if !statement.readonly() || statement.column_count() == 0 {
            return Err(Error::Invalid("expected a read-only SELECT"));
        }
        let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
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

struct SqliteDocumentView<'a>(&'a Connection, &'a Scope);

impl SqliteDocumentView<'_> {
    /// Visit raw rows in request order. The left join represents each miss as
    /// a row of NULL values. Callers may stop before decoding the remainder.
    fn visit_many(
        &self,
        collection: &str,
        ids: &[String],
        mut visit: impl FnMut(&rusqlite::Row<'_>) -> Result<bool>,
    ) -> Result<bool> {
        use crate::storage::SNAPSHOT_BATCH_KEYS;
        if ids.len() > SNAPSHOT_BATCH_KEYS {
            return Err(Error::Overloaded);
        }
        if ids.is_empty() {
            return Ok(true);
        }
        let sql = "WITH wanted(position, id) AS (
            VALUES (0,?4),(1,?5),(2,?6),(3,?7),(4,?8),(5,?9),(6,?10),(7,?11),
                   (8,?12),(9,?13),(10,?14),(11,?15),(12,?16),(13,?17),(14,?18),(15,?19)
        )
        SELECT d.id, d.body, d.version FROM wanted
        LEFT JOIN documents AS d
          ON d.tenant_id=?1 AND d.partition_id=?2 AND d.collection=?3 AND d.id=wanted.id
        WHERE wanted.id IS NOT NULL ORDER BY wanted.position";
        let mut bind = [None; SNAPSHOT_BATCH_KEYS + 3];
        bind[..3].copy_from_slice(&[
            Some(self.1.tenant.as_str()),
            Some(self.1.partition.as_str()),
            Some(collection),
        ]);
        for (parameter, id) in bind[3..].iter_mut().zip(ids) {
            *parameter = Some(id.as_str());
        }
        let mut statement = self.0.prepare_cached(sql)?;
        let mut rows = statement.query(rusqlite::params_from_iter(bind))?;
        while let Some(row) = rows.next()? {
            if !visit(row)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl DocumentSnapshot for SqliteDocumentView<'_> {
    fn get(&self, collection: &str, id: &str) -> Result<Option<VersionedDocument>> {
        self.0
            .query_row(
                "SELECT id, body, version FROM documents
             WHERE tenant_id = ?1 AND partition_id = ?2 AND collection = ?3 AND id = ?4",
                params![self.1.tenant, self.1.partition, collection, id],
                SqliteReader::read_document,
            )
            .optional()?
            .map(SqliteReader::decode_document)
            .transpose()
    }

    fn get_many(
        &self,
        collection: &str,
        ids: &[String],
        check: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Vec<Option<VersionedDocument>>> {
        use crate::storage::SNAPSHOT_BATCH_KEYS;
        if ids.len() > SNAPSHOT_BATCH_KEYS {
            return Err(Error::Overloaded);
        }
        check()?;
        if let [id] = ids {
            return Ok(vec![self.get(collection, id)?]);
        }
        let mut results = Vec::with_capacity(ids.len());
        self.visit_many(collection, ids, |row| {
            check()?;
            let id: Option<String> = row.get(0)?;
            let document = match id {
                Some(id) => Some(SqliteReader::decode_document((
                    id,
                    row.get(1)?,
                    row.get(2)?,
                ))?),
                None => None,
            };
            results.push(document);
            Ok(true)
        })?;
        Ok(results)
    }

    fn list(&self, collection: &str, after: &str, limit: u32) -> Result<Vec<VersionedDocument>> {
        let mut statement = self.0.prepare(
            "SELECT id, body, version FROM documents
             WHERE tenant_id = ?1 AND partition_id = ?2 AND collection = ?3 AND id > ?4
             ORDER BY id LIMIT ?5",
        )?;
        let rows = statement.query_map(
            params![self.1.tenant, self.1.partition, collection, after, limit],
            SqliteReader::read_document,
        )?;
        rows.map(|row| SqliteReader::decode_document(row?))
            .collect()
    }
}

impl ShardReader for SqliteReader {
    #[cfg(feature = "advanced-document-query")]
    fn join_documents(
        &mut self,
        scope: &Scope,
        query: &crate::document_query::join::DocumentJoin,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::join::DocumentJoinResult>> {
        structured_documents::read_join(&mut self.0, scope, query, deadline)
            .map(ReadReply::unmetered)
    }

    fn memory_snapshot(
        &mut self,
        scope: &Scope,
        discover: MemoryDiscovery<'_>,
    ) -> Result<(Vec<VersionedDocument>, bool)> {
        let transaction = self.0.transaction()?;
        discover(&SqliteDocumentView(&transaction, scope))
    }

    #[cfg(feature = "native-multimodel")]
    fn retrieval(
        &mut self,
        scope: &Scope,
        collection: &str,
        registry: &crate::retrieval::Registry,
        request: &crate::retrieval::SearchRequest,
        ctl: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::retrieval::SearchResult>> {
        ctl.check()?;
        let remaining = ctl
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        self.0.busy_timeout(READER_BUSY_TIMEOUT.min(remaining))?;
        let guard = ctl.clone();
        let result = (|| {
            self.0
                .progress_handler(512, Some(move || guard.check().is_err()))?;
            let tx = self.0.transaction()?;
            let mut view = graph::view(scope, collection, &tx);
            view.store.scratch = Some(crate::graph_query::ReadScratch::new(ctl));
            crate::retrieval::handle(&view, registry, request, ctl).map(ReadReply::unmetered)
        })();
        let cleared = self.0.progress_handler(0, None::<fn() -> bool>);
        self.0.busy_timeout(READER_BUSY_TIMEOUT)?;
        cleared?;
        ctl.check()?;
        result
    }
    #[cfg(feature = "native-multimodel")]
    fn graph_query(
        &mut self,
        scope: &Scope,
        collection: &str,
        query: &crate::GraphQuery,
        control: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::GraphResult>> {
        control.check()?;
        let left = control
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        self.0.busy_timeout(READER_BUSY_TIMEOUT.min(left))?;
        let signal = control.clone();
        let result = (|| {
            self.0
                .progress_handler(512, Some(move || signal.check().is_err()))?;
            let tx = self.0.transaction()?;
            let mut view = graph::view(scope, collection, &tx);
            view.store.scratch = Some(crate::graph_query::ReadScratch::new(control));
            crate::graph_query::execute(&view, query, control).map(ReadReply::unmetered)
        })();
        let cleared = self.0.progress_handler(0, None::<fn() -> bool>);
        self.0.busy_timeout(READER_BUSY_TIMEOUT)?;
        cleared?;
        control.check()?;
        result
    }
    #[cfg(feature = "native-multimodel")]
    fn model_node(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Node>>> {
        use crate::graph_store::GraphSnapshot;
        let tx = self.0.unchecked_transaction()?;
        Ok(ReadReply::unmetered(
            graph::view(scope, c, &tx).node(id, None)?.map(|r| r.node),
        ))
    }
    #[cfg(feature = "native-multimodel")]
    fn model_edge(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Edge>>> {
        use crate::graph_store::GraphSnapshot;
        let tx = self.0.unchecked_transaction()?;
        Ok(ReadReply::unmetered(
            graph::view(scope, c, &tx).edge(id, None)?.map(|r| r.edge),
        ))
    }
    #[cfg(feature = "native-multimodel")]
    fn model_traverse(
        &self,
        scope: &Scope,
        c: &str,
        query: crate::Traversal,
    ) -> Result<ReadReply<Vec<crate::Edge>>> {
        let tx = self.0.unchecked_transaction()?;
        crate::graph_store::traverse(&graph::view(scope, c, &tx), query).map(ReadReply::unmetered)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_embedding(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Embedding>>> {
        use crate::graph_store::GraphSnapshot;
        graph::view(scope, c, &self.0)
            .embedding(id)
            .map(ReadReply::unmetered)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_nearest(
        &self,
        scope: &Scope,
        c: &str,
        values: &[f32],
        distance: crate::Distance,
        filter: &std::collections::BTreeMap<String, String>,
        k: usize,
    ) -> Result<ReadReply<Vec<crate::Neighbor>>> {
        let tx = self.0.unchecked_transaction()?;
        graph::nearest(&tx, scope, c, values, distance, filter, k).map(ReadReply::unmetered)
    }
    fn search_memory(
        &self,
        scope: &Scope,
        request: MemoryRequest,
    ) -> Result<ReadReply<MemoryResult>> {
        if !request.is_read() {
            return Err(Error::Invalid("expected memory search"));
        }
        let tx = self.0.unchecked_transaction()?;
        memory::run(&tx, scope, request).map(ReadReply::unmetered)
    }

    fn get(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<crate::storage::ReadReply<Option<VersionedDocument>>> {
        SqliteDocumentView(&self.0, scope)
            .get(collection, id)
            .map(ReadReply::unmetered)
    }

    fn list(
        &self,
        scope: &Scope,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<crate::storage::ReadReply<Vec<VersionedDocument>>> {
        SqliteDocumentView(&self.0, scope)
            .list(collection, after_id, limit)
            .map(ReadReply::unmetered)
    }

    fn query_documents(
        &mut self,
        scope: &Scope,
        collection: &str,
        plan: &crate::document_query::DocumentPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
        #[cfg(feature = "relayql")] schema: Option<crate::document_query::relayql::SchemaStamp>,
    ) -> Result<ReadReply<crate::document_query::DocumentQueryResult>> {
        #[cfg(feature = "relayql")]
        if let Some(schema) = schema {
            return structured_documents::read_prepared(
                &mut self.0,
                scope,
                collection,
                plan,
                deadline,
                schema,
            )
            .map(ReadReply::unmetered);
        }
        structured_documents::read(&mut self.0, scope, collection, plan, deadline)
            .map(ReadReply::unmetered)
    }

    #[cfg(feature = "relayql")]
    fn relayql_schema_stamp(
        &mut self,
        _scope: &Scope,
        _collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<crate::document_query::relayql::SchemaStamp> {
        deadline
            .as_ref()
            .map_or(Ok(()), crate::request_deadline::RequestDeadline::check)?;
        structured_documents::relayql_schema_stamp(&self.0)
    }

    #[cfg(feature = "optimizer-statistics")]
    fn optimizer_statistics_sample(
        &mut self,
        scope: &Scope,
        collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::optimizer_stats::Sample>> {
        structured_documents::optimizer_statistics_sample(&mut self.0, scope, collection, deadline)
            .map(ReadReply::unmetered)
    }

    #[cfg(feature = "reactive-subscriptions")]
    fn reactive_snapshot(
        &mut self,
        scope: &Scope,
        collection: &str,
        target: &crate::reactive_documents::TargetPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::reactive_documents::ReactiveSnapshot>> {
        structured_documents::reactive_snapshot(&mut self.0, scope, collection, target, deadline)
            .map(ReadReply::unmetered)
    }

    fn replay(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<crate::storage::ReadReply<EventPage>> {
        events::replay(&self.0, &self.1, scope, after, filter, limit, tail)
            .map(crate::storage::ReadReply::unmetered)
    }

    fn voice_read(&self, scope: &Scope, action: VoiceAction) -> Result<ReadReply<VoiceResult>> {
        if !action.is_read() {
            return Err(Error::Invalid("expected a voice read operation"));
        }
        let tx = self.0.unchecked_transaction()?;
        Ok(ReadReply::unmetered(
            voice_runtime::run(&tx, scope, action)?.0,
        ))
    }

    fn voice_lease(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        lease: Option<&str>,
    ) -> Result<Option<u64>> {
        let tx = self.0.unchecked_transaction()?;
        voice_runtime::lease_check(&tx, scope, fence, lease)
    }

    fn voice_session(&self, scope: &Scope, id: &str) -> Result<VoiceSession> {
        voice::session(&self.0, scope, id)
    }

    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expiry_scan(
        &self,
        scope: &Scope,
        after: &str,
        grace_seconds: u64,
    ) -> Result<crate::database::voice_expiry::ExpiryScan> {
        use crate::database::voice_expiry::{ExpiryEntry, ExpiryScan, SCAN_ROWS};

        let now = crate::credentials::unix_seconds()?;
        let mut statement = self.0.prepare_cached(
            "SELECT session_id, generation, turn_epoch, expires_at, lease_expires_at
             FROM voice_sessions WHERE tenant_id=?1 AND partition_id=?2 AND session_id>?3
             ORDER BY session_id LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![scope.tenant, scope.partition, after, SCAN_ROWS as u32],
            |row| {
                Ok(ExpiryEntry {
                    fence: SessionFence {
                        session_id: row.get(0)?,
                        generation: row.get(1)?,
                        turn_epoch: row.get(2)?,
                    },
                    expires_at: row.get::<_, i64>(3)? as u64,
                    lease_expires_at: row.get::<_, i64>(4)? as u64,
                })
            },
        )?;
        ExpiryScan::collect(rows.map(|row| row.map_err(Into::into)), now, grace_seconds)
    }

    fn voice_check_transition(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        played_ms: Option<u32>,
    ) -> Result<Option<SessionFence>> {
        let tx = self.0.unchecked_transaction()?;
        let retry = voice::check_transition(&tx, scope, fence, request_id, true, played_ms)?;
        if let (None, Some(played_ms)) = (&retry, played_ms) {
            voice_runtime::validate_playback(&tx, scope, fence, played_ms)?;
        }
        Ok(retry)
    }

    fn voice_turn(
        &self,
        scope: &Scope,
        fence: &SessionFence,
    ) -> Result<ReadReply<Option<VoiceTurn>>> {
        voice::saved_turn(&self.0, scope, fence).map(ReadReply::unmetered)
    }

    fn query(&mut self, sql: &str, parameters: &[SqlValue], limit: u32) -> Result<SqlRows> {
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

#[cfg(feature = "workflow-event-triggers")]
impl SqliteWriter {
    fn voice_lifecycle(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        transition: crate::VoiceLifecycleTransition,
        expiry_grace: Option<u64>,
        coordinator: &SessionCoordinator,
    ) -> Result<bool> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(conversation) =
            voice_runtime::apply_lifecycle(&tx, scope, fence, transition, expiry_grace)?
        else {
            return Ok(false);
        };
        let events = events::record_voice(
            &tx,
            self.2,
            scope,
            fence,
            conversation,
            transition.operation(),
        )?;
        tx.commit()?;
        self.1.publish(events);
        coordinator.invalidate(scope, fence);
        Ok(true)
    }
}

impl ShardWriter for SqliteWriter {
    #[cfg(feature = "native-multimodel")]
    fn check_finalized_turn(&self, scope: &Scope, fence: &SessionFence) -> Result<()> {
        let session = voice::session(&self.0, scope, &fence.session_id)?;
        if session.fence != *fence {
            return Err(Error::StaleFence);
        }
        let finalized:bool = self.0.query_row("SELECT EXISTS(SELECT 1 FROM voice_turns WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND generation=?4 AND turn_epoch=?5)",params![scope.tenant,scope.partition,fence.session_id,fence.generation,fence.turn_epoch],|row|row.get(0))?;
        if !finalized {
            return Err(Error::NotFound);
        }
        Ok(())
    }

    fn write_memory(&mut self, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult> {
        if request.is_read() {
            return Err(Error::Invalid("expected a memory write"));
        }
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = memory::run(&tx, scope, request)?;
        tx.commit()?;
        Ok(result)
    }

    fn sweep_expired_agent_memory(&mut self, now: i64, limit: u32) -> Result<usize> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count = crate::agent_retention::sweep(&transaction, now, limit)?;
        transaction.commit()?;
        Ok(count)
    }

    fn voice_action(
        &mut self,
        scope: &Scope,
        action: VoiceAction,
        coordinator: &SessionCoordinator,
    ) -> Result<ReadReply<VoiceResult>> {
        #[cfg(feature = "workflow-event-triggers")]
        if let VoiceAction::SessionLifecycle { fence, transition } = action {
            let changed = self.voice_lifecycle(scope, &fence, transition, None, coordinator)?;
            return Ok(ReadReply::unmetered(VoiceResult::Lifecycle { changed }));
        }
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let gate = action
            .provider_fence()
            .map(|fence| coordinator.gate(scope, fence))
            .transpose()?;
        let (result, cancel) = voice_runtime::run(&tx, scope, action)?;
        if let Some(fence) = cancel {
            coordinator.invalidate(scope, &fence);
        }
        let _permit = gate.as_ref().map(|gate| gate.begin_commit()).transpose()?;
        tx.commit()?;
        Ok(ReadReply::unmetered(result))
    }

    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expire(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        grace_seconds: u64,
        coordinator: &SessionCoordinator,
    ) -> Result<bool> {
        self.voice_lifecycle(
            scope,
            fence,
            crate::VoiceLifecycleTransition::Expire,
            Some(grace_seconds),
            coordinator,
        )
    }

    fn voice_open(
        &mut self,
        scope: &Scope,
        id: &str,
        conversation: &str,
        ttl: u64,
    ) -> Result<VoiceSession> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = voice::open(&tx, scope, id, conversation, ttl)?;
        voice_runtime::bump(&tx, scope)?;
        tx.commit()?;
        Ok(session)
    }

    fn voice_advance(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        interrupted: bool,
        lease: Option<&str>,
        played_ms: Option<u32>,
    ) -> Result<SessionFence> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(next) =
            voice::check_transition(&tx, scope, fence, request_id, interrupted, played_ms)?
        {
            return Ok(next);
        }
        if !interrupted {
            voice_runtime::lease_check(&tx, scope, fence, lease)?;
        }
        if let Some(played_ms) = played_ms {
            voice_runtime::confirm_playback(&tx, scope, fence, played_ms)?;
        }
        let next = voice::advance(&tx, scope, fence, request_id, interrupted, played_ms)?;
        voice_runtime::bump(&tx, scope)?;
        tx.commit()?;
        Ok(next)
    }

    fn voice_commit(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        turn: &VoiceTurn,
        gate: &Gate,
        lease: Option<&str>,
        alignment: Option<&[AlignmentPoint]>,
    ) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        voice_runtime::lease_check(&tx, scope, fence, lease)?;
        let alignment = alignment.map(serde_json::to_string).transpose()?;
        if let Some(saved) = voice::saved_turn(&tx, scope, fence)? {
            let stored: Option<String> = tx.query_row(
                "SELECT alignment FROM voice_turns WHERE tenant_id=?1 AND partition_id=?2
                 AND session_id=?3 AND generation=?4 AND turn_epoch=?5",
                params![
                    scope.tenant,
                    scope.partition,
                    fence.session_id,
                    fence.generation,
                    fence.turn_epoch
                ],
                |r| r.get(0),
            )?;
            return if saved == *turn && stored == alignment {
                Ok(())
            } else {
                Err(Error::IdempotencyConflict)
            };
        }
        let order = voice_runtime::bump(&tx, scope)?;
        voice::insert_turn(&tx, scope, fence, turn, alignment.as_deref(), order)?;
        let conversation_id = voice::session(&tx, scope, &fence.session_id)?.conversation_id;
        let events = events::record_turn(&tx, self.2, scope, fence, conversation_id)?;
        // Recheck the fence and lease at the last point before taking the commit permit.
        voice_runtime::lease_check(&tx, scope, fence, lease)?;
        let _permit = gate.begin_commit()?;
        tx.commit()?;
        self.1.publish(events);
        Ok(())
    }

    fn transact_with_fence(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        read_fence: Option<&DocumentReadFence>,
    ) -> Result<CommitReceipt> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(fence) = read_fence {
            let mut query = transaction.prepare_cached(
                "SELECT version FROM documents WHERE tenant_id=?1 AND partition_id=?2
                 AND collection=?3 AND id=?4",
            )?;
            for (collection, id, expected) in fence.versions() {
                let version: Option<i64> = query
                    .query_row(
                        params![scope.tenant, scope.partition, collection, id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if version != Some(*expected) {
                    return Err(Error::VersionConflict);
                }
            }
        }
        let mut events = Vec::new();
        let (receipt, _space) = Self::transact_in(
            &transaction,
            self.2,
            scope,
            mutations,
            idempotency,
            disk,
            &mut events,
        )?;
        if let Some(fence) = read_fence {
            fence.check_retained()?;
        }
        transaction.commit()?;
        self.1.publish(events);
        Ok(receipt)
    }

    fn transact_group(&mut self, entries: &mut [GroupEntry]) {
        if entries.is_empty() {
            return;
        }
        let transaction = match self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)
        {
            Ok(transaction) => transaction,
            Err(error) => {
                let error = Error::from(error);
                for entry in entries.iter_mut() {
                    entry.result = Some(Err(group_error(&error)));
                }
                return;
            }
        };
        let mut published = Vec::new();
        let mut reservations = Vec::new();
        let mut failed = false;
        for entry in entries.iter_mut() {
            let mut events = Vec::new();
            match Self::transact_in(
                &transaction,
                self.2,
                &entry.scope,
                &entry.mutations,
                entry.idempotency.as_ref(),
                entry.disk.as_deref(),
                &mut events,
            ) {
                Ok((receipt, space)) => {
                    reservations.extend(space);
                    published.extend(events);
                    entry.result = Some(Ok(receipt));
                }
                Err(error) => {
                    entry.result = Some(Err(error));
                    failed = true;
                    break;
                }
            }
        }
        if !failed {
            match transaction.commit() {
                Ok(()) => self.1.publish(published),
                Err(error) => {
                    let error = Error::from(error);
                    for entry in entries.iter_mut() {
                        entry.result = Some(Err(group_error(&error)));
                    }
                }
            }
            return;
        }
        // One request failed. Discard the coalesced transaction and replay the
        // batch one request at a time so every other request keeps its own
        // atomicity. Application-level failures are rare; the retry is cheaper
        // than a savepoint on every steady-state batch.
        drop(transaction);
        drop(reservations);
        for entry in entries.iter_mut() {
            entry.result = Some(self.transact_with_space(
                &entry.scope,
                &entry.mutations,
                entry.idempotency.as_ref(),
                entry.disk.as_deref(),
            ));
        }
    }
}

impl SqliteWriter {
    fn transact_in(
        transaction: &Connection,
        shard: ShardId,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        events_out: &mut Vec<crate::ChangeEvent>,
    ) -> Result<(CommitReceipt, Option<crate::disk_headroom::Reservation>)> {
        if let Some(request) = idempotency {
            let saved = transaction
                .prepare_cached(
                    "SELECT fingerprint, response FROM idempotency
                     WHERE tenant_id = ?1 AND partition_id = ?2 AND key = ?3",
                )?
                .query_row(params![scope.tenant, scope.partition, request.key], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))
                })
                .optional()?;
            if let Some((fingerprint, response)) = saved {
                if fingerprint != request.fingerprint {
                    return Err(Error::IdempotencyConflict);
                }
                return Ok((serde_json::from_str(&response)?, None));
            }
        }

        let space = disk
            .map(crate::disk_headroom::WriteGrowth::reserve)
            .transpose()?;
        // Bump the partition revision once for the whole batch and hand each
        // mutating document the next version in request order.
        let non_delete = mutations
            .iter()
            .filter(|mutation| !matches!(mutation, Mutation::Delete { .. }))
            .count() as i64;
        let mut version = if non_delete == 0 {
            0
        } else {
            Self::bump_revision(transaction, scope, non_delete)? - non_delete + 1
        };
        let mut labels = Vec::with_capacity(mutations.len());
        #[cfg(feature = "native-multimodel")]
        let mut graph_changes = crate::graph_store::Changes::new();
        for mutation in mutations {
            #[cfg(feature = "native-multimodel")]
            graph::stage(transaction, scope, mutation, &mut graph_changes)?;
            labels.push(Self::change_labels(transaction, scope, mutation)?);
            Self::apply_mutation(transaction, scope, mutation, version)?;
            if !matches!(mutation, Mutation::Delete { .. }) {
                version += 1;
            }
        }
        #[cfg(feature = "native-multimodel")]
        graph::apply(transaction, scope, graph_changes)?;
        let events = events::record_batch(transaction, shard, scope, mutations, labels)?;
        let receipt = CommitReceipt { committed: true };
        if let Some(request) = idempotency {
            transaction
                .prepare_cached("INSERT INTO idempotency VALUES (?1, ?2, ?3, ?4, ?5)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    request.key,
                    request.fingerprint.as_slice(),
                    serde_json::to_string(&receipt)?
                ])?;
        }
        events_out.extend(events);
        Ok((receipt, space))
    }
}

#[derive(Debug)]
struct GroupTransaction(String);

impl std::fmt::Display for GroupTransaction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for GroupTransaction {}

fn group_error(error: &Error) -> Error {
    Error::Storage(Box::new(GroupTransaction(error.to_string())))
}

impl SqliteWriter {
    fn bump_revision(db: &Connection, scope: &Scope, by: i64) -> Result<i64> {
        Ok(db.query_row(
            "INSERT INTO document_revision VALUES (?1, ?2, ?3 + 1)
             ON CONFLICT (tenant_id, partition_id) DO UPDATE SET version = version + ?3
             RETURNING version",
            params![scope.tenant, scope.partition, by],
            |row| row.get(0),
        )?)
    }

    fn change_labels(
        db: &Connection,
        scope: &Scope,
        mutation: &Mutation,
    ) -> Result<events::Labels> {
        let labels = match mutation {
            Mutation::Insert { document, .. }
            | Mutation::Update { document, .. }
            | Mutation::Upsert { document, .. }
            | Mutation::CompareAndSwap { document, .. } => {
                events::Labels::from_body(&document.body)
            }
            Mutation::Delete { collection, id } => {
                let body: String = db.prepare_cached(
                    "SELECT body FROM documents WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4",
                )?.query_row(
                    params![scope.tenant, scope.partition, collection, id], |row| row.get(0),
                ).optional()?.ok_or(Error::NotFound)?;
                events::Labels::from_body(&serde_json::from_str(&body)?)
            }
        };
        Ok(labels)
    }

    fn apply_mutation(
        transaction: &Connection,
        scope: &Scope,
        mutation: &Mutation,
        version: i64,
    ) -> Result<()> {
        if let Mutation::Delete { collection, id } = mutation {
            let changed = transaction
                .prepare_cached(
                    "DELETE FROM documents WHERE tenant_id = ?1 AND partition_id = ?2
                     AND collection = ?3 AND id = ?4",
                )?
                .execute(params![scope.tenant, scope.partition, collection, id])?;
            return if changed == 0 {
                Err(Error::NotFound)
            } else {
                Ok(())
            };
        }

        let (collection, document, sql, expected_version, missing) = match mutation {
            Mutation::Insert {
                collection,
                document,
            } => (
                collection,
                document,
                "INSERT INTO documents VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING",
                None,
                Error::Conflict,
            ),
            Mutation::Update {
                collection,
                document,
            } => (
                collection,
                document,
                "UPDATE documents SET body = ?5, version = ?6
                 WHERE tenant_id = ?1 AND partition_id = ?2 AND collection = ?3 AND id = ?4",
                None,
                Error::NotFound,
            ),
            Mutation::Upsert {
                collection,
                document,
            } => (
                collection,
                document,
                "INSERT INTO documents VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (tenant_id, partition_id, collection, id)
                 DO UPDATE SET body = excluded.body, version = excluded.version",
                None,
                Error::Conflict,
            ),
            Mutation::CompareAndSwap {
                collection,
                document,
                expected_version,
            } => (
                collection,
                document,
                "UPDATE documents SET body = ?5, version = ?6
                 WHERE tenant_id = ?1 AND partition_id = ?2 AND collection = ?3 AND id = ?4
                 AND version = ?7",
                Some(*expected_version),
                Error::VersionConflict,
            ),
            Mutation::Delete { .. } => unreachable!("handled above"),
        };
        let body = serde_json::to_string(&document.body)?;
        let mut statement = transaction.prepare_cached(sql)?;
        let mut values: Vec<&dyn rusqlite::ToSql> = vec![
            &scope.tenant,
            &scope.partition,
            collection,
            &document.id,
            &body,
            &version,
        ];
        if let Some(expected) = &expected_version {
            values.push(expected);
        }
        if statement.execute(params_from_iter(values))? == 0 {
            return Err(missing);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::Worker;
    use serde_json::json;
    use tokio::sync::oneshot;

    #[test]
    fn balanced_is_local_to_the_writer_connection_and_reopen_defaults_strict() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shard.db");
        let writer = SqliteWriter::open(&path, 1, true, Arc::default(), true).unwrap();
        let synchronous = |db: &Connection| {
            db.pragma_query_value(None, "synchronous", |row| row.get::<_, u32>(0))
                .unwrap()
        };
        assert_eq!(SqliteDurability::default(), SqliteDurability::Strict);
        assert_eq!(synchronous(&writer.0), 2);
        writer
            .configure_durability(SqliteDurability::Balanced)
            .unwrap();
        assert_eq!(synchronous(&writer.0), 1);
        let mode: String = writer
            .0
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        let maintenance = open_writer(&path).unwrap();
        assert_eq!(synchronous(&maintenance), 2);
        drop(writer);
        let reopened = SqliteWriter::open(&path, 1, false, Arc::default(), false).unwrap();
        assert_eq!(synchronous(&reopened.0), 2);
    }

    #[tokio::test]
    async fn independent_writer_workers_commit_while_other_shard_is_writing() {
        let dir = tempfile::tempdir().unwrap();
        let first = SqliteWriter::open(&dir.path().join("first.db"), 1, true, Arc::default(), true)
            .unwrap();
        let first = Worker::start("first-test-writer".into(), first, 1).unwrap();
        let second =
            SqliteWriter::open(&dir.path().join("second.db"), 2, true, Arc::default(), true)
                .unwrap();
        let second = Worker::start("second-test-writer".into(), second, 1).unwrap();
        let (started, first_is_writing) = oneshot::channel();
        let (release, second_committed) = oneshot::channel();

        let held = first.call(move |writer| {
            let tx = writer
                .0
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "INSERT INTO documents VALUES ('tenant', 'default', 'messages', 'first', '{}', 1)",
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
                        &Scope {
                            tenant: "tenant".into(),
                            partition: "default".into(),
                        },
                        &[Mutation::Insert {
                            collection: "messages".into(),
                            document: Document {
                                id: "second".into(),
                                body: json!({}),
                            },
                        }],
                        None,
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

#[cfg(test)]
mod fault_tests {
    use super::*;

    #[test]
    fn sqlite_full_rolls_back_records_events_and_receipts_and_allows_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shard.db");
        let mut writer = SqliteWriter::open(&path, 1, true, Arc::default(), true).unwrap();
        let scope = Scope {
            tenant: "tenant".into(),
            partition: "default".into(),
        };
        let count: u32 = writer
            .0
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        writer
            .0
            .pragma_update(None, "max_page_count", count)
            .unwrap();
        let batch = [
            Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "small".into(),
                    body: serde_json::json!({"text":"first"}),
                },
            },
            Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "large".into(),
                    body: serde_json::json!({"text":"x".repeat(30 * 1024)}),
                },
            },
        ];
        let request = Idempotency {
            key: "request".into(),
            fingerprint: [7; 32],
        };
        assert!(matches!(
            writer.transact(&scope, &batch, Some(&request)),
            Err(Error::StorageFull)
        ));
        for table in [
            "documents",
            "change_events",
            "change_watermarks",
            "idempotency",
            "document_revision",
        ] {
            let records: u32 = writer
                .0
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(records, 0, "{table}");
        }

        writer
            .0
            .pragma_update(None, "max_page_count", count + 100)
            .unwrap();
        for _ in 0..2 {
            assert!(
                writer
                    .transact(&scope, &batch, Some(&request))
                    .unwrap()
                    .committed
            );
        }
        let events: u32 = writer
            .0
            .query_row("SELECT count(*) FROM change_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(events, 2);
    }

    #[test]
    fn migration_failure_keeps_original_schema_and_allows_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("migration.db");
        let mut db = open_writer(&path).unwrap();
        let v1 = "CREATE TABLE original (id INTEGER PRIMARY KEY); INSERT INTO original VALUES (1);";
        let v2 = "ALTER TABLE original ADD COLUMN label TEXT DEFAULT 'original';";
        let broken = "INSERT INTO original(id) VALUES (1);";
        initialize(&mut db, SHARD_APPLICATION_ID, true, &[v1]).unwrap();
        assert!(initialize(&mut db, SHARD_APPLICATION_ID, false, &[v1, v2, broken]).is_err());
        drop(db);
        let mut db = open_writer(&path).unwrap();
        let version: u32 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1);
        assert_eq!(
            db.prepare("SELECT * FROM original").unwrap().column_count(),
            1
        );
        initialize(&mut db, SHARD_APPLICATION_ID, false, &[v1, v2]).unwrap();
        let label: String = db
            .query_row("SELECT label FROM original WHERE id=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(label, "original");
    }
}
