use rusqlite::{
    Connection, OptionalExtension, Row, params, params_from_iter,
    types::{Value as SqliteValue, ValueRef},
};

use crate::{
    Error, Result,
    document_query::{
        DocumentAccess, DocumentPlan, DocumentQueryResult, FieldCondition, IndexCandidates,
        QueryPage, choose_index_candidates,
    },
    request_deadline::RequestDeadline,
    storage::{MAX_DOCUMENT_BYTES, SNAPSHOT_BATCH_KEYS, Scope},
};

use super::{READER_BUSY_TIMEOUT, SqliteDocumentView};

#[cfg(feature = "optimizer-statistics")]
use crate::document_query::optimizer_stats::{
    Declaration, MAX_INDEXES, RECORD_ID, Sample, ScalarType, StatisticsRead, candidate_preference,
    collect, namespace,
};

#[cfg(feature = "optimizer-statistics")]
pub(super) fn optimizer_statistics_sample(
    db: &mut Connection,
    scope: &Scope,
    collection: &str,
    deadline: Option<RequestDeadline>,
) -> Result<Sample> {
    with_deadline(db, deadline, |db, deadline| {
        let snapshot = db.transaction()?;
        let (source, _) = crate::events::position(&snapshot, scope)?;
        let declarations = optimizer_declarations(&snapshot)?;
        collect(
            &SqliteDocumentView(&snapshot, scope),
            collection,
            source,
            declarations,
            deadline,
        )
    })
}

#[cfg(feature = "optimizer-statistics")]
fn optimizer_declarations(db: &Connection) -> Result<Vec<Declaration>> {
    fn field(kind: &str, hex_name: &str) -> Option<(String, ScalarType, String)> {
        let name = String::from_utf8(hex::decode(hex_name).ok()?).ok()?;
        crate::document_query::validate_field(&name).ok()?;
        if hex::encode(&name) != hex_name {
            return None;
        }
        let (scalar, condition) = match kind {
            "bool" => (ScalarType::Bool, FieldCondition::Bool(false)),
            "text" => (ScalarType::Text, FieldCondition::Text("")),
            "number" => (
                ScalarType::Number,
                FieldCondition::Number {
                    min: None,
                    max: None,
                },
            ),
            _ => return None,
        };
        let (_, expression) = index_expression(&name, &condition);
        Some((name, scalar, expression))
    }
    fn decode(name: String, declaration: String) -> Option<Declaration> {
        let parts: Vec<_> = name
            .strip_prefix("relaydb_document_")?
            .splitn(6, '_')
            .collect();
        let mut result = vec![];
        match parts.as_slice() {
            [kind, field_hex] => result.push(field(kind, field_hex)?),
            ["pair", kind, first_hex, next_kind, next_hex] => {
                result.push(field(kind, first_hex)?);
                result.push(field(next_kind, next_hex)?);
            }
            _ => return None,
        }
        let expressions = result
            .iter()
            .map(|(_, _, expression)| expression.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let expected = format!(
            "CREATE INDEX \"{name}\" ON documents(tenant_id, partition_id, collection, {expressions}, id)"
        );
        (declaration == expected).then(|| {
            Declaration::new(
                name,
                result
                    .into_iter()
                    .map(|(field, kind, _)| (field, kind))
                    .collect(),
                declaration.as_bytes(),
            )
        })
    }

    let mut statement = db.prepare_cached(
        "SELECT name, sql FROM sqlite_schema WHERE type='index' AND tbl_name='documents' \
         AND name GLOB 'relaydb_document_*' AND length(name)<=320 AND length(sql)<=4096 LIMIT 32",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut declarations = Vec::new();
    for row in rows {
        let (name, sql) = row?;
        declarations.extend(decode(name, sql));
    }
    declarations.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    declarations.truncate(MAX_INDEXES);
    Ok(declarations)
}

fn statement(plan: &DocumentPlan) -> String {
    let columns = if plan.explain().access == DocumentAccess::Documents {
        "id, body, version"
    } else {
        "id"
    };
    let end = if plan.through().is_some() {
        " AND id <= ?6"
    } else {
        ""
    };
    // Only fixed SQL fragments are interpolated. All caller input is bound or
    // passed to the typed predicate evaluator after the scoped primary-key seek.
    format!(
        "SELECT {columns} FROM documents WHERE tenant_id=?1 AND partition_id=?2 \
         AND collection=?3 AND id>?4{end} ORDER BY id LIMIT ?5"
    )
}

pub(super) fn read(
    db: &mut Connection,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    deadline: Option<RequestDeadline>,
) -> Result<DocumentQueryResult> {
    with_deadline(db, deadline, |db, deadline| {
        read_snapshot(db, scope, collection, plan, deadline)
    })
}

#[cfg(feature = "relayql")]
pub(super) fn relayql_schema_stamp(
    db: &Connection,
) -> Result<crate::document_query::relayql::SchemaStamp> {
    let version = db.pragma_query_value(None, "schema_version", |row| row.get(0))?;
    Ok(crate::document_query::relayql::SchemaStamp::Sqlite(version))
}

#[cfg(feature = "relayql")]
pub(super) fn read_prepared(
    db: &mut Connection,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    deadline: Option<RequestDeadline>,
    expected: crate::document_query::relayql::SchemaStamp,
) -> Result<DocumentQueryResult> {
    with_deadline(db, deadline, |db, deadline| {
        let snapshot = db.transaction()?;
        if relayql_schema_stamp(&snapshot)? != expected {
            return Err(Error::PreparedQueryStale);
        }
        read_page(&snapshot, scope, collection, plan, deadline)
    })
}

fn with_deadline<T>(
    db: &mut Connection,
    deadline: Option<RequestDeadline>,
    read: impl FnOnce(&mut Connection, Option<&RequestDeadline>) -> Result<T>,
) -> Result<T> {
    let Some(deadline) = deadline else {
        return read(db, None);
    };
    deadline.check()?;
    db.busy_timeout(READER_BUSY_TIMEOUT.min(deadline.remaining()))?;
    let signal = deadline.clone();
    let result = (|| {
        db.progress_handler(512, Some(move || signal.check().is_err()))?;
        read(db, Some(&deadline))
    })();
    let cleared = db.progress_handler(0, None::<fn() -> bool>);
    db.busy_timeout(READER_BUSY_TIMEOUT)?;
    cleared?;
    deadline.check()?;
    result
}

#[cfg(feature = "advanced-document-query")]
pub(super) fn read_join(
    db: &mut Connection,
    scope: &Scope,
    query: &crate::document_query::join::DocumentJoin,
    deadline: Option<RequestDeadline>,
) -> Result<crate::document_query::join::DocumentJoinResult> {
    with_deadline(db, deadline, |db, deadline| {
        let snapshot = db.transaction()?;
        query.execute(&SqliteDocumentView(&snapshot, scope), deadline)
    })
}

#[cfg(feature = "reactive-subscriptions")]
pub(super) fn reactive_snapshot(
    db: &mut Connection,
    scope: &Scope,
    collection: &str,
    target: &crate::reactive_documents::TargetPlan,
    deadline: Option<RequestDeadline>,
) -> Result<crate::reactive_documents::ReactiveSnapshot> {
    use crate::{
        reactive_documents::{ReactiveSnapshot, ReactiveSnapshotData, TargetPlan},
        storage::{DocumentSnapshot, ReadReply},
    };

    with_deadline(db, deadline, |db, deadline| {
        let snapshot = db.transaction()?;
        let (cursor, _) = crate::events::position(&snapshot, scope)?;
        #[cfg(test)]
        crate::reactive_documents::snapshot_checkpoint(scope);
        let data = match target {
            TargetPlan::Key(id) => ReactiveSnapshotData::Record {
                record: SqliteDocumentView(&snapshot, scope).get(collection, id)?,
            },
            TargetPlan::Query(plan) => ReactiveSnapshotData::Page {
                page: Box::new(read_page(&snapshot, scope, collection, plan, deadline)?),
            },
            TargetPlan::Members {
                predicate,
                cursor: expected,
                ids,
            } => ReactiveSnapshotData::Members {
                versions: (cursor == *expected)
                    .then(|| {
                        let view = SqliteDocumentView(&snapshot, scope);
                        predicate.read_members(ids, deadline, |id| {
                            view.get(collection, id).map(ReadReply::unmetered)
                        })
                    })
                    .transpose()?,
            },
        };
        Ok(ReactiveSnapshot { cursor, data })
    })
}

fn read_snapshot(
    db: &mut Connection,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    deadline: Option<&RequestDeadline>,
) -> Result<DocumentQueryResult> {
    if plan.uses_indexes()
        && plan.field_conditions().next().is_some()
        && plan.explain().access != DocumentAccess::Empty
    {
        let snapshot = db.transaction()?;
        read_page(&snapshot, scope, collection, plan, deadline)
    } else {
        read_page(db, scope, collection, plan, deadline)
    }
}

fn read_page(
    db: &Connection,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    deadline: Option<&RequestDeadline>,
) -> Result<DocumentQueryResult> {
    let mut page = QueryPage::new(plan, deadline);
    let details = plan.explain();
    if details.access == DocumentAccess::Empty {
        return page.finish(true);
    }
    if plan.uses_indexes()
        && let Some(candidates) = document_index_candidates(db, scope, collection, plan, &mut page)?
        && let Some(ids) = page.use_index(candidates)?
    {
        if let Some(complete) = page.consume_index_only(&ids)? {
            return page.finish(complete);
        }
        let view = SqliteDocumentView(db, scope);
        for batch in ids.chunks(SNAPSHOT_BATCH_KEYS) {
            page.check()?;
            if !page.needs_candidate() {
                return page.finish(false);
            }
            page.note_document_batch();
            let scanned = view.visit_many(collection, batch, |row| {
                page.check()?;
                if !page.needs_candidate() {
                    return Ok(false);
                }
                if matches!(row.get_ref(0)?, ValueRef::Null) {
                    return Err(Error::Layout("dangling document field index".into()));
                }
                push_row(&mut page, row)?;
                Ok(true)
            })?;
            if !scanned {
                return page.finish(false);
            }
        }
        return page.finish(true);
    }
    let mut statement = db.prepare_cached(&statement(plan))?;
    let after = plan.after();
    let count = details.max_candidates;
    page.note_document_batch();
    let mut rows = if let Some(end) = plan.through() {
        statement.query(params![
            scope.tenant,
            scope.partition,
            collection,
            after,
            count,
            end
        ])?
    } else {
        statement.query(params![
            scope.tenant,
            scope.partition,
            collection,
            after,
            count
        ])?
    };
    while let Some(row) = rows.next()? {
        page.check()?;
        if !page.needs_candidate() {
            return page.finish(false);
        }
        push_row(&mut page, row)?;
    }
    page.finish(true)
}

fn push_row(page: &mut QueryPage<'_>, row: &Row<'_>) -> Result<()> {
    let id: &str = row
        .get_ref(0)?
        .as_str()
        .map_err(|_| Error::Layout("stored document id is not UTF-8 text".into()))?;
    page.push(id, || {
        let ValueRef::Text(body) = row.get_ref(1)? else {
            return Err(Error::Layout("stored document body is not text".into()));
        };
        if body.len() > MAX_DOCUMENT_BYTES {
            return Err(Error::Overloaded);
        }
        Ok((row.get(2)?, serde_json::from_slice(body)?, body.len()))
    })?;
    Ok(())
}

fn field_index(field: &str, condition: &FieldCondition<'_>) -> (String, String, String) {
    let (kind, expression) = index_expression(field, condition);
    let name = format!("relaydb_document_{kind}_{}", hex::encode(field));
    let declaration = format!(
        "CREATE INDEX \"{name}\" ON documents(tenant_id, partition_id, collection, {expression}, id)"
    );
    (name, expression, declaration)
}

fn index_expression(field: &str, condition: &FieldCondition<'_>) -> (&'static str, String) {
    // The typed planner already validated field names as simple ASCII labels.
    let path = format!("'$.\"{field}\"'");
    let kind = format!("json_type(body, {path})");
    let value = format!("json_extract(body, {path})");
    match condition {
        FieldCondition::Bool(_) => (
            "bool",
            format!("CASE WHEN {kind} IN ('true', 'false') THEN {value} END"),
        ),
        FieldCondition::Text(_) => (
            "text",
            format!("CASE WHEN {kind} = 'text' THEN {value} END"),
        ),
        FieldCondition::Number { .. } => (
            "number",
            format!("CASE WHEN {kind} IN ('integer', 'real') THEN CAST({value} AS REAL) END"),
        ),
    }
}

fn bind_condition(
    sql: &mut String,
    bindings: &mut Vec<SqliteValue>,
    expression: &str,
    condition: FieldCondition<'_>,
) {
    let mut bind = |operator: &str, value| {
        bindings.push(value);
        sql.push_str(&format!(" AND {expression} {operator} ?{}", bindings.len()));
    };
    match condition {
        FieldCondition::Bool(value) => bind("=", SqliteValue::Integer(i64::from(value))),
        FieldCondition::Text(value) => bind("=", SqliteValue::Text(value.to_owned())),
        FieldCondition::Number { min, max } => {
            // SQLite and serde_json parse the stored numeric text separately.
            // Widen each projected bound for decimal rounding at the edge.
            // Exact typed numeric equality and ordering remain residuals.
            if let Some(lower) = min
                .map(|min| {
                    min.as_f64()
                        .expect("finite JSON number")
                        .next_down()
                        .next_down()
                })
                .filter(|lower| lower.is_finite())
            {
                bind(">=", SqliteValue::Real(lower));
            }
            if let Some(upper) = max
                .map(|max| {
                    max.as_f64()
                        .expect("finite JSON number")
                        .next_up()
                        .next_up()
                })
                .filter(|upper| upper.is_finite())
            {
                bind("<=", SqliteValue::Real(upper));
            }
            sql.push_str(&format!(" AND {expression} IS NOT NULL"));
        }
    }
}

fn field_statement(
    name: &str,
    conditions: &[(&str, FieldCondition<'_>)],
    mut bindings: Vec<SqliteValue>,
) -> (String, Vec<SqliteValue>) {
    let mut sql = format!(
        "SELECT id FROM documents INDEXED BY \"{name}\" WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3",
    );
    for &(expression, condition) in conditions {
        bind_condition(&mut sql, &mut bindings, expression, condition);
    }
    // The engine can stop the ordered index at LIMIT. Stable primary-key
    // cursor ordering is established only after the interval fits.
    sql.push_str(&format!(" LIMIT ?{}", bindings.len() + 1));
    (sql, bindings)
}

fn document_index_candidates(
    db: &Connection,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    page: &mut QueryPage<'_>,
) -> Result<Option<IndexCandidates>> {
    #[cfg(feature = "optimizer-statistics")]
    let mut statistics = StatisticsRead::at(
        crate::storage::DocumentSnapshot::get(
            &SqliteDocumentView(db, scope),
            &namespace(collection),
            RECORD_ID,
        )?,
        || crate::events::position(db, scope).map(|(cursor, _)| cursor),
        || optimizer_declarations(db),
    )?;
    let is_installed = |name: &str, declaration: &str| -> Result<bool> {
        page.check()?;
        let installed: Option<String> = db.query_row(
            "SELECT sql FROM sqlite_schema WHERE type='index' AND tbl_name='documents' AND name=?1",
            [name],
            |row| row.get(0),
        ).optional()?;
        Ok(installed.as_deref() == Some(declaration))
    };
    let scan = |name: &str,
                conditions: &[(&str, FieldCondition<'_>)],
                limit: u32|
     -> Result<Vec<String>> {
        let (sql, mut bindings) = field_statement(
            name,
            conditions,
            vec![
                SqliteValue::Text(scope.tenant.clone()),
                SqliteValue::Text(scope.partition.clone()),
                SqliteValue::Text(collection.to_owned()),
            ],
        );
        bindings.push(SqliteValue::Integer(i64::from(limit)));
        let mut statement = db.prepare_cached(&sql)?;
        let mut rows = statement.query(params_from_iter(bindings))?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next()? {
            page.check()?;
            ids.push(row.get(0)?);
        }
        Ok(ids)
    };
    let mut composite = None;
    if plan.composite_enabled() {
        'candidate: for (leading, first) in plan.field_conditions() {
            if !matches!(first, FieldCondition::Bool(_) | FieldCondition::Text(_)) {
                continue;
            }
            for (field, second) in plan.field_conditions() {
                if field == leading {
                    continue;
                }
                let (leading_kind, leading_expr) = index_expression(leading, &first);
                let (kind, expression) = index_expression(field, &second);
                let name = format!(
                    "relaydb_document_pair_{leading_kind}_{}_{kind}_{}",
                    hex::encode(leading),
                    hex::encode(field)
                );
                let declaration = format!(
                    "CREATE INDEX \"{name}\" ON documents(tenant_id, partition_id, collection, {leading_expr}, {expression}, id)"
                );
                if is_installed(&name, &declaration)? {
                    let ids = scan(
                        &name,
                        &[(&leading_expr, first), (&expression, second)],
                        plan.index_candidate_budget(),
                    )?;
                    composite = Some((name, ids, vec![leading.to_owned(), field.to_owned()]));
                    break 'candidate;
                }
            }
        }
    }
    #[cfg(not(feature = "optimizer-statistics"))]
    let preferred = None;
    #[cfg(feature = "optimizer-statistics")]
    let preferred = candidate_preference(plan, &mut statistics, composite.is_some());
    let result = choose_index_candidates(plan, composite, preferred, |field, condition, limit| {
        let (name, expression, declaration) = field_index(field, &condition);
        if !is_installed(&name, &declaration)? {
            return Ok(None);
        }
        let ids = scan(&name, &[(&expression, condition)], limit)?;
        Ok(Some((name, ids, vec![field.to_owned()])))
    });
    #[cfg(feature = "optimizer-statistics")]
    page.note_optimizer_statistics(statistics.diagnostic());
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::document_query::{
        DocumentQuery, DocumentQueryData, DocumentRange, DocumentSelection,
    };
    const TABLE: &str = "CREATE TABLE documents (
        tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, collection TEXT NOT NULL,
        id TEXT NOT NULL, body TEXT NOT NULL, version INTEGER NOT NULL,
        PRIMARY KEY (tenant_id, partition_id, collection, id)
    ) STRICT, WITHOUT ROWID;";

    #[test]
    fn empty_plan_does_not_open_a_document_cursor() {
        let db = Connection::open_in_memory().unwrap();
        let plan = DocumentPlan::compile(DocumentQuery {
            after_id: Some("last".into()),
            through_id: Some("first".into()),
            scan_limit: 8,
            filters: vec![],
            ranges: vec![],
            select: DocumentSelection::Aggregate { sum_field: None },
        })
        .unwrap();
        let page = read_page(
            &db,
            &Scope {
                tenant: "tenant".into(),
                partition: "partition".into(),
            },
            "notes",
            &plan,
            None,
        )
        .unwrap();
        assert!(page.complete);
        assert_eq!(page.scanned, 0);
        assert_eq!(page.next_after, None);
        assert!(matches!(
            page.data,
            DocumentQueryData::Aggregate {
                count: 0,
                sum: None,
                sum_values: 0
            }
        ));
    }

    #[test]
    fn sql_plan_seeks_the_scoped_id_range_with_typed_predicates() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(TABLE).unwrap();
        let query = DocumentQuery {
            after_id: Some("first".into()),
            through_id: Some("last".into()),
            scan_limit: 8,
            filters: vec![],
            ranges: vec![DocumentRange {
                field: "weight".into(),
                min: Some(5.into()),
                max: None,
            }],
            select: DocumentSelection::Aggregate {
                sum_field: Some("weight".into()),
            },
        };
        let query = DocumentPlan::compile(query).unwrap();
        let plan: String = db
            .query_row(
                &format!("EXPLAIN QUERY PLAN {}", statement(&query)),
                params!["tenant", "partition", "notes", "first", 9, "last"],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("SEARCH documents USING PRIMARY KEY"),
            "{plan}"
        );
        assert!(
            plan.contains("tenant_id=? AND partition_id=? AND collection=? AND id>? AND id<?"),
            "{plan}"
        );
    }

    #[test]
    fn declared_numeric_index_limits_the_cursor_before_primary_id_sort() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(TABLE).unwrap();
        let min = 2.into();
        let max = 4.into();
        let condition = FieldCondition::Number {
            min: Some(&min),
            max: Some(&max),
        };
        let (name, expression, declaration) = field_index("amount", &condition);
        db.execute_batch(&declaration).unwrap();
        let (sql, mut bindings) = field_statement(
            &name,
            &[(&expression, condition)],
            vec![
                SqliteValue::Text("tenant".into()),
                SqliteValue::Text("partition".into()),
                SqliteValue::Text("notes".into()),
            ],
        );
        bindings.push(SqliteValue::Integer(9));
        let detail: String = db
            .query_row(
                &format!("EXPLAIN QUERY PLAN {sql}"),
                params_from_iter(bindings),
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            detail.contains(&format!("SEARCH documents USING COVERING INDEX {name}"))
                || detail.contains(&format!("SEARCH documents USING INDEX {name}")),
            "{detail}"
        );
        assert!(detail.contains("<expr>>? AND <expr><?"), "{detail}");
    }

    #[test]
    fn declared_postings_and_hydration_share_the_same_sqlite_snapshot() {
        let fixture = tempfile::NamedTempFile::new().unwrap();
        let writer = Connection::open(fixture.path()).unwrap();
        writer.execute_batch("PRAGMA journal_mode=WAL").unwrap();
        writer.execute_batch(TABLE).unwrap();
        let (_, _, declaration) = field_index("published", &FieldCondition::Bool(true));
        writer.execute_batch(&declaration).unwrap();
        writer
            .execute(
                "INSERT INTO documents VALUES('tenant','project','notes','row',?1,1)",
                [r#"{"published":true,"amount":3}"#],
            )
            .unwrap();
        let plan = DocumentPlan::compile(
            serde_json::from_value(serde_json::json!({
                "scan_limit": 64,
                "filters": [{"field":"published","value":true}],
                "select": {"kind":"full_aggregate","field":"amount"}
            }))
            .unwrap(),
        )
        .unwrap();
        let scope = Scope {
            tenant: "tenant".into(),
            partition: "project".into(),
        };
        let mut reader = Connection::open(fixture.path()).unwrap();
        let snapshot = reader.transaction().unwrap();
        let mut probe = QueryPage::new(&plan, None);
        assert_eq!(
            document_index_candidates(&snapshot, &scope, "notes", &plan, &mut probe)
                .unwrap()
                .unwrap()
                .ids,
            ["row"]
        );
        writer
            .execute(
                "UPDATE documents SET body=?1, version=2",
                [r#"{"published":false,"amount":5}"#],
            )
            .unwrap();
        let before = read_page(&snapshot, &scope, "notes", &plan, None).unwrap();
        assert!(
            matches!(before.data,DocumentQueryData::FullAggregate{values:Some(v)} if v.count==1 && v.sum==Some(3.0))
        );
        assert_eq!(before.plan.unwrap().access, DocumentAccess::FieldIndex);
        drop(snapshot);
        let after = read_snapshot(&mut reader, &scope, "notes", &plan, None).unwrap();
        assert!(
            matches!(after.data,DocumentQueryData::FullAggregate{values:Some(v)} if v.count==0)
        );
        // A familiar index name with incompatible definition must not drive
        // typed predicate selection.
        let (name, _, _) = field_index("published", &FieldCondition::Bool(true));
        writer
            .execute_batch(&format!(
                "DROP INDEX \"{name}\"; CREATE INDEX \"{name}\" ON documents(id)"
            ))
            .unwrap();
        let fallback = read_snapshot(&mut reader, &scope, "notes", &plan, None).unwrap();
        assert_eq!(fallback.plan.unwrap().access, DocumentAccess::Documents);
    }
}
