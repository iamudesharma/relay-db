use super::*;
use crate::graph_query::ReadScratch;
use crate::graph_store::{Change, Changes, GraphRows, ReadStore, Space, View};

pub(super) struct Store<'a> {
    db: &'a Connection,
    space: Space<'a>,
    pub(super) scratch: Option<ReadScratch<'a>>,
}

pub(super) fn view<'a>(
    scope: &'a Scope,
    collection: &'a str,
    db: &'a Connection,
) -> View<'a, Store<'a>> {
    let space = Space { scope, collection };
    View {
        space,
        store: Store {
            db,
            space,
            scratch: None,
        },
    }
}

impl ReadStore for Store<'_> {
    fn scratch(&self) -> Option<&ReadScratch<'_>> {
        self.scratch.as_ref()
    }

    fn primary(&self, kind: &str, id: &str) -> Result<Option<(i64, serde_json::Value)>> {
        primary(
            self.db,
            self.space.scope,
            &format!("{kind}{}", self.space.collection),
            id,
            self.scratch(),
        )
    }
    fn key(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let scope = self.space.scope;
        let mut stmt = self.db.prepare_cached(
            "SELECT value FROM graph_keys WHERE tenant_id=?1 AND partition_id=?2 AND key=?3",
        )?;
        let mut rows = stmt.query(params![scope.tenant, scope.partition, key])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let bytes = row
            .get_ref(0)?
            .as_blob()
            .map_err(|_| Error::Layout("invalid graph index value".into()))?;
        if let Some(s) = self.scratch() {
            s.take(bytes.len())?;
        }
        Ok(Some(bytes.to_vec()))
    }
    fn range(&self, from: &[u8], until: &[u8], limit: usize) -> Result<GraphRows> {
        let scope = self.space.scope;
        let mut stmt=self.db.prepare_cached("SELECT key,value FROM graph_keys WHERE tenant_id=?1 AND partition_id=?2 AND key>=?3 AND key<?4 ORDER BY key LIMIT ?5")?;
        let mut rows = stmt.query(params![
            scope.tenant,
            scope.partition,
            from,
            until,
            limit as i64
        ])?;
        let mut found = vec![];
        while let Some(row) = rows.next()? {
            let blob = |field| {
                row.get_ref(field)?
                    .as_blob()
                    .map_err(|_| Error::Layout("invalid graph index row".into()))
            };
            let (key, value) = (blob(0)?, blob(1)?);
            if let Some(s) = self.scratch() {
                s.take(key.len() + value.len() + 96)?;
            }
            found.push((key.to_vec(), value.to_vec()));
        }
        Ok(found)
    }
}

fn primary(
    db: &Connection,
    scope: &Scope,
    collection: &str,
    id: &str,
    scratch: Option<&ReadScratch<'_>>,
) -> Result<Option<(i64, serde_json::Value)>> {
    let mut stmt = db.prepare_cached("SELECT version,body FROM documents WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4")?;
    let mut rows = stmt.query(params![scope.tenant, scope.partition, collection, id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let body = row
        .get_ref(1)?
        .as_str()
        .map_err(|_| Error::Layout("invalid graph document".into()))?;
    if let Some(s) = scratch {
        s.json(body.as_bytes())?;
    }
    Ok(Some((row.get(0)?, serde_json::from_str(body)?)))
}

pub(super) fn stage(
    db: &Connection,
    scope: &Scope,
    mutation: &Mutation,
    writes: &mut Changes,
) -> Result<()> {
    let (collection, id, next) = match mutation {
        Mutation::Insert {
            collection,
            document,
        }
        | Mutation::Update {
            collection,
            document,
        }
        | Mutation::Upsert {
            collection,
            document,
        }
        | Mutation::CompareAndSwap {
            collection,
            document,
            ..
        } => (collection, &document.id, Some(&document.body)),
        Mutation::Delete { collection, id } => (collection, id, None),
    };
    if !collection.starts_with('\0') {
        let store = view(scope, collection, db);
        return crate::retrieval::journal::record(
            scope,
            Change {
                namespace: collection,
                id,
                prior: None,
                next,
            },
            writes,
            &|k| store.store.key(k),
        );
    }
    let public = crate::native_adapter::models::public_collection(collection);
    let view = view(scope, public, db);
    let prior = primary(db, scope, collection, id, None)?;
    // Check primary preconditions before inspecting endpoints, identity audit or
    // dependent counts. Both backends report the same authoritative failure.
    match mutation {
        Mutation::Insert { .. } if prior.is_some() => return Err(Error::Conflict),
        Mutation::Update { .. } | Mutation::Delete { .. } if prior.is_none() => {
            return Err(Error::NotFound);
        }
        _ => {}
    }
    crate::graph_store::stage(
        scope,
        Change {
            namespace: collection,
            id,
            prior: prior.as_ref().map(|(v, b)| (*v, b)),
            next,
        },
        writes,
        |key| view.store.key(key),
        |kind, id| {
            Ok(db.prepare_cached("SELECT 1 FROM documents WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4")?.exists(params![scope.tenant,scope.partition,format!("{kind}{public}"),id])?)
        },
    )
}

pub(super) fn apply(db: &Connection, scope: &Scope, writes: Changes) -> Result<()> {
    for (k, v) in writes {
        if let Some(v) = v {
            db.prepare_cached("INSERT INTO graph_keys VALUES (?1,?2,?3,?4) ON CONFLICT(tenant_id,partition_id,key) DO UPDATE SET value=excluded.value")?.execute(params![scope.tenant,scope.partition,k,v])?;
        } else {
            db.prepare_cached(
                "DELETE FROM graph_keys WHERE tenant_id=?1 AND partition_id=?2 AND key=?3",
            )?
            .execute(params![scope.tenant, scope.partition, k])?;
        }
    }
    Ok(())
}

pub(super) fn nearest(
    db: &Connection,
    scope: &Scope,
    c: &str,
    values: &[f32],
    distance: crate::Distance,
    filter: &std::collections::BTreeMap<String, String>,
    k: usize,
) -> Result<Vec<crate::Neighbor>> {
    let mut query=db.prepare_cached("SELECT id,body FROM documents WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 ORDER BY id")?;
    let mut rows = query.query(params![
        scope.tenant,
        scope.partition,
        format!("{}{c}", crate::native_adapter::models::VECTOR)
    ])?;
    let mut top = Vec::<crate::Neighbor>::with_capacity(k + 1);
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let body: String = row.get(1)?;
        let v = crate::graph_store::decode_embedding(&id, &serde_json::from_str(&body)?)?;
        if v.values.len() != values.len()
            || !filter
                .iter()
                .all(|(key, value)| v.metadata.get(key) == Some(value))
            || matches!(distance, crate::Distance::Cosine) && v.values.iter().all(|&n| n == 0.0)
        {
            continue;
        }
        let score = crate::memory::score(values, &v.values, distance);
        let rank = top.partition_point(|n| n.score > score || n.score == score && n.id < id);
        if rank < k {
            top.insert(rank, crate::Neighbor { id, score });
            top.truncate(k);
        }
    }
    Ok(top)
}

impl crate::retrieval::CatalogRead for Store<'_> {
    fn ids(&self, kind: &str, after: &str, limit: usize) -> Result<Vec<String>> {
        let mut stmt=self.db.prepare_cached("SELECT id FROM documents WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id>?4 ORDER BY id LIMIT ?5")?;
        let rows = stmt.query_map(
            params![
                self.space.scope.tenant,
                self.space.scope.partition,
                format!("{kind}{}", self.space.collection),
                after,
                limit as i64
            ],
            |r| r.get(0),
        )?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Edge, Fact, ModelMutation, Node, graph_store::GraphSnapshot};

    #[test]
    fn phase9_graph_sqlite_index_fault_rolls_back_primary_reverse_index_receipt_and_event() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer =
            SqliteWriter::open(&dir.path().join("shard"), 1, true, Arc::default(), true).unwrap();
        let scope = Scope {
            tenant: "t".into(),
            partition: "p".into(),
        };
        let fact = Fact {
            evidence: "purchase".into(),
            inferred: false,
            valid_from: 0,
            valid_until: None,
        };
        let node = |id: &str| {
            ModelMutation::CreateNode(Node {
                id: id.into(),
                properties: serde_json::json!({}),
                fact: fact.clone(),
            })
        };
        let ops = [
            node("a"),
            node("b"),
            ModelMutation::CreateEdge(Edge {
                id: "a-b".into(),
                from: "a".into(),
                to: "b".into(),
                relationship: "owns".into(),
                fact,
            }),
        ]
        .into_iter()
        .map(|m| m.into_mutation("graph").unwrap())
        .collect::<Vec<_>>();
        let request = Idempotency {
            key: "source-1".into(),
            fingerprint: [5; 32],
        };
        writer.0.execute_batch("CREATE TEMP TRIGGER fail_reverse BEFORE INSERT ON graph_keys WHEN substr(NEW.key,1,1)=x'42' BEGIN SELECT raise(ABORT,'injected reverse index failure'); END;").unwrap();
        assert!(writer.transact(&scope, &ops, Some(&request)).is_err());
        for table in [
            "documents",
            "graph_keys",
            "document_revision",
            "idempotency",
            "change_events",
        ] {
            assert_eq!(
                writer
                    .0
                    .query_row::<u32, _, _>(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get(0))
                    .unwrap(),
                0
            );
        }
        writer.0.execute_batch("DROP TRIGGER fail_reverse").unwrap();
        for _ in 0..2 {
            writer.transact(&scope, &ops, Some(&request)).unwrap();
        }
        let v = view(&scope, "graph", &writer.0);
        assert!(v.edge("a-b", None).unwrap().is_some());
        assert_eq!(
            v.adjacent("b", crate::Direction::Incoming, None, None, None, 1)
                .unwrap()[0]
                .1,
            "a-b"
        );
        assert_eq!(
            writer
                .0
                .query_row::<u32, _, _>("SELECT count(*) FROM change_events", [], |r| r.get(0))
                .unwrap(),
            3
        );
    }
}
