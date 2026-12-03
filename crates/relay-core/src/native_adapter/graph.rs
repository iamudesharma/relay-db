use super::*;
use crate::graph_query::ReadScratch;
use crate::graph_store::{GraphRows, ReadStore, Space, View as GraphView};
use relay_storage_native::Snapshot;

pub(super) struct Store<'a> {
    snapshot: &'a Snapshot,
    space: Space<'a>,
    pub(super) scratch: Option<ReadScratch<'a>>,
}

pub(super) fn view<'a>(
    scope: &'a Scope,
    collection: &'a str,
    snapshot: &'a Snapshot,
) -> GraphView<'a, Store<'a>> {
    let space = Space { scope, collection };
    GraphView {
        space,
        store: Store {
            snapshot,
            space,
            scratch: None,
        },
    }
}

impl ReadStore for Store<'_> {
    fn scratch(&self) -> Option<&ReadScratch<'_>> {
        self.scratch.as_ref()
    }

    fn primary(&self, kind: &str, id: &str) -> Result<Option<(i64, Value)>> {
        let Some(raw) = self.key(&document_key(
            self.space.scope,
            &format!("{kind}{}", self.space.collection),
            id,
        ))?
        else {
            return Ok(None);
        };
        if let Some(s) = &self.scratch {
            if raw.get(8) == Some(&0xff) {
                let (_, metadata, vector) = models::vector_parts(&raw)?;
                s.json(metadata)?;
                // Bound the hex property and the following Float32 materialization.
                s.take(vector.len().saturating_mul(5).saturating_add(2048))?;
                return Ok(Some(models::decode_vector_document_charged(&raw, |p| {
                    s.json(p)
                })?));
            } else {
                s.json(raw.get(8..).unwrap_or_default())?;
            }
        }
        Ok(Some(decode_document(&raw)?))
    }
    fn key(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(scratch) = &self.scratch else {
            return self.snapshot.get(key).map_err(map_native);
        };
        scratch.control.check()?;
        let mut sink = CheckedValue {
            data: Vec::new(),
            scratch,
            error: None,
        };
        let status = self.snapshot.copy_value_to(key, &mut sink);
        if let Some(error) = sink.error {
            return Err(error);
        }
        Ok(status.map_err(map_native)?.map(|_| sink.data))
    }
    fn range(&self, from: &[u8], until: &[u8], limit: usize) -> Result<GraphRows> {
        if let Some(s) = &self.scratch {
            // A wildcard index row can add a length-prefixed relationship, an
            // edge ID, the repeated value ID and the Vec descriptors.
            let per_row =
                from.len().max(until.len()) + 2 + 3 * 128 + 2 * size_of::<(Vec<u8>, Vec<u8>)>();
            s.ensure(per_row.saturating_mul(limit).saturating_add(256))?;
        }
        let rows = self
            .snapshot
            .range_charged(Some(from), Some(until), limit)
            .map_err(map_native)?
            .0;
        if let Some(s) = &self.scratch {
            s.take(
                rows.capacity() * size_of::<(Vec<u8>, Vec<u8>)>()
                    + rows
                        .iter()
                        .map(|(k, v)| k.capacity() + v.capacity())
                        .sum::<usize>(),
            )?;
        }
        Ok(rows)
    }
}

/// Reject an oversized overflow record before extending the caller's byte buffer.
struct CheckedValue<'a, 'b> {
    data: Vec<u8>,
    scratch: &'a ReadScratch<'b>,
    error: Option<Error>,
}
impl std::io::Write for CheckedValue<'_, '_> {
    fn write(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
        if let Err(error) = self.scratch.take(chunk.len()) {
            self.error = Some(error);
            return Err(std::io::Error::other("graph read stopped"));
        }
        if self.data.try_reserve_exact(chunk.len()).is_err() {
            self.error = Some(Error::GraphOverload(crate::GraphOverloadReason::Allocation));
            return Err(std::io::Error::other("graph value allocation refused"));
        }
        self.data.extend_from_slice(chunk);
        Ok(chunk.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Run before admitting readers or writers. A complete marker is independent of
/// user documents. Per-record graph metadata marks committed backfill progress.
pub(super) fn upgrade(native: &NativeShard) -> Result<()> {
    const MARKER: [u8; 1] = [0xf2];
    match native.engine.get(&MARKER).map_err(map_native)?.as_deref() {
        Some([1]) => return Ok(()),
        Some(_) => {
            return Err(Error::Layout(
                "unsupported native graph metadata format".into(),
            ));
        }
        None => {}
    }
    for kind in [models::NODE, models::EDGE] {
        let mut start = vec![TAG_DOCUMENT];
        let end = [TAG_DOCUMENT + 1];
        loop {
            let snapshot = native.engine.snapshot();
            let Some((first, _)) = snapshot
                .range(Some(&start), Some(&end), 1)
                .map_err(map_native)?
                .pop()
            else {
                break;
            };
            let mut tail = &first[1..];
            let tenant = take_text(&mut tail)?;
            let partition = take_text(&mut tail)?;
            let namespace = take_text(&mut tail)?;
            let prefix = &first[..first.len() - tail.len()];
            let next_prefix =
                prefix_end(prefix).ok_or_else(|| Error::Layout("invalid document key".into()))?;
            let Some(collection) = namespace.strip_prefix(kind) else {
                start = next_prefix;
                continue;
            };
            let scope = super::scope(tenant, partition);
            let (rows, _raw) = snapshot
                .range_charged(Some(&first), Some(&next_prefix), 16)
                .map_err(map_native)?;
            let mut changes = crate::graph_store::Changes::new();
            for (key, raw) in &rows {
                let id = std::str::from_utf8(&key[prefix.len()..])
                    .map_err(|_| Error::Layout("invalid graph identifier".into()))?;
                let (_, body) = decode_document(raw)?;
                crate::graph_store::backfill(
                    Space {
                        scope: &scope,
                        collection,
                    },
                    kind,
                    id,
                    &body,
                    &mut changes,
                    |k| snapshot.get(k).map_err(map_native),
                    |k, id| {
                        Ok(snapshot
                            .get(&document_key(&scope, &format!("{k}{collection}"), id))
                            .map_err(map_native)?
                            .is_some())
                    },
                )?;
            }
            if !changes.is_empty() {
                let mut batch = WriteBatch::new();
                for (key, value) in changes {
                    if let Some(value) = value {
                        batch.put(key, value)
                    } else {
                        batch.delete(key)
                    }
                }
                native
                    .engine
                    .commit(
                        batch,
                        CommitOptions::new(Priority::Bulk, "graph-format-upgrade"),
                    )
                    .map_err(map_native)?;
            }
            if rows.len() < 16 {
                start = next_prefix
            } else {
                start = rows.last().expect("nonempty page").0.clone();
                start.push(0);
            }
        }
    }
    let mut batch = WriteBatch::new();
    batch.put(MARKER, [1]);
    native
        .engine
        .commit(
            batch,
            CommitOptions::new(Priority::Bulk, "graph-format-upgrade"),
        )
        .map_err(map_native)?;
    Ok(())
}

impl crate::retrieval::CatalogRead for Store<'_> {
    fn ids(&self, kind: &str, after: &str, limit: usize) -> Result<Vec<String>> {
        let prefix = document_prefix(
            self.space.scope,
            &format!("{kind}{}", self.space.collection),
        );
        let mut from = prefix.clone();
        from.extend_from_slice(after.as_bytes());
        from.push(0);
        let end = prefix_end(&prefix).ok_or(Error::Invalid("invalid retrieval prefix"))?;
        let (rows, _charge) = self
            .snapshot
            .range_charged(Some(&from), Some(&end), limit)
            .map_err(map_native)?;
        rows.into_iter()
            .map(|(k, _)| {
                std::str::from_utf8(&k[prefix.len()..])
                    .map(str::to_owned)
                    .map_err(|_| Error::Layout("invalid retrieval record identifier".into()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_store::GraphSnapshot;
    use relay_storage_native::{FaultVfs, FileVfs};

    fn records() -> Vec<Mutation> {
        let fact = crate::Fact {
            valid_from: 0,
            valid_until: None,
            evidence: "source".into(),
            inferred: false,
        };
        let node = |id: &str| {
            crate::ModelMutation::CreateNode(crate::Node {
                id: id.into(),
                fact: fact.clone(),
                properties: serde_json::json!({"external":id}),
            })
        };
        vec![
            node("a"),
            node("b"),
            crate::ModelMutation::CreateEdge(crate::Edge {
                id: "link".into(),
                from: "a".into(),
                to: "b".into(),
                relationship: "owns".into(),
                fact,
            }),
        ]
        .into_iter()
        .map(|m| m.into_mutation("accounts").unwrap())
        .collect()
    }

    #[test]
    fn phase9_graph_ambiguous_barrier_recovers_a_whole_mutation_with_both_indexes() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("graph-data");
        let data = Arc::new(FileVfs::open(&path).unwrap());
        let wal = Arc::new(FaultVfs::new(Arc::new(
            FileVfs::open(&root.path().join("graph-data-wal")).unwrap(),
        )));
        let engine =
            Arc::new(Engine::open_with_vfs(data, wal.clone(), Default::default()).unwrap());
        let shard = NativeShard::with_engine(1, engine, None).unwrap();
        shard.validate_identity(true).unwrap();
        let scope = scope("tenant", "private");
        let request = Idempotency {
            key: "turn".into(),
            fingerprint: [7; 32],
        };
        wal.fail_syncs_after(wal.syncs());
        assert!(
            shard
                .transact_core(&scope, &records(), Some(&request))
                .is_err()
        );
        assert!(
            shard
                .engine
                .get(&idempotency_key(&scope, &request.key))
                .unwrap()
                .is_none()
        );
        drop(shard);
        // The simulated barrier error leaves a complete WAL record in the file.
        let shard = NativeShard::open(&path, 1).unwrap();
        assert!(
            shard
                .transact_core(&scope, &records(), Some(&request))
                .unwrap()
                .committed
        );
        let snap = shard.engine.snapshot();
        let restored = view(&scope, "accounts", &snap);
        for (node, direction) in [
            ("a", crate::Direction::Outgoing),
            ("b", crate::Direction::Incoming),
        ] {
            assert_eq!(
                restored
                    .adjacent(node, direction, Some("owns"), None, None, 8)
                    .unwrap()[0]
                    .1,
                "link"
            );
        }
        assert!(restored.edge("link", None).unwrap().is_some());
        assert_eq!(shard.event_head("tenant", "private").unwrap().sequence, 3);
    }

    #[test]
    fn phase9_graph_backfills_legacy_primary_and_resumes_after_partial_metadata() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("data");
        let shard = NativeShard::open(&path, 1).unwrap();
        let scope = scope("tenant", "private");
        let mut batch = WriteBatch::new();
        batch.delete([0xf2]);
        for (i, m) in records().iter().enumerate() {
            let Mutation::Insert {
                collection,
                document,
            } = m
            else {
                panic!()
            };
            batch.put(
                document_key(&scope, collection, &document.id),
                encode_document(i as i64 + 3, &document.body).unwrap(),
            );
            // Emulate a persisted partial upgrade for the first node.
            if i == 0 {
                let mut changes = crate::graph_store::Changes::new();
                crate::graph_store::backfill(
                    Space {
                        scope: &scope,
                        collection: "accounts",
                    },
                    models::NODE,
                    &document.id,
                    &document.body,
                    &mut changes,
                    |_| Ok(None),
                    |_, _| Ok(false),
                )
                .unwrap();
                for (k, v) in changes {
                    batch.put(k, v.unwrap());
                }
            }
        }
        shard.engine.commit(batch, Default::default()).unwrap();
        drop(shard);
        for _ in 0..2 {
            let shard = NativeShard::open(&path, 1).unwrap();
            let snap = shard.engine.snapshot();
            let v = view(&scope, "accounts", &snap);
            let node = v.node("a", None).unwrap().unwrap();
            assert_eq!(node.created_at_ms, None);
            assert!(node.modified_at_ms.is_some());
            assert!(matches!(v.node("a", Some(0)), Err(Error::ResyncRequired)));
            assert_eq!(v.nodes_by_label("Node", None, 10).unwrap(), ["a", "b"]);
            assert_eq!(
                v.nodes_by_property("external", &serde_json::json!("b"), None, 10)
                    .unwrap(),
                ["b"]
            );
            assert_eq!(
                v.adjacent("b", crate::Direction::Incoming, None, None, None, 8)
                    .unwrap()[0]
                    .1,
                "link"
            );
            assert_eq!(shard.event_head("tenant", "private").unwrap().sequence, 0);
            let deletion = crate::ModelMutation::DeleteNode("b".into())
                .into_mutation("accounts")
                .unwrap();
            assert!(matches!(
                shard.transact_core(&scope, &[deletion], None),
                Err(Error::Conflict)
            ));
        }
        let shard = NativeShard::open(&path, 1).unwrap();
        let ops = [
            crate::ModelMutation::DeleteEdge("link".into()),
            crate::ModelMutation::DeleteNode("a".into()),
            crate::ModelMutation::DeleteNode("b".into()),
        ]
        .into_iter()
        .map(|o| o.into_mutation("accounts").unwrap())
        .collect::<Vec<_>>();
        shard.transact_core(&scope, &ops, None).unwrap();
    }

    #[test]
    fn phase9_graph_protects_a_vector_that_arrives_after_legacy_node_upgrade() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("legacy");
        let shard = NativeShard::open(&file, 1).unwrap();
        let scope = scope("account", "private");
        let mut raw = WriteBatch::new();
        raw.delete([0xf2]);
        let mut old = records().remove(0);
        let Mutation::Insert {
            collection,
            document,
        } = &mut old
        else {
            unreachable!()
        };
        document.body["properties"]["embedding_id"] = serde_json::json!("future");
        raw.put(
            document_key(&scope, collection, &document.id),
            encode_document(1, &document.body).unwrap(),
        );
        shard.engine.commit(raw, Default::default()).unwrap();
        drop(shard);
        let shard = NativeShard::open(&file, 1).unwrap();
        let put = crate::ModelMutation::UpsertVector(crate::Embedding {
            id: "future".into(),
            values: vec![0.5; 384],
            metadata: Default::default(),
        })
        .into_mutation("accounts")
        .unwrap();
        let erase_vector = crate::ModelMutation::DeleteVector("future".into())
            .into_mutation("accounts")
            .unwrap();
        shard.transact_core(&scope, &[put], None).unwrap();
        assert!(matches!(
            shard.transact_core(&scope, std::slice::from_ref(&erase_vector), None),
            Err(Error::Conflict)
        ));
        let erase_node = crate::ModelMutation::DeleteNode("a".into())
            .into_mutation("accounts")
            .unwrap();
        shard
            .transact_core(&scope, &[erase_node, erase_vector], None)
            .unwrap();
    }
}
