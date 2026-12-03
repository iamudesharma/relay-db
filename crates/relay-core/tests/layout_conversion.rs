#![cfg(all(feature = "native-storage", feature = "sqlite-backend"))]

use relay_core::{
    Database, Document, Error, MemoryEntry, MemoryRequest, MemoryResult, Mutation, Options,
    VoiceAction, VoiceResult, VoiceTurn,
};
use serde_json::json;

fn create(id: &str, value: &str) -> Mutation {
    Mutation::Insert {
        collection: "items".into(),
        document: Document {
            id: id.into(),
            body: json!({"value":value,"topic":"orders"}),
        },
    }
}

#[tokio::test]
async fn cross_backend_roundtrip_preserves_identity_receipts_events_memory_voice_and_new_writes() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let mut config = Options::new(source);
    config.initial_shards = 2;
    let mut db = Database::open(config).await.unwrap();
    let (sid, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (_, other) = db.provision_tenant("other".into()).await.unwrap();
    let (_, private) = db
        .provision_partition("tenant".into(), "private".into(), "person".into())
        .await
        .unwrap();
    let t = db.authenticate(&key).await.unwrap();
    t.transact_idempotent(
        "once".into(),
        vec![create("large", &"payload".repeat(2000))],
    )
    .await
    .unwrap();
    db.authenticate(&other)
        .await
        .unwrap()
        .transact(vec![create("other", "secret")])
        .await
        .unwrap();
    db.authenticate(&private)
        .await
        .unwrap()
        .transact(vec![create("private", "secret")])
        .await
        .unwrap();
    t.memory(MemoryRequest::Upsert {
        collection: "memory".into(),
        entries: vec![MemoryEntry {
            id: "fact".into(),
            text: "A small historical fact".into(),
            tag: Some("confirmed".into()),
            embedding: vec![1., 0.],
        }],
    })
    .await
    .unwrap();
    let fence = t
        .open_voice_session("session".into(), "conversation".into(), 3600)
        .await
        .unwrap()
        .fence;
    let turn = VoiceTurn {
        transcript: "I like red".into(),
        generated: "Understood".into(),
    };
    t.commit_voice_turn(fence.clone(), turn.clone())
        .await
        .unwrap();
    t.voice_action(VoiceAction::SnapshotPut {
        fence: fence.clone(),
        lease: None,
        expected_version: Some(0),
        value: json!({"evidence":"turn"}),
    })
    .await
    .unwrap();
    t.voice_action(VoiceAction::MemoryPut {
        fence: fence.clone(),
        lease: None,
        id: "preference".into(),
        text: "red".into(),
        embedding: vec![1., 0.],
    })
    .await
    .unwrap();
    let VoiceResult::Tool(tool) = t
        .voice_action(VoiceAction::ToolBegin {
            fence: fence.clone(),
            lease: None,
            id: "lookup".into(),
            tool: "catalog".into(),
            arguments: json!({"sku":"abc"}),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    t.voice_action(VoiceAction::ToolFinish {
        session_id: "session".into(),
        id: "lookup".into(),
        claim: tool.claim.unwrap(),
        success: true,
        result: json!({"count":3}),
    })
    .await
    .unwrap();
    t.advance_voice_turn(fence.clone(), "finished".into())
        .await
        .unwrap();
    let mut doc = t
        .get_versioned("items".into(), "large".into())
        .await
        .unwrap()
        .unwrap();
    let mut history = t.read_events(None, Default::default(), 10).await.unwrap();
    for (index, native) in [true, false].into_iter().enumerate() {
        let backup = temp.path().join(format!("backup-{index}"));
        let signing = db.token_signing_key().await.unwrap();
        db.backup(backup.clone()).await.unwrap();
        let mut dest = Options::new(temp.path().join(format!("converted-{index}")));
        dest.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            dest.native_durability = relay_core::NativeDurability::Global;
        }
        Database::convert_storage_backup(backup.clone(), dest.clone())
            .await
            .unwrap();
        assert!(
            Database::convert_storage_backup(backup, dest.clone())
                .await
                .is_err()
        );
        db = Database::open(dest).await.unwrap();
        assert_ne!(signing, db.token_signing_key().await.unwrap());
        let t = db.authenticate(&key).await.unwrap();
        assert_eq!(sid, t.shard_id());
        assert_eq!(
            t.get_versioned("items".into(), "large".into())
                .await
                .unwrap()
                .as_ref(),
            Some(&doc)
        );
        assert!(
            t.get("items".into(), "other".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            db.authenticate(&other)
                .await
                .unwrap()
                .get("items".into(), "other".into())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            db.authenticate(&private)
                .await
                .unwrap()
                .get("items".into(), "private".into())
                .await
                .unwrap()
                .is_some()
        );
        t.transact_idempotent(
            "once".into(),
            vec![create("large", &"payload".repeat(2000))],
        )
        .await
        .unwrap();
        assert!(matches!(
            t.transact_idempotent("once".into(), vec![create("large", "different")])
                .await,
            Err(Error::IdempotencyConflict)
        ));
        assert!(matches!(
            t.read_events(Some(history.cursor.clone()), Default::default(), 10)
                .await,
            Err(Error::ResyncRequired)
        ));
        let fresh = t.read_events(None, Default::default(), 10).await.unwrap();
        assert_eq!(history.events.len(), fresh.events.len());
        for (old, new) in history.events.iter().zip(&fresh.events) {
            let mut expected = old.clone();
            expected.sequence = new.sequence;
            assert_eq!(expected, *new);
        }
        assert_eq!(t.voice_turn(fence.clone()).await.unwrap().unwrap(), turn);
        let VoiceResult::Context(context) = t
            .voice_action(VoiceAction::Context {
                session_id: "session".into(),
                query_embedding: Some(vec![1., 0.]),
                budget_bytes: 8192,
            })
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(context.turns[0].transcript, turn.transcript);
        assert_eq!(context.memories[0].text, "red");
        assert_ne!(context.fence.generation, fence.generation);
        let VoiceResult::Snapshot(Some(snapshot)) = t
            .voice_action(VoiceAction::SnapshotRead {
                session_id: "session".into(),
            })
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(snapshot.value, json!({"evidence":"turn"}));
        let VoiceResult::Tool(saved) = t
            .voice_action(VoiceAction::ToolRead {
                session_id: "session".into(),
                id: "lookup".into(),
            })
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(saved.result, Some(json!({"count":3})));
        assert_eq!(saved.external_id, tool.external_id);
        let MemoryResult::Records { entries } = t
            .memory(MemoryRequest::Get {
                collection: "memory".into(),
                ids: vec!["fact".into()],
            })
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (entries[0].text.as_str(), entries[0].embedding.as_slice()),
            ("A small historical fact", [1., 0.].as_slice())
        );
        t.transact(vec![Mutation::CompareAndSwap {
            collection: "items".into(),
            document: Document {
                id: "large".into(),
                body: json!({"changed":index}),
            },
            expected_version: doc.version,
        }])
        .await
        .unwrap();
        let updated = t
            .get_versioned("items".into(), "large".into())
            .await
            .unwrap()
            .unwrap();
        assert!(updated.version > doc.version);
        doc = updated;
        history = t.read_events(None, Default::default(), 10).await.unwrap();
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn unmapped_native_index_is_rejected_without_publishing_a_partial_sqlite_root() {
    use relay_core::{IndexDefinition, IndexField, IndexKind};
    let temp = tempfile::tempdir().unwrap();
    let mut config = Options::new(temp.path().join("native"));
    config.native_storage = true;
    let db = Database::open(config).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .define_index(
            "items".into(),
            IndexDefinition {
                name: "sku".into(),
                fields: vec![IndexField {
                    field: "sku".into(),
                    kind: IndexKind::Text,
                }],
                unique: true,
            },
            false,
        )
        .await
        .unwrap();
    let archive = temp.path().join("backup");
    db.backup(archive.clone()).await.unwrap();
    let dest = Options::new(temp.path().join("sqlite"));
    let Err(Error::Layout(reason)) = Database::convert_storage_backup(archive, dest.clone()).await
    else {
        panic!()
    };
    assert!(reason.contains("no SQLite mapping"), "{reason}");
    assert!(matches!(
        Database::open(dest.clone()).await,
        Err(Error::Layout(_))
    ));
    assert!(
        Database::quarantine_interrupted_backup(dest.data_dir)
            .await
            .unwrap()
            .join(".relaydb-incomplete")
            .is_file()
    );
}

#[cfg(feature = "native-multimodel")]
#[tokio::test]
async fn cross_backend_roundtrip_preserves_graph_history_lookup_adjacency_alias_vectors_and_receipts()
 {
    use relay_core::{
        Direction, Edge, Embedding, Fact, GraphData, GraphOperation, GraphQuery, ModelMutation,
        Node, Traversal,
    };
    use std::collections::BTreeMap;
    let temp = tempfile::tempdir().unwrap();
    let mut options = Options::new(temp.path().join("source"));
    options.initial_shards = 2;
    let mut db = Database::open(options).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (_, private_key) = db
        .provision_partition("tenant".into(), "person".into(), "person".into())
        .await
        .unwrap();
    let (_, ungranted_key) = db
        .provision_partition("tenant".into(), "other".into(), "other".into())
        .await
        .unwrap();
    let credential_id = db
        .authenticate(&private_key)
        .await
        .unwrap()
        .credential_id()
        .to_owned();
    db.set_graph_catalog_access(
        "tenant".into(),
        credential_id,
        "default".into(),
        "preferences".into(),
        true,
    )
    .await
    .unwrap();
    let t = db.authenticate(&key).await.unwrap();
    let fact = Fact {
        valid_from: 1,
        valid_until: None,
        evidence: "turn-1".into(),
        inferred: false,
    };
    let edge = Edge {
        id: "e1".into(),
        from: "user".into(),
        to: "brand".into(),
        relationship: "PREFERS".into(),
        fact: fact.clone(),
    };
    let c = "preferences";
    let vector = Embedding {
        id: "brand".into(),
        values: [1., 0.].into_iter().cycle().take(384).collect(),
        metadata: BTreeMap::from([("model".into(), "fixture".into())]),
    };
    let mut batch = vec![];
    for (id, label) in [("user", "Customer"), ("brand", "Brand")] {
        batch.push(ModelMutation::PutNode {
            node: Node {
                id: id.into(),
                properties: json!({"id":id}),
                fact: fact.clone(),
            },
            labels: vec![label.into()],
        });
    }
    batch.extend([
        ModelMutation::PutEdge {
            edge: edge.clone(),
            properties: json!({"weight":1}),
            confidence: None,
        },
        ModelMutation::BindAlias {
            namespace: "sku".into(),
            identifier: "brand-id".into(),
            node_id: "brand".into(),
            evidence: "catalog".into(),
        },
        ModelMutation::UpsertVector(vector.clone()),
    ]);
    t.model_transact(c.into(), batch.clone(), Some("original".into()))
        .await
        .unwrap();
    let query = |op, at| GraphQuery {
        operation: op,
        valid_at: 2,
        recorded_at: at,
        limits: Default::default(),
    };
    let get_edge = || GraphOperation::GetEdge { id: "e1".into() };
    let GraphData::Edge { edge: Some(first) } = t
        .graph_query(c.into(), query(get_edge(), None))
        .await
        .unwrap()
        .data
    else {
        panic!()
    };
    let recorded = first.modified_at_ms.unwrap();
    t.model_transact(
        c.into(),
        vec![ModelMutation::PutEdge {
            edge,
            properties: json!({"weight":2}),
            confidence: Some(0.9),
        }],
        Some("correction".into()),
    )
    .await
    .unwrap();
    let expected = t
        .graph_query(c.into(), query(get_edge(), None))
        .await
        .unwrap()
        .data;
    let historical = t
        .graph_query(c.into(), query(get_edge(), Some(recorded)))
        .await
        .unwrap()
        .data;
    assert_ne!(
        serde_json::to_value(&expected).unwrap(),
        serde_json::to_value(&historical).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&historical).unwrap()["edge"]["properties"]["weight"],
        1
    );
    let audit_query = || {
        query(
            GraphOperation::IdentityAudit {
                id: "brand".into(),
                limit: 16,
            },
            None,
        )
    };
    let audit = t.graph_query(c.into(), audit_query()).await.unwrap().data;
    let GraphData::IdentityAudit { entries, .. } = &audit else {
        panic!()
    };
    assert!(!entries.is_empty());
    let audit = serde_json::to_value(audit).unwrap();
    let original_count = t
        .read_events(None, Default::default(), 20)
        .await
        .unwrap()
        .events
        .len();
    for (i, native) in [true, false].into_iter().enumerate() {
        let archive = temp.path().join(format!("backup-{i}"));
        db.backup(archive.clone()).await.unwrap();
        let mut config = Options::new(temp.path().join(format!("dest-{i}")));
        config.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            config.native_durability = relay_core::NativeDurability::Global;
        }
        Database::convert_storage_backup(archive, config.clone())
            .await
            .unwrap();
        db = Database::open(config).await.unwrap();
        let refs = || {
            vec![relay_core::GraphReference {
                partition_id: "default".into(),
                node_id: "brand".into(),
            }]
        };
        let private = db.authenticate(&private_key).await.unwrap();
        let resolved = private
            .graph_references(c.into(), refs(), 2, None)
            .await
            .unwrap();
        assert_eq!(resolved[0].node.as_ref().unwrap().node.id, "brand");
        let ungranted = db.authenticate(&ungranted_key).await.unwrap();
        assert!(matches!(
            ungranted.graph_references(c.into(), refs(), 2, None).await,
            Err(Error::Forbidden)
        ));
        let t = db.authenticate(&key).await.unwrap();
        let converted_audit = t.graph_query(c.into(), audit_query()).await.unwrap().data;
        assert_eq!(serde_json::to_value(converted_audit).unwrap(), audit);
        t.model_transact(c.into(), batch.clone(), Some("original".into()))
            .await
            .unwrap();
        assert_eq!(
            t.read_events(None, Default::default(), 20)
                .await
                .unwrap()
                .events
                .len(),
            original_count
        );
        for (at, want) in [(None, &expected), (Some(recorded), &historical)] {
            let found = t
                .graph_query(c.into(), query(get_edge(), at))
                .await
                .unwrap()
                .data;
            assert_eq!(
                serde_json::to_value(found).unwrap(),
                serde_json::to_value(want).unwrap()
            );
        }
        let resolved = t
            .graph_query(
                c.into(),
                query(
                    GraphOperation::ResolveEvidence {
                        namespace: "sku".into(),
                        identifier: "brand-id".into(),
                    },
                    None,
                ),
            )
            .await
            .unwrap()
            .data;
        let GraphData::Resolution {
            binding: Some(binding),
        } = resolved
        else {
            panic!()
        };
        assert_eq!(binding.alias_evidence.as_deref(), Some("catalog"));
        assert_eq!(binding.canonical_id, "brand");
        for (start, direction) in [
            ("user", Direction::Outgoing),
            ("brand", Direction::Incoming),
        ] {
            let result = t
                .traverse(
                    c.into(),
                    Traversal {
                        start: start.into(),
                        direction,
                        relationship: Some("PREFERS".into()),
                        at: 2,
                        hops: 1,
                        max_edges: 10,
                        max_examined: 10,
                    },
                )
                .await
                .unwrap();
            assert_eq!(result[0].id, "e1");
        }
        assert_eq!(
            t.embedding(c.into(), "brand".into())
                .await
                .unwrap()
                .unwrap(),
            vector
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_custom_constraint_and_corrupt_backup_fail_before_cutover() {
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("sqlite");
    let db = Database::open(Options::new(&live)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.close().await.unwrap();
    let sql = rusqlite::Connection::open(live.join("shards/shard-000001/data.db")).unwrap();
    // An additional application constraint has meaning even in an empty table.
    sql.execute(
        "CREATE UNIQUE INDEX custom_sku ON documents(collection,id)",
        [],
    )
    .unwrap();
    drop(sql);
    let db = Database::open(Options::new(&live)).await.unwrap();
    let archive = temp.path().join("backup");
    db.backup(archive.clone()).await.unwrap();
    for scenario in ["schema", "corrupt"] {
        if scenario == "corrupt" {
            use std::io::Write;
            let path = archive.join("shards/shard-000001/data.db");
            std::fs::OpenOptions::new()
                .append(true)
                .open(path)
                .unwrap()
                .write_all(b"damaged")
                .unwrap();
        }
        let mut dest = Options::new(temp.path().join(scenario));
        dest.native_storage = true;
        let Err(Error::Layout(reason)) =
            Database::convert_storage_backup(archive.clone(), dest.clone()).await
        else {
            panic!()
        };
        assert!(
            reason.contains(if scenario == "schema" {
                "schema object"
            } else {
                "checksum mismatch"
            }),
            "{reason}"
        );
        assert!(matches!(Database::open(dest).await, Err(Error::Layout(_))));
    }
    let db = Database::open(Options::new(&live)).await.unwrap();
    assert_eq!(db.authenticate(&key).await.unwrap().id(), "tenant");
    db.close().await.unwrap();
}

#[tokio::test]
async fn stock_sqlite_shard_v9_catalog_v4_backup_converts_without_modifying_its_old_formats() {
    use sha2::{Digest, Sha256};
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(temp.path().join("source")))
        .await
        .unwrap();
    let (_, key) = db.provision_tenant("legacy".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .transact_idempotent("once".into(), vec![create("sku", "old")])
        .await
        .unwrap();
    let archive = temp.path().join("backup");
    db.backup(archive.clone()).await.unwrap();
    let cat_path = archive.join("catalog.db");
    let shard_path = archive.join("shards/shard-000001/data.db");
    // Reconstruct the previous stock schema from a single-document corpus that has no
    // graph data or grants. Use the public format-1 digest and shard inventory rules.
    rusqlite::Connection::open(&cat_path)
        .unwrap()
        .execute_batch(
            "DROP TABLE agent_identity_credentials;
             DROP TABLE agent_identities;
             DROP TABLE graph_read_grants;
             PRAGMA user_version=4;",
        )
        .unwrap();
    rusqlite::Connection::open(&shard_path)
        .unwrap()
        .execute_batch(
            "DROP INDEX memory_agent_retention;
             ALTER TABLE memory_entries DROP COLUMN agent_retention_until_ms;
             DROP TABLE graph_keys;
             PRAGMA user_version=9;",
        )
        .unwrap();
    let digest = |path: &std::path::Path| hex::encode(Sha256::digest(std::fs::read(path).unwrap()));
    let old_catalog = digest(&cat_path);
    let old_shard = digest(&shard_path);
    let path = archive.join("backup-manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(manifest["format"], 1);
    manifest["catalog"] = json!(old_catalog);
    manifest["shards"][0]["sha256"] = json!(old_shard);
    std::fs::write(path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
    let mut native = Options::new(temp.path().join("native"));
    native.native_storage = true;
    Database::convert_storage_backup(archive.clone(), native.clone())
        .await
        .unwrap();
    assert_eq!(digest(&cat_path), old_catalog);
    assert_eq!(digest(&shard_path), old_shard);
    let db = Database::open(native).await.unwrap();
    let t = db.authenticate(&key).await.unwrap();
    t.transact_idempotent("once".into(), vec![create("sku", "old")])
        .await
        .unwrap();
    assert_eq!(
        t.read_events(None, Default::default(), 5)
            .await
            .unwrap()
            .events
            .len(),
        1
    );
    assert_eq!(
        t.get("items".into(), "sku".into())
            .await
            .unwrap()
            .unwrap()
            .body["value"],
        "old"
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn pruned_stream_and_partition_retention_survive_interleaved_shard_sequences() {
    let temp = tempfile::tempdir().unwrap();
    let mut db = Database::open(Options::new(temp.path().join("sqlite")))
        .await
        .unwrap();
    let (_, a) = db.provision_tenant("a".into()).await.unwrap();
    let (_, b) = db.provision_tenant("b".into()).await.unwrap();
    db.set_event_retention("a".into(), "default".into(), 2)
        .await
        .unwrap();
    for i in 0..5 {
        for key in [&a, &b] {
            db.authenticate(key)
                .await
                .unwrap()
                .transact(vec![create(&i.to_string(), "seed")])
                .await
                .unwrap();
        }
    }
    for (index, native) in [true, false].into_iter().enumerate() {
        let archive = temp.path().join(format!("backup-{index}"));
        db.backup(archive.clone()).await.unwrap();
        let mut opts = Options::new(temp.path().join(format!("target-{index}")));
        opts.native_storage = native;
        Database::convert_storage_backup(archive, opts.clone())
            .await
            .unwrap();
        db = Database::open(opts).await.unwrap();
        let restricted = db.authenticate(&a).await.unwrap();
        let unpruned = db.authenticate(&b).await.unwrap();
        assert!(matches!(
            restricted.read_events(None, Default::default(), 8).await,
            Err(Error::ResyncRequired)
        ));
        assert_eq!(
            unpruned
                .read_events(None, Default::default(), 8)
                .await
                .unwrap()
                .events
                .len(),
            5
        );
        let old = restricted.event_head().await.unwrap();
        let mut first = None;
        for i in 0..3 {
            restricted
                .transact(vec![create(&format!("new-{index}-{i}"), "after")])
                .await
                .unwrap();
            if first.is_none() {
                first = Some(restricted.event_head().await.unwrap());
            }
        }
        assert!(matches!(
            restricted
                .read_events(Some(old), Default::default(), 8)
                .await,
            Err(Error::ResyncRequired)
        ));
        let tail = restricted
            .read_events(first, Default::default(), 8)
            .await
            .unwrap();
        assert_eq!(
            tail.events
                .iter()
                .map(|e| e.record_id.clone())
                .collect::<Vec<_>>(),
            vec![format!("new-{index}-1"), format!("new-{index}-2")]
        );
    }
    db.close().await.unwrap();
}
