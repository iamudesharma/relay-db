#![cfg(feature = "native-multimodel")]

use relay_core::*;
use serde_json::json;

fn node(id: &str, source: &str) -> ModelMutation {
    ModelMutation::PutNode {
        node: Node {
            id: id.into(),
            properties: json!({}),
            fact: Fact {
                valid_from: 0,
                valid_until: None,
                evidence: source.into(),
                inferred: false,
            },
        },
        labels: vec!["Fact".into()],
    }
}
fn reference(partition: &str, id: &str) -> GraphReference {
    GraphReference {
        partition_id: partition.into(),
        node_id: id.into(),
    }
}

#[tokio::test]
async fn graph_partition_references_respect_actor_and_tenant_collection_grants() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut options = Options::new(tmp.path());
        options.initial_shards = 4;
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (shard, writer_key) = db.provision_tenant("alpha".into()).await.unwrap();
        let (catalog_shard, catalog_key) = db
            .provision_partition("alpha".into(), "catalog".into(), "catalog-owner".into())
            .await
            .unwrap();
        assert_ne!(shard, catalog_shard);
        let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
        for (key, name) in [
            (&writer_key, "customer"),
            (&catalog_key, "product"),
            (&other_key, "secret"),
        ] {
            db.authenticate(key)
                .await
                .unwrap()
                .model_transact("knowledge".into(), vec![node(name, "catalog-entry")], None)
                .await
                .unwrap();
        }
        let writer = db.authenticate(&writer_key).await.unwrap();
        for partition in ["catalog", "nonexistent"] {
            assert!(matches!(
                writer
                    .graph_references(
                        "knowledge".into(),
                        vec![reference(partition, "product")],
                        1,
                        None
                    )
                    .await,
                Err(Error::Forbidden)
            ));
        }
        let catalog_ref = vec![reference("catalog", "product")];
        db.set_graph_catalog_access(
            "alpha".into(),
            writer.credential_id().into(),
            "catalog".into(),
            "knowledge".into(),
            true,
        )
        .await
        .unwrap();
        assert!(
            writer
                .graph_references("knowledge".into(), catalog_ref.clone(), 1, None)
                .await
                .unwrap()[0]
                .node
                .is_some()
        );
        assert!(matches!(
            writer
                .graph_references("different".into(), catalog_ref.clone(), 1, None)
                .await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            writer
                .graph_references(
                    "knowledge".into(),
                    vec![reference("other-partition", "product")],
                    1,
                    None
                )
                .await,
            Err(Error::Forbidden)
        ));
        let outsider = db.authenticate(&other_key).await.unwrap();
        assert!(matches!(
            outsider
                .graph_references("knowledge".into(), catalog_ref.clone(), 1, None)
                .await,
            Err(Error::Forbidden)
        ));
        db.set_graph_catalog_access(
            "alpha".into(),
            writer.credential_id().into(),
            "catalog".into(),
            "knowledge".into(),
            false,
        )
        .await
        .unwrap();
        assert!(matches!(
            writer
                .graph_references("knowledge".into(), catalog_ref, 1, None)
                .await,
            Err(Error::Forbidden)
        ));
        let token = db
            .issue_credential(
                "alpha".into(),
                "default".into(),
                Role::TenantReader,
                Some("knowledge".into()),
                60,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&token.api_key).await.unwrap();
        let refs = vec![
            reference("catalog", "product"),
            reference("default", "secret"),
            reference("default", "customer"),
        ];
        let found = reader
            .graph_references("knowledge".into(), refs.clone(), 1, None)
            .await
            .unwrap();
        assert_eq!(
            found
                .iter()
                .map(|x| x.reference.clone())
                .collect::<Vec<_>>(),
            refs
        );
        assert_eq!(
            found
                .iter()
                .map(|x| x.node.as_ref().map(|n| n.node.id.as_str()))
                .collect::<Vec<_>>(),
            vec![Some("product"), None, Some("customer")]
        );
        assert!(matches!(
            reader
                .graph_references("private".into(), refs, 1, None)
                .await,
            Err(Error::Forbidden)
        ));
    }
}

#[tokio::test]
async fn finalized_turn_facts_require_an_authorized_current_committed_turn() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut options = Options::new(tmp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("customer".into()).await.unwrap();
        let writer = db.authenticate(&key).await.unwrap();
        let fence = writer
            .open_voice_session("session".into(), "history".into(), 60)
            .await
            .unwrap()
            .fence;
        let ingest = |fence| {
            writer.ingest_voice_facts(
                "knowledge".into(),
                fence,
                vec![node("budget", "unverified")],
                "turn-facts".into(),
            )
        };
        assert!(matches!(ingest(fence.clone()).await, Err(Error::NotFound)));
        writer
            .commit_voice_turn(
                fence.clone(),
                VoiceTurn {
                    transcript: "My maximum is fifty.".into(),
                    generated: String::new(),
                },
            )
            .await
            .unwrap();
        ingest(fence.clone()).await.unwrap();
        let head = writer.event_head().await.unwrap();
        ingest(fence.clone()).await.unwrap();
        assert_eq!(head, writer.event_head().await.unwrap());
        let fact = writer
            .graph_references(
                "knowledge".into(),
                vec![reference("default", "budget")],
                0,
                None,
            )
            .await
            .unwrap()
            .pop()
            .unwrap()
            .node
            .unwrap()
            .node
            .fact;
        assert!(
            fact.evidence.starts_with("relaydb:voice-turn:v1:")
                && !fact.evidence.contains("session")
        );
        assert!(
            writer
                .model_transact(
                    "knowledge".into(),
                    vec![node("forgery", &fact.evidence)],
                    None
                )
                .await
                .is_err()
        );
        let token = db
            .issue_credential(
                "customer".into(),
                "default".into(),
                Role::Writer,
                Some("knowledge".into()),
                60,
            )
            .await
            .unwrap();
        let limited = db.authenticate(&token.api_key).await.unwrap();
        assert_eq!(
            writer
                .graph_voice_evidence("knowledge".into(), fence.clone(), fact.evidence.clone())
                .await
                .unwrap()
                .unwrap()
                .transcript,
            "My maximum is fifty."
        );
        assert!(
            writer
                .graph_voice_evidence("knowledge".into(), fence.clone(), "wrong".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            limited
                .graph_voice_evidence("knowledge".into(), fence.clone(), fact.evidence)
                .await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            limited
                .ingest_voice_facts(
                    "knowledge".into(),
                    fence.clone(),
                    vec![node("x", "")],
                    "x".into()
                )
                .await,
            Err(Error::Forbidden)
        ));
        writer
            .advance_voice_turn(fence.clone(), "next".into())
            .await
            .unwrap();
        assert!(matches!(ingest(fence).await, Err(Error::StaleFence)));
    }
}

#[tokio::test]
async fn deleting_derived_voice_memory_removes_text_and_embedding_in_both_adapters() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut options = Options::new(tmp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let fence = actor
            .open_voice_session("s".into(), "conversation".into(), 60)
            .await
            .unwrap()
            .fence;
        actor
            .voice_action(VoiceAction::MemoryPut {
                fence: fence.clone(),
                lease: None,
                id: "summary".into(),
                text: "derived fact".into(),
                embedding: vec![1., 0.],
            })
            .await
            .unwrap();
        let lookup = || {
            actor.voice_action(VoiceAction::Context {
                session_id: "s".into(),
                query_embedding: Some(vec![1., 0.]),
                budget_bytes: 4096,
            })
        };
        let VoiceResult::Context(before) = lookup().await.unwrap() else {
            panic!("expected context")
        };
        assert_eq!(before.memories.len(), 1);
        for _ in 0..2 {
            actor
                .voice_action(VoiceAction::MemoryDelete {
                    fence: fence.clone(),
                    lease: None,
                    id: "summary".into(),
                })
                .await
                .unwrap();
        }
        let VoiceResult::Context(after) = lookup().await.unwrap() else {
            panic!("expected context")
        };
        assert!(after.memories.is_empty());
        actor
            .advance_voice_turn(fence.clone(), "next".into())
            .await
            .unwrap();
        assert!(matches!(
            actor
                .voice_action(VoiceAction::MemoryDelete {
                    fence,
                    lease: None,
                    id: "summary".into()
                })
                .await,
            Err(Error::StaleFence)
        ));
    }
}
