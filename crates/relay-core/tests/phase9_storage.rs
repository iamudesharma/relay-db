#![cfg(feature = "native-multimodel")]
use relay_core::*;
use serde_json::json;

fn fact(source: &str) -> Fact {
    Fact {
        evidence: source.into(),
        valid_from: 1,
        valid_until: None,
        inferred: false,
    }
}
fn node(id: &str) -> ModelMutation {
    ModelMutation::PutNode {
        node: Node {
            id: id.into(),
            properties: json!({"category":"display"}),
            fact: fact("catalog"),
        },
        labels: vec!["Product".into()],
    }
}
fn edge(id: &str, to: &str) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: id.into(),
            from: "a".into(),
            to: to.into(),
            relationship: "PREFERS".into(),
            fact: fact("turn-7"),
        },
        properties: json!({"weight":0.3}),
        confidence: None,
    }
}
fn lookup(id: &str) -> GraphQuery {
    GraphQuery {
        valid_at: 1,
        recorded_at: None,
        limits: GraphLimits::default(),
        operation: GraphOperation::GetEdge { id: id.into() },
    }
}
async fn persist(t: &Tenant<'_>, ops: Vec<ModelMutation>) -> Result<()> {
    t.model_transact("graph".into(), ops, None)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn scoped_graph_commits_recover_with_history_indexes_and_idempotent_events() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::new(tmp.path().join("live"));
        opts.native_storage = native;
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("accounts".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        let seed = vec![
            node("a"),
            node("b"),
            node("c"),
            edge("e", "b"),
            edge("parallel", "b"),
            ModelMutation::Document(Mutation::Insert {
                collection: "orders".into(),
                document: Document {
                    id: "order".into(),
                    body: json!({"status":"open"}),
                },
            }),
        ];
        t.model_transact("graph".into(), seed.clone(), Some("seed".into()))
            .await
            .unwrap();
        t.model_transact("graph".into(), seed.clone(), Some("seed".into()))
            .await
            .unwrap();
        let events = t
            .read_events(
                None,
                EventFilter {
                    collection: Some("graph".into()),
                    ..Default::default()
                },
                20,
            )
            .await
            .unwrap();
        assert_eq!(events.events.len(), 5);
        assert!(
            events
                .events
                .iter()
                .all(|e| e.transaction_id == events.events[0].transaction_id)
        );
        let GraphData::Edge {
            edge: Some(original),
        } = t
            .graph_query("graph".into(), lookup("e"))
            .await
            .unwrap()
            .data
        else {
            panic!("missing edge")
        };
        let then = original.modified_at_ms.unwrap();
        assert!(matches!(
            persist(&t, vec![ModelMutation::DeleteNode("b".into())]).await,
            Err(Error::Conflict)
        ));
        let before = t.event_head().await.unwrap().sequence;
        assert!(
            persist(
                &t,
                vec![edge("e", "c"), ModelMutation::DeleteNode("missing".into())]
            )
            .await
            .is_err()
        );
        assert_eq!(
            t.graph_edge("graph".into(), "e".into())
                .await
                .unwrap()
                .unwrap()
                .to,
            "b"
        );
        assert_eq!(t.event_head().await.unwrap().sequence, before);
        persist(
            &t,
            vec![edge("e", "c"), ModelMutation::DeleteEdge("parallel".into())],
        )
        .await
        .unwrap();
        assert!(
            matches!(
                persist(&t, vec![ModelMutation::DeleteNode("b".into())]).await,
                Err(Error::Conflict)
            ),
            "retained historical endpoints remain protected"
        );
        db.backup_coordinated(tmp.path().join("backup"))
            .await
            .unwrap();
        db.close().await.unwrap();
        opts.data_dir = tmp.path().join("restored");
        Database::restore_backup(tmp.path().join("backup"), opts.data_dir.clone())
            .await
            .unwrap();
        let db = Database::open(opts).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        t.model_transact("graph".into(), seed.clone(), Some("seed".into()))
            .await
            .unwrap();
        let mut historical = lookup("e");
        historical.recorded_at = Some(then);
        let GraphData::Edge { edge: Some(saved) } = t
            .graph_query("graph".into(), historical)
            .await
            .unwrap()
            .data
        else {
            panic!("missing retained history")
        };
        assert_eq!(saved.edge, original.edge);
        assert_eq!(saved.superseded_at_ms, None);
        assert_eq!(
            t.graph_edge("graph".into(), "e".into())
                .await
                .unwrap()
                .unwrap()
                .to,
            "c"
        );
        assert!(
            t.get("orders".into(), "order".into())
                .await
                .unwrap()
                .is_some()
        );
        assert!(t.get("\0edge/graph".into(), "e".into()).await.is_err());
        persist(
            &t,
            vec![
                ModelMutation::DeleteEdge("e".into()),
                ModelMutation::DeleteNode("b".into()),
            ],
        )
        .await
        .unwrap();
        assert!(
            t.graph_node("graph".into(), "b".into())
                .await
                .unwrap()
                .is_none()
        );
        let after_delete = t.event_head().await.unwrap().sequence;
        assert!(
            t.model_transact("graph".into(), seed, Some("seed".into()))
                .await
                .unwrap()
                .committed
        );
        assert!(
            t.graph_node("graph".into(), "b".into())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(t.event_head().await.unwrap().sequence, after_delete);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn unique_identifiers_merges_and_vector_history_reject_dangling_references() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::new(tmp.path());
        opts.native_storage = native;
        let db = Database::open(opts).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        let alias = |spelling: &str, id: &str| ModelMutation::BindAlias {
            namespace: "alias".into(),
            identifier: spelling.into(),
            node_id: id.into(),
            evidence: "catalog import".into(),
        };
        let merge = |source: &str, target: &str| ModelMutation::MergeEntity {
            source: source.into(),
            target: target.into(),
            evidence: "approved correction".into(),
        };
        persist(
            &t,
            vec![
                node("a"),
                node("b"),
                node("c"),
                alias("A  Brand", "a"),
                merge("a", "b"),
            ],
        )
        .await
        .unwrap();
        for missing in [
            ModelMutation::DeleteNode("missing".into()),
            ModelMutation::DeleteAlias {
                namespace: "sku".into(),
                identifier: "missing".into(),
            },
            ModelMutation::UnmergeEntity("missing".into()),
        ] {
            assert!(matches!(
                persist(&t, vec![missing]).await,
                Err(Error::NotFound)
            ));
        }
        for conflicting in [
            alias("a brand", "c"),
            alias("a brand", "unknown-node"),
            merge("b", "c"),
            merge("b", "a"),
            ModelMutation::DeleteNode("a".into()),
            ModelMutation::DeleteNode("b".into()),
        ] {
            assert!(matches!(
                persist(&t, vec![conflicting]).await,
                Err(Error::Conflict)
            ));
        }
        let query = GraphQuery {
            operation: GraphOperation::Resolve {
                namespace: "alias".into(),
                identifier: "A Brand".into(),
            },
            ..lookup("x")
        };
        let GraphData::Node {
            node: Some(resolved),
        } = t.graph_query("graph".into(), query).await.unwrap().data
        else {
            panic!("missing alias")
        };
        assert_eq!(resolved.node.id, "b");
        persist(
            &t,
            vec![
                ModelMutation::UnmergeEntity("a".into()),
                ModelMutation::DeleteAlias {
                    namespace: "alias".into(),
                    identifier: "a brand".into(),
                },
                ModelMutation::DeleteNode("a".into()),
            ],
        )
        .await
        .unwrap();
        let mut n = node("ref");
        let ModelMutation::PutNode {
            node: ref mut record,
            ..
        } = n
        else {
            unreachable!()
        };
        record.properties = json!({"embedding_id":"v"});
        assert!(matches!(
            persist(&t, vec![n.clone()]).await,
            Err(Error::NotFound)
        ));
        let embed = Embedding {
            id: "v".into(),
            values: vec![1.; 384],
            metadata: Default::default(),
        };
        persist(&t, vec![ModelMutation::UpsertVector(embed.clone()), n])
            .await
            .unwrap();
        let hits = t
            .nearest(
                "graph".into(),
                embed.values.clone(),
                Distance::Cosine,
                Default::default(),
                1,
            )
            .await
            .unwrap();
        assert_eq!(hits[0].id, "v");
        assert_eq!(
            t.embedding("graph".into(), "v".into())
                .await
                .unwrap()
                .unwrap(),
            embed
        );
        persist(&t, vec![node("ref")]).await.unwrap();
        assert!(matches!(
            persist(&t, vec![ModelMutation::DeleteVector("v".into())]).await,
            Err(Error::Conflict)
        ));
        persist(
            &t,
            vec![
                ModelMutation::DeleteNode("ref".into()),
                ModelMutation::DeleteVector("v".into()),
            ],
        )
        .await
        .unwrap();
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn history_eviction_reports_an_explicit_resynchronization_frontier() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::new(tmp.path());
        opts.native_storage = native;
        let db = Database::open(opts).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        persist(&t, vec![node("a"), node("b"), node("c"), edge("e", "b")])
            .await
            .unwrap();
        let GraphData::Edge {
            edge: Some(original),
        } = t
            .graph_query("graph".into(), lookup("e"))
            .await
            .unwrap()
            .data
        else {
            panic!("missing edge")
        };
        for _ in 0..17 {
            persist(&t, vec![edge("e", "c")]).await.unwrap();
        }
        let mut historical = lookup("e");
        historical.recorded_at = original.modified_at_ms;
        assert!(matches!(
            t.graph_query("graph".into(), historical.clone()).await,
            Err(Error::ResyncRequired)
        ));
        historical.operation = GraphOperation::Neighbors {
            start: "b".into(),
            step: GraphStep {
                relationship: None,
                direction: Direction::Incoming,
                target: Default::default(),
                edge_properties: Default::default(),
            },
            limit: 5,
        };
        assert!(matches!(
            t.graph_query("graph".into(), historical).await,
            Err(Error::ResyncRequired)
        ));
        persist(&t, vec![ModelMutation::DeleteNode("b".into())])
            .await
            .unwrap();
        db.close().await.unwrap();
    }
}

#[test]
fn model_wire_rejects_undeclared_scope_and_cross_partition_endpoint_fields() {
    let raw = serde_json::to_value(edge("x", "b")).unwrap();
    for path in ["/value/edge", "/value/edge/fact", "/value"] {
        let mut candidate = raw.clone();
        candidate.pointer_mut(path).unwrap()["tenant_id"] = json!("another-tenant");
        assert!(
            serde_json::from_value::<ModelMutation>(candidate).is_err(),
            "{path}"
        );
    }
    let mut n = serde_json::to_value(node("a")).unwrap();
    n["value"]["node"]["partition_id"] = json!("different");
    assert!(serde_json::from_value::<ModelMutation>(n).is_err());
    let mut swapped = raw;
    swapped["value"]["edge"]["to"] = json!({"partition_id":"other","node_id":"b"});
    assert!(serde_json::from_value::<ModelMutation>(swapped).is_err());
}

#[tokio::test]
async fn intermediate_states_of_one_transaction_hold_no_historical_endpoint_or_vector() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("tx".into()).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        persist(&t, vec![node("a"), node("b"), node("c"), edge("e", "b")])
            .await
            .unwrap();
        let mut temporary = edge("e", "c");
        let ModelMutation::PutEdge {
            ref mut properties, ..
        } = temporary
        else {
            panic!()
        };
        *properties = json!({"embedding_id":"temp"});
        persist(
            &t,
            vec![
                ModelMutation::UpsertVector(Embedding {
                    id: "temp".into(),
                    values: vec![1.; 384],
                    metadata: Default::default(),
                }),
                temporary,
                edge("e", "b"),
                ModelMutation::DeleteNode("c".into()),
                ModelMutation::DeleteVector("temp".into()),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            t.graph_edge("graph".into(), "e".into())
                .await
                .unwrap()
                .unwrap()
                .to,
            "b"
        );
        assert!(
            t.embedding("graph".into(), "temp".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            t.graph_node("graph".into(), "c".into())
                .await
                .unwrap()
                .is_none()
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn create_and_update_validate_every_property_before_admission() {
    for native in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut options = Options::new(temp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("property-test".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        let ModelMutation::PutNode { node: valid, .. } = node("product") else {
            unreachable!()
        };
        let too_many = (0..33)
            .map(|i| (format!("key{i}"), json!(i)))
            .collect::<serde_json::Map<_, _>>();
        for bad in [
            json!(too_many),
            json!({"embedding_id":42}),
            json!({"bad\0name":0}),
        ] {
            let invalid = Node {
                properties: bad,
                ..valid.clone()
            };
            for mutation in [
                ModelMutation::CreateNode(invalid.clone()),
                ModelMutation::UpdateNode(invalid),
            ] {
                assert!(matches!(
                    persist(&t, vec![mutation]).await,
                    Err(Error::Invalid(_))
                ));
            }
        }
        for mutation in [
            ModelMutation::BindAlias {
                namespace: "sku".into(),
                identifier: "abc".into(),
                node_id: "product".into(),
                evidence: "relaydb:voice-turn:v1:unverified".into(),
            },
            ModelMutation::MergeEntity {
                source: "product".into(),
                target: "another".into(),
                evidence: "relaydb:voice-turn:v1:unverified".into(),
            },
        ] {
            assert!(matches!(
                persist(&t, vec![mutation]).await,
                Err(Error::Invalid(_))
            ));
        }
        assert!(
            t.graph_node("graph".into(), "product".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            t.read_events(None, EventFilter::default(), 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
    }
}
