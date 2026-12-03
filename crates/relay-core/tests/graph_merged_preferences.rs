#![cfg(feature = "native-multimodel")]
use relay_core::*;
use serde_json::json;
fn fact() -> Fact {
    Fact {
        valid_from: 0,
        valid_until: None,
        inferred: false,
        evidence: "fixture".into(),
    }
}
fn node(id: &str, label: &str) -> ModelMutation {
    ModelMutation::PutNode {
        node: Node {
            id: id.into(),
            fact: fact(),
            properties: json!({}),
        },
        labels: vec![label.into()],
    }
}
fn link(id: &str, a: &str, kind: &str, b: &str) -> ModelMutation {
    ModelMutation::CreateEdge(Edge {
        id: id.into(),
        from: a.into(),
        to: b.into(),
        relationship: kind.into(),
        fact: fact(),
    })
}
fn merge(a: &str, b: &str) -> ModelMutation {
    ModelMutation::MergeEntity {
        source: a.into(),
        target: b.into(),
        evidence: format!("review-{a}"),
    }
}

#[tokio::test]
async fn reviewed_duplicate_customer_product_and_feature_cannot_bypass_exclusions() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opt = Options::new(dir.path());
        opt.native_storage = native;
        let db = Database::open(opt).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        t.model_transact(
            "catalog".into(),
            vec![
                node("customer", "Customer"),
                node("old-customer", "Customer"),
                node("product", "Product"),
                node("old-product", "Product"),
                node("safe", "Product"),
                node("feature", "Feature"),
                node("old-feature", "Feature"),
                link("explicit", "old-customer", "DISLIKES", "old-feature"),
                link("spec", "old-product", "HAS_FEATURE", "feature"),
            ],
            None,
        )
        .await
        .unwrap();
        let before = t
            .graph_query(
                "catalog".into(),
                GraphQuery {
                    valid_at: 2,
                    recorded_at: None,
                    limits: Default::default(),
                    operation: GraphOperation::GetEdge { id: "spec".into() },
                },
            )
            .await
            .unwrap();
        let GraphData::Edge { edge: Some(record) } = before.data else {
            panic!("missing product relationship");
        };
        let cutoff = record.modified_at_ms.unwrap();
        t.model_transact(
            "catalog".into(),
            vec![
                merge("old-customer", "customer"),
                merge("old-product", "product"),
                merge("old-feature", "feature"),
            ],
            None,
        )
        .await
        .unwrap();
        let query = |recorded_at| GraphQuery {
            valid_at: 2,
            recorded_at,
            limits: Default::default(),
            operation: GraphOperation::ProductContext {
                customer: "customer".into(),
                candidates: GraphCandidates::Ids {
                    ids: vec!["product".into(), "old-product".into(), "safe".into()],
                },
                constraints: Default::default(),
                policy: Default::default(),
                ranking: None,
                voice_fence: None,
                limit: 3,
            },
        };
        let GraphData::Context {
            products,
            preferences,
            ..
        } = t
            .graph_query("catalog".into(), query(None))
            .await
            .unwrap()
            .data
        else {
            panic!("expected product context");
        };
        assert_eq!(
            products
                .iter()
                .map(|p| p.product.node.id.as_str())
                .collect::<Vec<_>>(),
            ["safe"]
        );
        assert_eq!(preferences[0].edge.id, "explicit");
        let GraphData::Context {
            products,
            preferences,
            identity_evidence,
            ..
        } = t
            .graph_query("catalog".into(), query(Some(cutoff)))
            .await
            .unwrap()
            .data
        else {
            panic!("expected historical context");
        };
        assert_eq!(products.len(), 3);
        assert!(preferences.is_empty());
        assert!(identity_evidence.is_empty());
        t.model_transact(
            "catalog".into(),
            vec![ModelMutation::UnmergeEntity("old-customer".into())],
            None,
        )
        .await
        .unwrap();
        let GraphData::Context { products, .. } = t
            .graph_query("catalog".into(), query(None))
            .await
            .unwrap()
            .data
        else {
            panic!("expected corrected context");
        };
        assert_eq!(products.len(), 2);
        assert!(products.iter().any(|p| p.product.node.id == "product"));
    }
}
