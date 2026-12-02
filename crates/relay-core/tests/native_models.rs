#![cfg(feature = "native-multimodel")]

use relay_core::*;
use serde_json::json;
use std::collections::BTreeMap;

fn fact() -> Fact {
    Fact {
        evidence: "source 1".into(),
        valid_from: 1,
        valid_until: None,
        inferred: false,
    }
}
fn node(id: &str) -> ModelMutation {
    ModelMutation::CreateNode(Node {
        id: id.into(),
        properties: json!({}),
        fact: fact(),
    })
}
fn edge(id: &str, from: &str, to: &str) -> Edge {
    Edge {
        id: id.into(),
        from: from.into(),
        to: to.into(),
        relationship: "cites".into(),
        fact: fact(),
    }
}
fn vector(id: &str, dim: usize, a: f32, b: f32, tag: &str) -> Embedding {
    let mut values = vec![0.; dim];
    values[0] = a;
    values[1] = b;
    Embedding {
        id: id.into(),
        values,
        metadata: BTreeMap::from([("tag".into(), tag.into())]),
    }
}
fn doc(id: &str, value: i64) -> ModelMutation {
    ModelMutation::Document(Mutation::Insert {
        collection: "papers".into(),
        document: Document {
            id: id.into(),
            body: json!({"year":value}),
        },
    })
}
fn mixed() -> Vec<ModelMutation> {
    vec![
        doc("d", 2026),
        node("a"),
        node("b"),
        node("c"),
        ModelMutation::CreateEdge(edge("ab", "a", "b")),
        ModelMutation::CreateEdge(edge("bc", "b", "c")),
        ModelMutation::UpsertVector(vector("a", 384, 1., 0., "visible")),
    ]
}
fn traversal(start: &str, direction: Direction, hops: u8) -> Traversal {
    Traversal {
        start: start.into(),
        direction,
        relationship: Some("cites".into()),
        at: 2,
        hops,
        max_edges: 20,
        max_examined: 20,
    }
}

#[tokio::test]
async fn mixed_transaction_replay_rollback_reopen_graph_and_vector() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    let db = Database::open(opts.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("alpha".into()).await.unwrap();
    let c = "papers";
    let t = db.authenticate(&key).await.unwrap();
    let ix = IndexDefinition {
        name: "years".into(),
        fields: vec![IndexField {
            field: "year".into(),
            kind: IndexKind::Signed,
        }],
        unique: true,
    };
    t.define_index(c.into(), ix, false).await.unwrap();
    t.model_transact(c.into(), mixed(), Some("mixed".into()))
        .await
        .unwrap();
    t.model_transact(c.into(), mixed(), Some("mixed".into()))
        .await
        .unwrap();
    assert_eq!(t.event_head().await.unwrap().sequence, 7);
    assert!(
        t.model_transact(
            c.into(),
            vec![
                doc("rolled", 2027),
                node("rolled"),
                ModelMutation::CreateEdge(edge("bad", "rolled", "absent"))
            ],
            Some("failed".into())
        )
        .await
        .is_err()
    );
    assert!(
        t.graph_node(c.into(), "rolled".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(t.get(c.into(), "rolled".into()).await.unwrap().is_none());
    assert_eq!(t.verify_index(c.into(), "years".into()).await.unwrap(), 1);
    let ids = |e: Vec<Edge>| e.into_iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(
        ids(t
            .traverse(c.into(), traversal("a", Direction::Outgoing, 2))
            .await
            .unwrap()),
        ["ab", "bc"]
    );
    assert_eq!(
        ids(t
            .traverse(c.into(), traversal("c", Direction::Incoming, 2))
            .await
            .unwrap()),
        ["bc", "ab"]
    );
    let mut expired = edge("ab", "a", "b");
    expired.fact.valid_until = Some(2);
    t.model_transact(c.into(), vec![ModelMutation::UpdateEdge(expired)], None)
        .await
        .unwrap();
    assert!(
        t.traverse(c.into(), traversal("a", Direction::Outgoing, 2))
            .await
            .unwrap()
            .is_empty()
    );
    let redirected = edge("ab", "c", "a");
    t.model_transact(c.into(), vec![ModelMutation::UpdateEdge(redirected)], None)
        .await
        .unwrap();
    assert_eq!(
        ids(t
            .traverse(c.into(), traversal("a", Direction::Incoming, 1))
            .await
            .unwrap()),
        ["ab"]
    );
    let values = vector("", 384, 1., 0., "").values;
    t.model_transact(
        c.into(),
        vec![
            ModelMutation::UpsertVector(vector("b", 384, 2., 2., "visible")),
            ModelMutation::UpsertVector(vector("secret", 384, 100., 0., "red")),
        ],
        None,
    )
    .await
    .unwrap();
    let filter = BTreeMap::from([("tag".into(), "visible".into())]);
    for (metric, expected) in [
        (Distance::Dot, "b"),
        (Distance::Cosine, "a"),
        (Distance::Euclidean, "a"),
    ] {
        let hits = t
            .nearest(c.into(), values.clone(), metric, filter.clone(), 2)
            .await
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].id, expected);
        for hit in hits {
            let row = t.embedding(c.into(), hit.id).await.unwrap().unwrap();
            assert!(
                (hit.score - exact_similarity(&values, &row.values, metric).unwrap()).abs() < 1e-12
            );
        }
    }
    for dim in [768, 1536, 3072] {
        let e = vector("large", dim, 1., -0.5, "test");
        t.model_transact(c.into(), vec![ModelMutation::UpsertVector(e.clone())], None)
            .await
            .unwrap();
        assert_eq!(
            t.embedding(c.into(), "large".into()).await.unwrap(),
            Some(e)
        );
    }
    t.model_transact(
        c.into(),
        vec![ModelMutation::DeleteVector("b".into())],
        None,
    )
    .await
    .unwrap();
    let archives = tempfile::tempdir().unwrap();
    let archive = archives.path().join("backup");
    let restored = archives.path().join("restore");
    db.backup_coordinated(archive.clone()).await.unwrap();
    db.close().await.unwrap();
    Database::restore_backup(archive, restored.clone())
        .await
        .unwrap();
    opts.data_dir = restored;
    let db = Database::open(opts).await.unwrap();
    let t = db.authenticate(&key).await.unwrap();
    assert_eq!(t.verify_index(c.into(), "years".into()).await.unwrap(), 1);
    let mut restored_index = t
        .scan_index(
            c.into(),
            "years".into(),
            IndexPredicate::Prefix(vec![json!(2026)]),
        )
        .await
        .unwrap();
    assert_eq!(
        restored_index.next_page(5).await.unwrap()[0].document.id,
        "d"
    );
    drop(restored_index);
    assert_eq!(
        t.traverse(c.into(), traversal("a", Direction::Incoming, 1))
            .await
            .unwrap()[0]
            .id,
        "ab"
    );
    assert!(t.graph_edge(c.into(), "ab".into()).await.unwrap().is_some());
    assert_eq!(
        t.embedding(c.into(), "large".into())
            .await
            .unwrap()
            .unwrap()
            .values
            .len(),
        3072
    );
    assert_eq!(
        t.nearest(c.into(), values.clone(), Distance::Dot, filter.clone(), 1)
            .await
            .unwrap()[0]
            .id,
        "a"
    );
    let (_, other) = db.provision_tenant("beta".into()).await.unwrap();
    let t = db.authenticate(&other).await.unwrap();
    assert!(
        t.nearest(c.into(), values.clone(), Distance::Dot, filter.clone(), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        t.traverse(c.into(), traversal("a", Direction::Incoming, 1))
            .await
            .unwrap()
            .is_empty()
    );
    let grant = db
        .issue_credential(
            "alpha".into(),
            "default".into(),
            Role::Reader,
            Some("different".into()),
            300,
        )
        .await
        .unwrap();
    let t = db.authenticate(&grant.api_key).await.unwrap();
    assert!(matches!(
        t.nearest(c.into(), values, Distance::Dot, filter, 1).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        t.traverse(c.into(), traversal("a", Direction::Outgoing, 1))
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        t.model_transact(c.into(), vec![node("forbidden")], None)
            .await,
        Err(Error::Forbidden)
    ));
}
