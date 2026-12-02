#![cfg(feature = "native-multimodel")]
use relay_core::*;
use serde_json::json;
use std::time::Instant;

const COLLECTION: &str = "inventory";
const STRICT: usize = 128 << 10;

fn fact(epoch: u64) -> Fact {
    Fact {
        valid_from: 0,
        valid_until: None,
        evidence: format!("application-event-{epoch}"),
        inferred: false,
    }
}
fn node(kind: &str, i: u64, epoch: u64) -> ModelMutation {
    let id = format!("{kind}-{i}");
    ModelMutation::PutNode {
        node: Node {
            id: id.clone(),
            properties: json!({"sku":id,"stock_class":epoch%3}),
            fact: fact(epoch),
        },
        labels: vec![kind.into()],
    }
}
fn choice(epoch: u64) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: "choice-0".into(),
            from: "account-0".into(),
            to: format!("product-{}", epoch % 17),
            relationship: "INTERESTED_IN".into(),
            fact: fact(epoch),
        },
        properties: json!({"origin":"purchase-history"}),
        confidence: None,
    }
}
fn query(budget: usize, recorded_at: Option<i64>) -> GraphQuery {
    GraphQuery {
        valid_at: 1,
        recorded_at,
        limits: GraphLimits {
            max_depth: 1,
            max_nodes: 8,
            max_edges: 8,
            max_intermediate: 24,
            max_result_bytes: 8192.min(budget),
            max_memory_bytes: budget,
            timeout_ms: 250,
        },
        operation: GraphOperation::Neighbors {
            start: "account-0".into(),
            step: GraphStep {
                direction: Direction::Outgoing,
                relationship: Some("INTERESTED_IN".into()),
                target: Default::default(),
                edge_properties: Default::default(),
            },
            limit: 2,
        },
    }
}

async fn compare(t: &Tenant<'_>, backend: &str, phase: &str) -> bool {
    let mut outputs = Vec::new();
    for budget in [STRICT, GraphLimits::default().max_memory_bytes] {
        let start = Instant::now();
        let result = t.graph_query(COLLECTION.into(), query(budget, None)).await;
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        let (outcome, body) = match result {
            Ok(r) => {
                let GraphData::Paths { paths } = &r.data else {
                    panic!("expected paths")
                };
                assert_eq!(paths.len(), 1);
                assert_eq!(paths[0].edges.len(), 1);
                assert_eq!(
                    paths[0].nodes,
                    ["account-0", paths[0].edges[0].edge.to.as_str()]
                );
                ("ok", Some(serde_json::to_value(r.data).unwrap()))
            }
            Err(Error::Overloaded) => ("overloaded", None),
            Err(e) => panic!("unexpected graph error: {e}"),
        };
        println!(
            "history_budget {}",
            json!({"backend":backend,"phase":phase,"max_memory_bytes":budget,
            "outcome":outcome,"elapsed_ns":elapsed_ns,"result_bytes":body.as_ref().map(|b|serde_json::to_vec(b).unwrap().len())})
        );
        outputs.push(body);
    }
    assert!(
        outputs[1].is_some(),
        "default graph budget must resolve the reference result"
    );
    outputs[0]
        .as_ref()
        .is_some_and(|strict| Some(strict) == outputs[1].as_ref())
}

async fn timestamp(t: &Tenant<'_>) -> i64 {
    let mut q = query(GraphLimits::default().max_memory_bytes, None);
    q.operation = GraphOperation::GetEdge {
        id: "choice-0".into(),
    };
    let GraphData::Edge { edge: Some(record) } =
        t.graph_query(COLLECTION.into(), q).await.unwrap().data
    else {
        panic!("missing edge")
    };
    record.modified_at_ms.unwrap()
}

#[tokio::test]
async fn current_one_hop_uses_the_same_bounded_budget_after_history_fills_and_reopens() {
    let mut failures = Vec::new();
    for native in [false, true] {
        let backend = if native { "native" } else { "sqlite" };
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("customer-0-0".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        let mut seed = vec![node("account", 0, 0)];
        seed.extend((0..17).map(|i| node("product", i, 0)));
        seed.push(choice(0));
        t.model_transact(COLLECTION.into(), seed, None)
            .await
            .unwrap();
        assert!(compare(&t, backend, "fresh").await);
        let evicted = timestamp(&t).await;
        let mut retained = None;
        for epoch in 1..=20 {
            let mut updates = (0..17)
                .map(|i| node("product", i, epoch))
                .collect::<Vec<_>>();
            updates.push(choice(epoch));
            t.model_transact(COLLECTION.into(), updates, None)
                .await
                .unwrap();
            if epoch == 8 {
                retained = Some(timestamp(&t).await);
            }
        }
        if !compare(&t, backend, "full_history").await {
            failures.push((backend, "full_history"));
        }
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        if !compare(&t, backend, "reopened").await {
            failures.push((backend, "reopened"));
        }
        assert!(matches!(
            t.graph_query(COLLECTION.into(), query(4096, None)).await,
            Err(Error::Overloaded)
        ));
        let max = GraphLimits::default().max_memory_bytes;
        assert!(matches!(
            t.graph_query(COLLECTION.into(), query(max, Some(evicted)))
                .await,
            Err(Error::ResyncRequired)
        ));
        let GraphData::Paths { paths } = t
            .graph_query(COLLECTION.into(), query(max, retained))
            .await
            .unwrap()
            .data
        else {
            panic!("expected retained path")
        };
        assert_eq!(paths[0].edges[0].edge.fact, fact(8));
        assert_eq!(paths[0].nodes, ["account-0", "product-8"]);
        db.close().await.unwrap();
    }
    assert!(
        failures.is_empty(),
        "strict current reads differed from reference: {failures:?}"
    );
}
