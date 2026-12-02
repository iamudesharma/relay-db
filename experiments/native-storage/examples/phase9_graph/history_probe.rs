use super::*;

const STRICT_BYTES: usize = 128 << 10;

fn record_fact(epoch: usize) -> Fact {
    fact(&format!("application-event-{epoch}"))
}

fn entity(kind: &str, index: usize, epoch: usize) -> ModelMutation {
    let id = format!("{kind}-{index}");
    ModelMutation::PutNode {
        node: Node {
            properties: json!({"sku":id,"stock_class":epoch % 3}),
            id,
            fact: record_fact(epoch),
        },
        labels: vec![kind.into()],
    }
}

fn choice(epoch: usize) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: "choice-0".into(),
            from: "account-0".into(),
            to: format!("product-{}", epoch % 17),
            relationship: "INTERESTED_IN".into(),
            fact: record_fact(epoch),
        },
        properties: json!({"origin":"purchase-history"}),
        confidence: None,
    }
}

fn query(budget: usize) -> GraphQuery {
    GraphQuery {
        valid_at: 1,
        recorded_at: None,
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

pub(super) async fn compare(t: &Tenant<'_>, phase: &str, epoch: usize) -> Result<()> {
    let mut reads = Vec::new();
    for budget in [STRICT_BYTES, GraphLimits::default().max_memory_bytes] {
        let started = Instant::now();
        let read = t.graph_query(COLLECTION.into(), query(budget)).await;
        let elapsed_ns = started.elapsed().as_nanos();
        let body = match read {
            Ok(result) => {
                let GraphData::Paths { paths } = &result.data else {
                    return Err(Error::Invalid("expected one-hop paths"));
                };
                let target = format!("product-{}", epoch % 17);
                if paths.len() != 1
                    || paths[0].edges.len() != 1
                    || paths[0].nodes != ["account-0", target.as_str()]
                    || paths[0].edges[0].edge.id != "choice-0"
                    || paths[0].edges[0].edge.to != target
                    || paths[0].edges[0].edge.fact != record_fact(epoch)
                {
                    return Err(Error::Invalid("history probe returned an unexpected path"));
                }
                Some(serde_json::to_value(result.data)?)
            }
            Err(Error::Overloaded) => None,
            Err(other) => return Err(other),
        };
        println!(
            "{}",
            json!({"type":"history_probe","phase":phase,"epoch":epoch,"budget_bytes":budget,
                "elapsed_ns":elapsed_ns,"result":body})
        );
        reads.push(body);
    }
    if reads[0].is_none() || reads[0] != reads[1] {
        return Err(Error::Invalid(
            "strict current history probe differs from reference",
        ));
    }
    Ok(())
}

pub(super) async fn run(t: &Tenant<'_>) -> Result<()> {
    let mut seed = vec![entity("account", 0, 0)];
    seed.extend((0..17).map(|i| entity("product", i, 0)));
    seed.push(choice(0));
    commit(t, seed, None).await?;
    compare(t, "fresh", 0).await?;
    for epoch in 1..=20 {
        let mut edits: Vec<_> = (0..17).map(|i| entity("product", i, epoch)).collect();
        edits.push(choice(epoch));
        commit(t, edits, None).await?;
    }
    compare(t, "full_history", 20).await?;
    if !matches!(
        t.graph_query(COLLECTION.into(), query(4096)).await,
        Err(Error::Overloaded)
    ) {
        return Err(Error::Invalid(
            "history probe expected a bounded low-memory rejection",
        ));
    }
    Ok(())
}
