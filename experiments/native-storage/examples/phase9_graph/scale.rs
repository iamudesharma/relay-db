use super::*;

fn node_id(i: usize) -> String {
    format!("n{i:07}")
}
fn relation(i: usize, nodes: usize) -> Edge {
    let from = if i % 16 == 15 { 0 } else { i % nodes };
    let offset = 1 + (i / nodes) % 15;
    let to = (i % nodes + offset) % nodes;
    edge(&format!("e{i:08}"), &node_id(from), "RELATED", &node_id(to))
}
fn step() -> GraphStep {
    GraphStep {
        direction: Direction::Outgoing,
        relationship: Some("RELATED".into()),
        target: Default::default(),
        edge_properties: Default::default(),
    }
}

pub(super) async fn run(
    db: &Database,
    t: &Tenant<'_>,
    nodes: usize,
    edges: usize,
    start: Instant,
) -> Result<()> {
    let ingest_io = sqlite_sync::Snapshot::now();
    let mut logical = 0usize;
    for (is_node, total) in [(true, nodes), (false, edges)] {
        let mut timer = Times::default();
        for first in (0..total).step_by(32) {
            let mut batch = Vec::new();
            for i in first..(first + 32).min(total) {
                let op = if is_node {
                    node(&node_id(i), "Entity", json!({"cohort":i%16}))
                } else {
                    ModelMutation::CreateEdge(relation(i, nodes))
                };
                logical += serde_json::to_vec(&op)?.len();
                batch.push(op);
            }
            let start = Instant::now();
            commit(
                t,
                batch,
                Some(format!("load-{}-{first}", if is_node { "n" } else { "e" })),
            )
            .await?;
            timer.add(start);
        }
        timer.emit(
            if is_node {
                "node_batch_ingest"
            } else {
                "atomic_edge_batch_ingest"
            },
            total,
        );
    }
    if db.native_memory_usage().is_some() {
        counters(db, "after_ingest", start).await?;
    } else {
        println!(
            "{}",
            json!({"type":"sqlite_ingest_counters","io":sqlite_sync::Snapshot::now().since(&ingest_io)})
        );
    }
    println!(
        "{}",
        json!({"type":"scale","nodes":nodes,"edges":edges,"hub_out_degree":(0..edges).filter(|i|i%16==15||i%nodes==0).count(),
        "input_mutation_bytes":logical,"batch_limit":32,"cache":"same-process post-ingest, one warm-up per plan","concurrent_queries":1})
    );
    for name in [
        "node_uniform",
        "node_skewed",
        "edge_lookup",
        "one_hop",
        "two_hop",
        "three_hop",
        "high_degree_bounded",
    ] {
        let mut timer = Times::default();
        let mut work = Vec::new();
        let mut budget_rejections = Times::default();
        for i in 0..=128 {
            let id = (7204 + i * 7919) % nodes;
            let root = node_id(if name == "high_degree_bounded" { 0 } else { id });
            let op = match name {
                "node_uniform" => GraphOperation::GetNode { id: root },
                "node_skewed" => GraphOperation::GetNode {
                    id: if i % 5 != 0 { node_id(i % 8) } else { root },
                },
                "edge_lookup" => GraphOperation::GetEdge {
                    id: format!("e{:08}", (7204 + i * 7919) % edges),
                },
                "one_hop" | "high_degree_bounded" => GraphOperation::Neighbors {
                    start: root,
                    step: step(),
                    limit: 8,
                },
                _ => GraphOperation::Traverse {
                    start: root,
                    step: step(),
                    depth: if name == "two_hop" { 2 } else { 3 },
                    order: TraversalOrder::BreadthFirst,
                    limit: 16,
                },
            };
            let start = Instant::now();
            let result = match read(t, op, 1).await {
                Ok(result) => result,
                Err(Error::Overloaded) => {
                    if i > 0 {
                        budget_rejections.add(start);
                    }
                    continue;
                }
                Err(err) => return Err(err),
            };
            if i > 0 {
                timer.add(start);
                let returned = match &result.data {
                    GraphData::Paths { paths } => paths.len(),
                    _ => 1,
                };
                work.push((
                    result.work.visited_nodes,
                    result.work.examined_edges,
                    returned,
                ));
            }
            match result.data {
                GraphData::Node { node: Some(_) }
                | GraphData::Edge { edge: Some(_) }
                | GraphData::Paths { .. } => {}
                _ => return Err(Error::Invalid("missing fixture row")),
            }
        }
        timer.emit(name, timer.0.len());
        println!(
            "{}",
            json!({"type":"read_outcomes","plan":name,"offered":128,"successful":timer.0.len(),
            "budget_or_admission_rejections":budget_rejections.0.len(),"rejection_times_ns":budget_rejections.0,
            "samples_visited_nodes_examined_edges_returned":work})
        );
    }
    let mut updates = Times::default();
    for i in 0..128 {
        let mut e = relation(i % 8, nodes);
        e.fact.valid_from = i as i64;
        e.fact.evidence = format!("correction/{i}");
        let start = Instant::now();
        commit(
            t,
            vec![ModelMutation::UpdateEdge(e)],
            Some(format!("hot-{i}")),
        )
        .await?;
        updates.add(start);
    }
    updates.emit("hot_edge_update", 128);
    Ok(())
}
