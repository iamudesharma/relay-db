#![cfg(feature = "native-multimodel")]

use relay_core::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const GRAPH: &str = "knowledge";

async fn database(native: bool) -> (tempfile::TempDir, Database, String) {
    let dir = tempfile::tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.native_storage = native;
    let db = Database::open(options).await.unwrap();
    let (_, key) = db.provision_tenant("shop".into()).await.unwrap();
    (dir, db, key)
}

fn fact(id: &str) -> Fact {
    Fact {
        valid_from: 1,
        valid_until: None,
        inferred: false,
        evidence: format!("catalogue:{id}"),
    }
}
fn node(id: &str, label: &str, props: Value) -> ModelMutation {
    ModelMutation::PutNode {
        labels: vec![label.into()],
        node: Node {
            id: id.into(),
            properties: props,
            fact: fact(id),
        },
    }
}
fn link(id: &str, from: &str, to: &str, rel: &str, fact: Fact, props: Value) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: id.into(),
            from: from.into(),
            to: to.into(),
            relationship: rel.into(),
            fact,
        },
        properties: props,
        confidence: None,
    }
}
fn edge(id: &str, a: &str, b: &str, rel: &str) -> ModelMutation {
    link(id, a, b, rel, fact(id), json!({}))
}
fn request(operation: GraphOperation) -> GraphQuery {
    GraphQuery {
        valid_at: 10,
        recorded_at: None,
        limits: GraphLimits {
            timeout_ms: 2000,
            ..Default::default()
        },
        operation,
    }
}
fn step(kind: Option<&str>) -> GraphStep {
    GraphStep {
        direction: Direction::Outgoing,
        relationship: kind.map(String::from),
        target: NodeFilter::default(),
        edge_properties: BTreeMap::new(),
    }
}
async fn read(t: &Tenant<'_>, op: GraphOperation) -> GraphData {
    t.graph_query(GRAPH.into(), request(op)).await.unwrap().data
}
async fn write(t: &Tenant<'_>, rows: Vec<ModelMutation>) {
    for batch in rows.chunks(32) {
        t.model_transact(GRAPH.into(), batch.to_vec(), None)
            .await
            .unwrap();
    }
}
fn paths(data: GraphData) -> Vec<GraphPath> {
    let GraphData::Paths { paths } = data else {
        panic!("expected paths")
    };
    paths
}
fn reachable(edges: &[(String, String)], source: &str, depth: usize) -> BTreeMap<String, usize> {
    let mut visited = BTreeMap::from([(source.to_owned(), 0usize)]);
    let mut queue = VecDeque::from([source.to_owned()]);
    while let Some(at) = queue.pop_front() {
        if visited[&at] >= depth {
            continue;
        }
        for (_, to) in edges.iter().filter(|(from, _)| from == &at) {
            if !visited.contains_key(to) {
                visited.insert(to.clone(), visited[&at] + 1);
                queue.push_back(to.clone());
            }
        }
    }
    visited.remove(source);
    visited
}

#[tokio::test]
async fn bounded_traversals_agree_with_a_directed_multigraph_reference_on_both_backends() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let tenant = db.authenticate(&key).await.unwrap();
        let ids = (0..10).map(|n| format!("n{n}")).collect::<Vec<_>>();
        write(
            &tenant,
            ids.iter().map(|n| node(n, "Vertex", json!({}))).collect(),
        )
        .await;
        let mut edges = vec![];
        let mut mutations = vec![];
        for (i, a) in ids.iter().enumerate() {
            for j in [(i + 1) % 10, (i + 3) % 10, (i + 3) % 10, i] {
                let id = format!("e{:03}", edges.len());
                edges.push((a.clone(), ids[j].clone()));
                mutations.push(edge(&id, a, &ids[j], "LINK"));
            }
        }
        for batch in mutations.chunks(32) {
            if let Err(err) = tenant
                .model_transact(GRAPH.into(), batch.to_vec(), None)
                .await
            {
                panic!(
                    "native={native} {} edges: {err}; {:?}",
                    batch.len(),
                    db.write_queue_metrics()
                );
            }
        }
        for start in ids.iter().take(3) {
            let expected = reachable(&edges, start, 3);
            for order in [TraversalOrder::BreadthFirst, TraversalOrder::DepthFirst] {
                let got = paths(
                    read(
                        &tenant,
                        GraphOperation::Traverse {
                            start: start.clone(),
                            step: step(Some("LINK")),
                            depth: 3,
                            order,
                            limit: 100,
                        },
                    )
                    .await,
                );
                assert_eq!(
                    got.iter()
                        .map(|p| p.nodes.last().unwrap().clone())
                        .collect::<BTreeSet<_>>(),
                    expected.keys().cloned().collect()
                );
                assert_eq!(got.len(), expected.len());
                for p in got {
                    assert_eq!(p.nodes.first().unwrap(), start);
                    assert_eq!(p.edges.len() + 1, p.nodes.len());
                    if matches!(order, TraversalOrder::BreadthFirst) {
                        assert_eq!(p.edges.len(), expected[p.nodes.last().unwrap()]);
                    }
                    for (positions, e) in p.nodes.windows(2).zip(p.edges) {
                        assert_eq!((&positions[0], &positions[1]), (&e.edge.from, &e.edge.to));
                    }
                }
            }
            for (to, length) in &expected {
                let got = paths(
                    read(
                        &tenant,
                        GraphOperation::ShortestPath {
                            start: start.clone(),
                            target: to.clone(),
                            step: step(Some("LINK")),
                        },
                    )
                    .await,
                );
                assert_eq!(got.len(), 1);
                assert_eq!(got[0].edges.len(), *length);
            }
        }
        // Neighbor identity is the edge; parallel relationships and self-loops remain distinct.
        let n = paths(
            read(
                &tenant,
                GraphOperation::Neighbors {
                    start: ids[0].clone(),
                    step: step(None),
                    limit: 100,
                },
            )
            .await,
        );
        assert_eq!(n.len(), 4);
        let mut q = request(GraphOperation::Traverse {
            start: ids[0].clone(),
            step: step(None),
            depth: 3,
            order: TraversalOrder::DepthFirst,
            limit: 50,
        });
        q.limits.max_edges = 1;
        assert!(matches!(
            tenant.graph_query_detailed(GRAPH.into(), q.clone()).await,
            Err(Error::GraphOverload(
                relay_core::GraphOverloadReason::TraversedEdges
            ))
        ));
        q.limits.max_edges = 200;
        q.limits.max_nodes = 1;
        assert!(matches!(
            tenant.graph_query_detailed(GRAPH.into(), q.clone()).await,
            Err(Error::GraphOverload(
                relay_core::GraphOverloadReason::VisitedNodes
            ))
        ));
        q.limits.max_nodes = 100;
        q.limits.max_intermediate = 1;
        assert!(matches!(
            tenant.graph_query_detailed(GRAPH.into(), q.clone()).await,
            Err(Error::GraphOverload(
                relay_core::GraphOverloadReason::IntermediateItems
            ))
        ));
        q.limits.max_intermediate = 2048;
        q.limits.max_result_bytes = 256;
        assert!(matches!(
            tenant.graph_query_detailed(GRAPH.into(), q.clone()).await,
            Err(Error::GraphOverload(
                relay_core::GraphOverloadReason::ResultBytes
            ))
        ));
        q.limits.max_memory_bytes = 4096;
        assert!(matches!(
            tenant.graph_query(GRAPH.into(), q).await,
            Err(Error::Overloaded)
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn temporal_wildcard_adjacency_and_filtered_patterns_respect_one_snapshot() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        write(
            &t,
            vec![
                node("c", "Customer", json!({})),
                node("b", "Brand", json!({})),
                node("p", "Product", json!({"available":true})),
                link(
                    "pref",
                    "c",
                    "b",
                    "PREFERS",
                    fact("statement"),
                    json!({"confirmed":true}),
                ),
                edge("brand", "p", "b", "MADE_BY"),
            ],
        )
        .await;
        let GraphData::Edge { edge: Some(first) } =
            read(&t, GraphOperation::GetEdge { id: "pref".into() }).await
        else {
            panic!("expected edge")
        };
        let first_time = first.modified_at_ms.unwrap();
        let mut pref = step(Some("PREFERS"));
        pref.edge_properties.insert("confirmed".into(), json!(true));
        let mut product = step(Some("MADE_BY"));
        product.direction = Direction::Incoming;
        product.target.labels.push("Product".into());
        product
            .target
            .properties
            .insert("available".into(), json!(true));
        assert_eq!(
            paths(
                read(
                    &t,
                    GraphOperation::MatchPattern {
                        start: "c".into(),
                        steps: vec![pref.clone(), product.clone()],
                        limit: 3
                    }
                )
                .await
            )[0]
            .nodes,
            ["c", "b", "p"]
        );
        product
            .target
            .properties
            .insert("available".into(), json!("true"));
        assert!(
            paths(
                read(
                    &t,
                    GraphOperation::MatchPattern {
                        start: "c".into(),
                        steps: vec![pref, product],
                        limit: 3
                    }
                )
                .await
            )
            .is_empty()
        );
        write(&t, vec![edge("pref", "c", "p", "LIKES")]).await;
        let qry = request(GraphOperation::Neighbors {
            start: "c".into(),
            step: step(None),
            limit: 10,
        });
        let mut historic = qry.clone();
        historic.recorded_at = Some(first_time);
        let got = paths(t.graph_query(GRAPH.into(), historic).await.unwrap().data);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].nodes, ["c", "b"]);
        assert!(got[0].edges[0].superseded_at_ms.is_none());
        let got = paths(t.graph_query(GRAPH.into(), qry.clone()).await.unwrap().data);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].nodes, ["c", "p"]);
        let mut historical_wildcard = qry;
        historical_wildcard.recorded_at = got[0].edges[0].modified_at_ms;
        assert_eq!(
            paths(
                t.graph_query(GRAPH.into(), historical_wildcard)
                    .await
                    .unwrap()
                    .data
            )
            .len(),
            1
        );
        let mut expired = fact("expired");
        expired.valid_until = Some(10);
        write(
            &t,
            vec![ModelMutation::PutNode {
                node: Node {
                    id: "p".into(),
                    fact: expired,
                    properties: json!({}),
                },
                labels: vec!["Product".into()],
            }],
        )
        .await;
        let GraphData::Edge { edge } =
            read(&t, GraphOperation::GetEdge { id: "pref".into() }).await
        else {
            panic!("expected edge")
        };
        assert!(edge.is_none());
        db.close().await.unwrap();
    }
}

fn vector(id: &str, a: f32, b: f32, model: &str) -> ModelMutation {
    let mut values = vec![0.; 384];
    values[0] = a;
    values[1] = b;
    ModelMutation::UpsertVector(Embedding {
        id: id.into(),
        values,
        metadata: BTreeMap::from([
            ("model".into(), model.into()),
            ("model_version".into(), "v1".into()),
        ]),
    })
}
fn vector_query() -> GraphVectorQuery {
    let mut embedding = vec![0.; 384];
    embedding[0] = 1.;
    GraphVectorQuery {
        model: "products".into(),
        model_version: "v1".into(),
        embedding,
        distance: Distance::Cosine,
    }
}
fn product(id: &str, price: i64, embedding: &str) -> ModelMutation {
    node(
        id,
        "Product",
        json!({"price_minor":price,"currency":"USD","available":true,"embedding_id":embedding}),
    )
}

#[tokio::test]
async fn corrections_hard_constraints_and_vector_ranking_preserve_evidence_on_both_backends() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let mut inference = fact("old signal");
        inference.inferred = true;
        let mut expired = fact("expired");
        expired.valid_until = Some(9);
        write(
            &t,
            vec![
                vector("good", 0.4, 0.5, "products"),
                vector("perfect", 1., 0., "products"),
                vector("other", 1., 0., "different"),
                vector("zero", 0., 0., "products"),
                node("archived-model", "Product", json!({"embedding_id":"other"})),
                node("empty-vector", "Product", json!({"embedding_id":"zero"})),
                node("buyer", "Customer", json!({})),
                node("battery", "Feature", json!({})),
                node("curve", "Feature", json!({})),
                node("dock", "Product", json!({})),
                node("phones", "Category", json!({})),
                product("safe", 99, "good"),
                product("unsafe", 90, "perfect"),
                product("pricey", 101, "perfect"),
                product("guess", 80, "perfect"),
                link(
                    "old",
                    "buyer",
                    "curve",
                    "LIKES",
                    inference.clone(),
                    json!({}),
                ),
                edge("correction", "buyer", "curve", "DISLIKES"),
                edge("battery-pref", "buyer", "battery", "PREFERS"),
                edge("dock-owned", "buyer", "dock", "OWNS"),
                link("retired", "buyer", "phones", "AVOIDS", expired, json!({})),
            ],
        )
        .await;
        let mut rows = vec![];
        for p in ["safe", "unsafe", "pricey", "guess"] {
            rows.push(link(
                &format!("{p}-battery"),
                p,
                "battery",
                "HAS_FEATURE",
                if p == "guess" {
                    inference.clone()
                } else {
                    fact(p)
                },
                json!({"embedding_id":"good"}),
            ));
            rows.push(edge(&format!("{p}-dock"), p, "dock", "COMPATIBLE_WITH"));
            rows.push(edge(&format!("{p}-category"), p, "phones", "BELONGS_TO"));
        }
        rows.push(edge("excluded-feature", "unsafe", "curve", "HAS_FEATURE"));
        write(&t, rows).await;
        let candidates = GraphCandidates::Label {
            label: "Product".into(),
        };
        let coverage = t
            .graph_query(
                GRAPH.into(),
                request(GraphOperation::RankEntities {
                    candidates: GraphCandidates::Ids {
                        ids: ["safe", "dock", "archived-model", "empty-vector"]
                            .map(String::from)
                            .to_vec(),
                    },
                    filter: NodeFilter::default(),
                    vector: vector_query(),
                    limit: 4,
                }),
            )
            .await
            .unwrap()
            .work
            .vector_coverage
            .unwrap();
        assert_eq!(
            (
                coverage.candidates,
                coverage.scored,
                coverage.missing_reference,
                coverage.different_model,
                coverage.zero_cosine_norm
            ),
            (4, 1, 1, 1, 1)
        );
        let GraphData::Ranked { hits } = read(
            &t,
            GraphOperation::RankEntities {
                candidates: candidates.clone(),
                filter: NodeFilter::default(),
                vector: vector_query(),
                limit: 3,
            },
        )
        .await
        else {
            panic!("expected ranking")
        };
        assert_eq!(
            hits.iter()
                .map(|h| h.node.node.id.as_str())
                .collect::<Vec<_>>(),
            ["guess", "pricey", "unsafe"]
        );
        let constraints = ProductConstraints {
            max_price_minor: Some(100),
            currency: Some("USD".into()),
            require_available: true,
            category: Some("phones".into()),
            required_features: vec!["battery".into()],
            excluded_features: vec![],
            compatible_with: vec!["dock".into()],
        };
        let context = GraphOperation::ProductContext {
            customer: "buyer".into(),
            candidates,
            policy: PreferencePolicy::default(),
            constraints: constraints.clone(),
            ranking: Some(vector_query()),
            voice_fence: None,
            limit: 4,
        };
        let GraphData::Context {
            preferences,
            products,
            ..
        } = read(&t, context).await
        else {
            panic!("expected context")
        };
        assert_eq!(products.len(), 1);
        let p = &products[0];
        assert_eq!(p.product.node.id, "safe");
        assert_eq!(p.matched_preference_ids, ["battery-pref"]);
        assert_eq!(p.vector.as_ref().unwrap().vector_id, "good");
        assert!(p.relationships.iter().any(|e| e.edge.id == "safe-dock"));
        let prefs = preferences
            .iter()
            .map(|e| e.edge.id.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            prefs,
            BTreeSet::from(["correction", "battery-pref", "dock-owned"])
        );
        let GraphData::RankedEdges { hits } = read(
            &t,
            GraphOperation::RankEdges {
                ids: vec![
                    "safe-battery".into(),
                    "safe-battery".into(),
                    "missing".into(),
                ],
                vector: vector_query(),
                limit: 3,
            },
        )
        .await
        else {
            panic!("expected edge ranking")
        };
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].vector.vector_id, "good");
        let GraphData::Expansions { expansions } = read(
            &t,
            GraphOperation::VectorExpand {
                candidates: GraphCandidates::Ids {
                    ids: vec!["safe".into(), "unsafe".into()],
                },
                vector: vector_query(),
                top_k: 1,
                step: step(Some("HAS_FEATURE")),
                limit: 8,
            },
        )
        .await
        else {
            panic!("expected expansions")
        };
        assert_eq!(expansions[0].origin.node.node.id, "unsafe");
        assert_eq!(expansions[0].paths.len(), 2);
        // Recording order across separate corrections applies only to the same target.
        write(
            &t,
            vec![link(
                "new-signal",
                "buyer",
                "curve",
                "LIKES",
                inference,
                json!({}),
            )],
        )
        .await;
        for (order, expected) in [
            (ConflictOrder::ExplicitFirst, "correction"),
            (ConflictOrder::LatestFirst, "new-signal"),
        ] {
            let GraphData::Preferences { relationships } = read(
                &t,
                GraphOperation::CurrentPreferences {
                    customer: "buyer".into(),
                    policy: PreferencePolicy {
                        include_inferred: true,
                        order,
                    },
                },
            )
            .await
            else {
                panic!("expected preferences")
            };
            assert_eq!(
                relationships
                    .iter()
                    .find(|e| e.edge.to == "curve")
                    .unwrap()
                    .edge
                    .id,
                expected
            );
            assert!(relationships.iter().any(|e| e.edge.id == "battery-pref"));
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn duplicate_suggestions_never_merge_or_cross_scope_and_external_ids_are_exact() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        write(
            &t,
            vec![
                node("a", "Brand", json!({"display":"North   Star"})),
                node("b", "Brand", json!({"display":" north STAR "})),
                ModelMutation::BindAlias {
                    namespace: "sku".into(),
                    identifier: "Ab9".into(),
                    node_id: "a".into(),
                    evidence: "public catalogue".into(),
                },
            ],
        )
        .await;
        let op = GraphOperation::DetectDuplicates {
            candidates: GraphCandidates::Label {
                label: "Brand".into(),
            },
            property: "display".into(),
            spelling: "North Star".into(),
            limit: 10,
        };
        let GraphData::Nodes { nodes } = read(&t, op.clone()).await else {
            panic!("expected nodes")
        };
        assert_eq!(
            nodes.iter().map(|n| &*n.node.id).collect::<Vec<_>>(),
            ["a", "b"]
        );
        for (id, present) in [("Ab9", true), ("ab9", false)] {
            let GraphData::Node { node } = read(
                &t,
                GraphOperation::Resolve {
                    namespace: "sku".into(),
                    identifier: id.into(),
                },
            )
            .await
            else {
                panic!("expected node")
            };
            assert_eq!(node.is_some(), present);
        }
        write(
            &t,
            vec![ModelMutation::MergeEntity {
                source: "a".into(),
                target: "b".into(),
                evidence: "review-7".into(),
            }],
        )
        .await;
        let details = GraphOperation::ResolveEvidence {
            namespace: "sku".into(),
            identifier: "Ab9".into(),
        };
        let GraphData::Resolution {
            binding: Some(binding),
        } = read(&t, details.clone()).await
        else {
            panic!("expected auditable resolution")
        };
        assert_eq!(
            (binding.source_id.as_str(), binding.canonical_id.as_str()),
            ("a", "b")
        );
        assert_eq!(binding.alias_evidence.as_deref(), Some("public catalogue"));
        assert_eq!(binding.merge_evidence.as_deref(), Some("review-7"));
        let (_, other) = db.provision_tenant("other".into()).await.unwrap();
        let other = db.authenticate(&other).await.unwrap();
        let GraphData::Nodes { nodes } = read(&other, op).await else {
            panic!("expected nodes")
        };
        assert!(nodes.is_empty());
        assert!(matches!(
            read(&other, details).await,
            GraphData::Resolution { binding: None }
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn simultaneous_updates_and_reads_never_mix_revisions_or_timestamps() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let put_pair = |revision: i64| {
            vec![
                node("left", "Pair", json!({"state":revision})),
                node("right", "Pair", json!({"state":revision})),
            ]
        };
        write(&t, put_pair(0)).await;
        let writer = async {
            for iteration in 1..32 {
                write(&t, put_pair(iteration)).await;
            }
        };
        let reader = async {
            for _ in 0..48 {
                let GraphData::Nodes { nodes } = read(
                    &t,
                    GraphOperation::FindNodes {
                        candidates: GraphCandidates::Label {
                            label: "Pair".into(),
                        },
                        filter: NodeFilter::default(),
                        limit: 2,
                    },
                )
                .await
                else {
                    panic!("expected pair")
                };
                assert_eq!(nodes.len(), 2);
                assert_eq!(nodes[0].node.properties, nodes[1].node.properties);
                assert_eq!(nodes[0].modified_at_ms, nodes[1].modified_at_ms);
            }
        };
        tokio::join!(writer, reader);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn high_degree_neighbors_observe_atomic_edge_replacements_and_deletion() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let mut nodes = vec![node("hub", "Hub", json!({}))];
        nodes.extend((0..64).map(|i| node(&format!("n{i:02}"), "Part", json!({}))));
        write(&t, nodes).await;
        write(
            &t,
            (0..64)
                .map(|i| edge(&format!("base{i:02}"), "hub", &format!("n{i:02}"), "LINK"))
                .collect(),
        )
        .await;
        let replacement = |revision: usize| {
            let n = revision % 2 * 2;
            vec![
                link(
                    "pivot-a",
                    "hub",
                    &format!("n{n:02}"),
                    "PIVOT",
                    fact("a"),
                    json!({"revision": revision}),
                ),
                link(
                    "pivot-b",
                    "hub",
                    &format!("n{:02}", n + 1),
                    "PIVOT",
                    fact("b"),
                    json!({"revision": revision}),
                ),
            ]
        };
        write(&t, replacement(0)).await;
        let operation = |limit| GraphOperation::Neighbors {
            start: "hub".into(),
            step: step(None),
            limit,
        };
        let mut bounded = request(operation(17));
        bounded.limits.max_edges = 16;
        assert!(matches!(
            t.graph_query(GRAPH.into(), bounded).await,
            Err(Error::Overloaded)
        ));

        let writer = async {
            for revision in 1..=24 {
                write(&t, replacement(revision)).await;
            }
            write(
                &t,
                vec![
                    ModelMutation::DeleteEdge("pivot-a".into()),
                    ModelMutation::DeleteEdge("pivot-b".into()),
                ],
            )
            .await;
        };
        let reader = async {
            for _ in 0..32 {
                let neighbors = paths(read(&t, operation(72)).await);
                let pivots: Vec<_> = neighbors
                    .iter()
                    .filter_map(|path| {
                        let edge = &path.edges[0];
                        (edge.edge.relationship == "PIVOT").then_some(edge)
                    })
                    .collect();
                assert_eq!(neighbors.len() - pivots.len(), 64);
                if let [left, right] = pivots.as_slice() {
                    assert_ne!(left.edge.to, right.edge.to);
                    assert_eq!(left.properties, right.properties);
                    let revision = left.properties["revision"].as_u64().unwrap();
                    let first = revision % 2 * 2;
                    let expected = [format!("n{first:02}"), format!("n{:02}", first + 1)];
                    assert!(expected.contains(&left.edge.to) && expected.contains(&right.edge.to));
                } else {
                    assert!(pivots.is_empty(), "edge batch was partly visible");
                }
            }
        };
        tokio::join!(writer, reader);
        assert_eq!(paths(read(&t, operation(72)).await).len(), 64);
        let (_, outsider_key) = db.provision_tenant("other".into()).await.unwrap();
        let outsider = db.authenticate(&outsider_key).await.unwrap();
        assert!(matches!(
            read(
                &outsider,
                GraphOperation::GetEdge {
                    id: "base00".into()
                }
            )
            .await,
            GraphData::Edge { edge: None }
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn pagination_exact_work_limits_and_late_exclusions_on_both_backends() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let mut nodes = vec![
            node("buyer", "Customer", json!({})),
            node("item", "Product", json!({})),
        ];
        let mut links = vec![];
        for n in 0..33 {
            let id = format!("feature{n:02}");
            nodes.push(node(&id, "Feature", json!({"rank":n})));
            links.push(link(
                &format!("edge{n:02}"),
                "item",
                &id,
                "HAS_FEATURE",
                fact(&id),
                json!({"match":n==32}),
            ));
        }
        for batch in nodes.chunks(8).chain(links.chunks(8)) {
            write(&t, batch.to_vec()).await;
        }
        let mut q = request(GraphOperation::Neighbors {
            start: "item".into(),
            step: step(Some("HAS_FEATURE")),
            limit: 16,
        });
        q.limits.max_edges = 16;
        assert_eq!(
            paths(t.graph_query(GRAPH.into(), q.clone()).await.unwrap().data).len(),
            16
        );
        if let GraphOperation::Neighbors { limit, .. } = &mut q.operation {
            *limit = 17;
        }
        assert!(matches!(
            t.graph_query(GRAPH.into(), q).await,
            Err(Error::Overloaded)
        ));
        let mut tail_step = step(Some("HAS_FEATURE"));
        tail_step
            .edge_properties
            .insert("match".into(), json!(true));
        let result = paths(
            read(
                &t,
                GraphOperation::Neighbors {
                    start: "item".into(),
                    step: tail_step,
                    limit: 1,
                },
            )
            .await,
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].edges[0].edge.id, "edge32");
        let mut q = request(GraphOperation::ProductContext {
            customer: "buyer".into(),
            candidates: GraphCandidates::Ids {
                ids: vec!["item".into()],
            },
            constraints: ProductConstraints {
                excluded_features: vec!["feature32".into()],
                ..Default::default()
            },
            policy: Default::default(),
            ranking: None,
            voice_fence: None,
            limit: 1,
        });
        let GraphData::Context { products, .. } =
            t.graph_query(GRAPH.into(), q.clone()).await.unwrap().data
        else {
            panic!("expected context")
        };
        assert!(products.is_empty());
        q.limits.max_edges = 32;
        assert!(matches!(
            t.graph_query(GRAPH.into(), q).await,
            Err(Error::Overloaded)
        ));
        // A single constrained scalar lookup can page beyond 16 candidates under the same snapshot.
        let GraphData::Nodes { nodes } = read(
            &t,
            GraphOperation::FindNodes {
                candidates: GraphCandidates::Label {
                    label: "Feature".into(),
                },
                filter: NodeFilter {
                    labels: vec![],
                    properties: BTreeMap::from([("rank".into(), json!(32))]),
                },
                limit: 1,
            },
        )
        .await
        else {
            panic!("expected nodes")
        };
        assert_eq!(nodes[0].node.id, "feature32");
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn decode_budget_checks_large_nested_documents_before_returning_any_result() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        write(
            &t,
            vec![node(
                "nested",
                "Test",
                json!({"payload": vec![json!({"v":1}); 256]}),
            )],
        )
        .await;
        let mut q = request(GraphOperation::GetNode {
            id: "nested".into(),
        });
        q.limits.max_memory_bytes = 8192;
        q.limits.max_result_bytes = 4096;
        assert!(matches!(
            t.graph_query(GRAPH.into(), q.clone()).await,
            Err(Error::Overloaded)
        ));
        q.limits = GraphLimits::default();
        assert!(matches!(
            t.graph_query(GRAPH.into(), q).await.unwrap().data,
            GraphData::Node { node: Some(_) }
        ));
        db.close().await.unwrap();
    }
}

fn timeline(data: GraphData) -> (Vec<GraphHistoryEntry>, Option<i64>, bool) {
    let GraphData::History {
        entries,
        next_before_recorded_at,
        history_truncated,
        creation_time_unknown,
    } = data
    else {
        panic!("expected history")
    };
    assert!(!creation_time_unknown);
    (entries, next_before_recorded_at, history_truncated)
}
fn history_edge(entry: &GraphHistoryEntry) -> &GraphEdgeRecord {
    let HistoricalRecord::Edge(record) = &entry.record else {
        panic!("expected edge history")
    };
    record
}

#[tokio::test]
async fn per_id_timelines_page_clamp_knowledge_and_report_validity_on_both_backends() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let mut old = fact("old");
        old.valid_until = Some(10);
        write(
            &t,
            vec![
                node("buyer", "Customer", json!({})),
                node("a", "Brand", json!({})),
                node("b", "Brand", json!({})),
                link("claim", "buyer", "a", "PREFERS", old, json!({})),
            ],
        )
        .await;
        let mut future = fact("future");
        future.valid_from = 11;
        write(
            &t,
            vec![link("claim", "buyer", "b", "AVOIDS", future, json!({}))],
        )
        .await;
        write(
            &t,
            vec![link("claim", "buyer", "a", "LIKES", fact("now"), json!({}))],
        )
        .await;
        let op = |limit, before_recorded_at| GraphOperation::EdgeHistory {
            id: "claim".into(),
            before_recorded_at,
            limit,
        };
        let (all, next, truncated) = timeline(read(&t, op(10, None)).await);
        assert!(!truncated);
        assert_eq!(next, None);
        assert_eq!(
            all.iter().map(|e| e.validity).collect::<Vec<_>>(),
            [
                FactValidity::Current,
                FactValidity::Future,
                FactValidity::Expired
            ]
        );
        let records = all.iter().map(history_edge).collect::<Vec<_>>();
        assert_eq!(
            records
                .iter()
                .map(|r| r.edge.fact.evidence.as_str())
                .collect::<Vec<_>>(),
            ["catalogue:now", "catalogue:future", "catalogue:old"]
        );
        let (t3, t2, t1) = (
            records[0].modified_at_ms.unwrap(),
            records[1].modified_at_ms.unwrap(),
            records[2].modified_at_ms.unwrap(),
        );
        assert!(t1 < t2 && t2 < t3);
        assert_eq!(
            records
                .iter()
                .map(|r| r.superseded_at_ms)
                .collect::<Vec<_>>(),
            [None, Some(t3), Some(t2)]
        );
        let (first, cursor, _) = timeline(read(&t, op(2, None)).await);
        assert_eq!(first.len(), 2);
        assert_eq!(cursor, Some(t2));
        let (last, end, _) = timeline(read(&t, op(2, cursor)).await);
        assert_eq!(end, None);
        assert_eq!(history_edge(&last[0]).modified_at_ms, Some(t1));
        let mut known = request(op(4, None));
        known.recorded_at = Some(t2);
        let (asof, _, _) = timeline(
            t.graph_query(GRAPH.into(), known.clone())
                .await
                .unwrap()
                .data,
        );
        assert_eq!(asof.len(), 2);
        assert_eq!(history_edge(&asof[0]).edge.to, "b");
        assert_eq!(history_edge(&asof[0]).superseded_at_ms, None);
        assert_eq!(history_edge(&asof[1]).superseded_at_ms, Some(t2));
        known.recorded_at = Some(t1 - 1);
        assert!(
            timeline(
                t.graph_query(GRAPH.into(), known.clone())
                    .await
                    .unwrap()
                    .data
            )
            .0
            .is_empty()
        );
        known.recorded_at = None;
        known.limits.max_edges = 1;
        assert!(matches!(
            t.graph_query(GRAPH.into(), known.clone()).await,
            Err(Error::Overloaded)
        ));
        known.limits.max_edges = 5;
        known.limits.max_nodes = 1;
        assert!(matches!(
            t.graph_query(GRAPH.into(), known).await,
            Err(Error::Overloaded)
        ));
        let (_, other) = db.provision_tenant("other".into()).await.unwrap();
        let other = db.authenticate(&other).await.unwrap();
        assert!(timeline(read(&other, op(4, None)).await).0.is_empty());
        write(&t, vec![ModelMutation::DeleteEdge("claim".into())]).await;
        assert!(timeline(read(&t, op(4, None)).await).0.is_empty());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn retained_node_timeline_marks_eviction_and_never_fills_missing_time_with_current_data() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let target = |n: i64| node("customer", "Customer", json!({"revision":n}));
        write(&t, vec![target(0)]).await;
        let op = |before_recorded_at| GraphOperation::NodeHistory {
            id: "customer".into(),
            before_recorded_at,
            limit: 100,
        };
        let (initial, ..) = timeline(read(&t, op(None)).await);
        let HistoricalRecord::Node(n) = &initial[0].record else {
            panic!("expected node")
        };
        let first = n.modified_at_ms.unwrap();
        for n in 1..=19 {
            write(&t, vec![target(n)]).await;
        }
        let (revisions, cursor, truncated) = timeline(read(&t, op(None)).await);
        assert!(truncated);
        assert_eq!(cursor, None);
        assert_eq!(revisions.len(), 17);
        let mut oldest = 0;
        for (offset, revision) in revisions.iter().enumerate() {
            let HistoricalRecord::Node(n) = &revision.record else {
                panic!("expected node")
            };
            assert_eq!(n.node.properties["revision"], 19 - offset);
            oldest = n.modified_at_ms.unwrap();
        }
        let (older, _, pruned) = timeline(read(&t, op(Some(oldest))).await);
        assert!(older.is_empty());
        assert!(pruned);
        let mut q = request(op(None));
        q.recorded_at = Some(first);
        assert!(matches!(
            t.graph_query(GRAPH.into(), q.clone()).await,
            Err(Error::ResyncRequired)
        ));
        q.recorded_at = Some(first - 1);
        let (none, _, pruned) = timeline(t.graph_query(GRAPH.into(), q).await.unwrap().data);
        assert!(none.is_empty());
        assert!(!pruned);
        db.close().await.unwrap();
    }
}

fn identity_audit(data: GraphData) -> (Vec<IdentityAuditEntry>, bool, bool) {
    let GraphData::IdentityAudit {
        entries,
        has_more,
        history_truncated,
    } = data
    else {
        panic!("expected identity audit")
    };
    (entries, has_more, history_truncated)
}
fn audit(id: &str, limit: usize) -> GraphOperation {
    GraphOperation::IdentityAudit {
        id: id.into(),
        limit,
    }
}
fn merge(source: &str, target: &str) -> ModelMutation {
    ModelMutation::MergeEntity {
        source: source.into(),
        target: target.into(),
        evidence: format!("review:{source}"),
    }
}

#[tokio::test]
async fn identity_review_evidence_survives_undo_and_subject_erasure_reaches_both_indexes() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        write(
            &t,
            vec![
                node("a", "Brand", json!({})),
                node("b", "Brand", json!({})),
                ModelMutation::BindAlias {
                    namespace: "sku".into(),
                    identifier: "B-1".into(),
                    node_id: "a".into(),
                    evidence: "source-catalogue".into(),
                },
            ],
        )
        .await;
        let (first, _, _) = identity_audit(read(&t, audit("a", 16)).await);
        let first_ms = first[0].recorded_at_ms;
        write(&t, vec![merge("a", "b")]).await;
        let undo = vec![
            ModelMutation::UnmergeEntity("a".into()),
            ModelMutation::DeleteAlias {
                namespace: "sku".into(),
                identifier: "B-1".into(),
            },
        ];
        for _ in 0..2 {
            t.model_transact(GRAPH.into(), undo.clone(), Some("identity-undo".into()))
                .await
                .unwrap();
        }
        let entries = identity_audit(read(&t, audit("a", 16)).await).0;
        use IdentityAuditAction::*;
        assert_eq!(
            entries.iter().map(|e| e.action).collect::<Vec<_>>(),
            [DeleteAlias, UnmergeEntity, MergeEntity, BindAlias]
        );
        assert_eq!(
            entries
                .iter()
                .map(|e| e.binding_evidence.as_str())
                .collect::<Vec<_>>(),
            [
                "source-catalogue",
                "review:a",
                "review:a",
                "source-catalogue"
            ]
        );
        assert_eq!(entries[0].identifier.as_deref(), Some("B-1"));
        assert_eq!(entries[0].namespace.as_deref(), Some("sku"));
        let affected = identity_audit(read(&t, audit("b", 16)).await).0;
        assert_eq!(affected, entries[1..3]);
        assert!(identity_audit(read(&t, audit("a", 1)).await).1);
        let mut cutoff = request(audit("a", 16));
        cutoff.recorded_at = Some(first_ms);
        let at = t.graph_query(GRAPH.into(), cutoff).await.unwrap();
        assert_eq!(at.work.intermediate_items, 1);
        assert_eq!(identity_audit(at.data).0, first);
        assert!(
            t.model_transact(
                GRAPH.into(),
                vec![merge("a", "b"), edge("bad", "b", "absent", "RELATED")],
                None
            )
            .await
            .is_err()
        );
        assert_eq!(identity_audit(read(&t, audit("a", 16)).await).0, entries);
        let (_, other) = db.provision_tenant("other".into()).await.unwrap();
        let ot = db.authenticate(&other).await.unwrap();
        assert!(identity_audit(read(&ot, audit("a", 16)).await).0.is_empty());
        write(&t, vec![ModelMutation::DeleteNode("b".into())]).await;
        assert!(identity_audit(read(&t, audit("b", 16)).await).0.is_empty());
        let remaining = identity_audit(read(&t, audit("a", 16)).await).0;
        assert_eq!(
            remaining.iter().map(|e| e.action).collect::<Vec<_>>(),
            [DeleteAlias, BindAlias]
        );
        write(
            &t,
            vec![
                ModelMutation::DeleteNode("a".into()),
                node("a", "Replacement", json!({})),
            ],
        )
        .await;
        assert!(identity_audit(read(&t, audit("a", 16)).await).0.is_empty());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn audit_retention_is_bounded_for_either_subject_and_reports_prior_eviction() {
    for native in [false, true] {
        let (_dir, db, key) = database(native).await;
        let t = db.authenticate(&key).await.unwrap();
        let mut nodes = vec![node("shared", "Brand", json!({}))];
        nodes.extend((0..9).map(|n| node(&format!("s{n}"), "Candidate", json!({}))));
        write(&t, nodes).await;
        for n in 0..9 {
            let s = format!("s{n}");
            write(
                &t,
                vec![merge(&s, "shared"), ModelMutation::UnmergeEntity(s)],
            )
            .await;
        }
        let (entries, more, pruned) = identity_audit(read(&t, audit("shared", 100)).await);
        assert_eq!(entries.len(), 16);
        assert!(pruned);
        assert!(!more);
        let (old, _, pruned) = identity_audit(read(&t, audit("s0", 16)).await);
        assert!(old.is_empty());
        assert!(pruned);
        write(&t, vec![ModelMutation::DeleteNode("s1".into())]).await;
        let active = identity_audit(read(&t, audit("shared", 100)).await).0;
        assert_eq!(active.len(), 14);
        assert!(active.iter().all(|e| e.subject_id != "s1"));
        write(&t, vec![ModelMutation::DeleteNode("shared".into())]).await;
        assert!(identity_audit(read(&t, audit("s8", 16)).await).0.is_empty());
        db.close().await.unwrap();
    }
}
