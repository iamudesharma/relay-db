use super::*;

const PRODUCTS: [&str; 6] = [
    "a-curved",
    "b-expensive",
    "c-empty",
    "d-compatible",
    "e-battery",
    "f-compact",
];

pub(super) async fn seed(t: &Tenant<'_>) -> Result<()> {
    let mut nodes = vec![
        node("buyer", "Customer", json!({})),
        node("plain", "Customer", json!({})),
        node("battery", "Feature", json!({})),
        node("curved", "Feature", json!({})),
        node("dock", "ProductAccessory", json!({})),
        node("maker", "Brand", json!({"name":"Orion"})),
        node("alt-maker", "Brand", json!({"name":"Orion"})),
    ];
    for (i, id) in PRODUCTS.iter().enumerate() {
        let vector_id = format!("embedding-{id}");
        nodes.push(vector(&vector_id, 1., i as f32 / 10.));
        nodes.push(node(
            id,
            "Product",
            json!({"price_minor":if i==1{9000}else{(i as i64+1)*500},
            "available":i!=2,"currency":"USD","embedding_id":vector_id}),
        ));
    }
    commit(t, nodes, Some("products".into())).await?;
    let mut facts = vec![];
    for (i, id) in PRODUCTS.iter().enumerate() {
        facts.push(ModelMutation::CreateEdge(edge(
            &format!("brand-{i}"),
            id,
            "MADE_BY",
            if i == 5 { "alt-maker" } else { "maker" },
        )));
        if i <= 4 {
            facts.push(ModelMutation::CreateEdge(edge(
                &format!("power-{i}"),
                id,
                "HAS_FEATURE",
                "battery",
            )));
        }
        if i == 0 {
            facts.push(ModelMutation::CreateEdge(edge(
                "curve",
                id,
                "HAS_FEATURE",
                "curved",
            )));
        }
        if matches!(i, 0 | 1 | 2 | 3 | 5) {
            facts.push(ModelMutation::CreateEdge(edge(
                &format!("fits-{i}"),
                id,
                "COMPATIBLE_WITH",
                "dock",
            )));
        }
    }
    let mut old = edge("prior-like", "buyer", "LIKES", "curved");
    old.fact.inferred = true;
    let mut correction = edge("correction", "buyer", "DISLIKES", "curved");
    correction.fact.valid_from = 10;
    let mut expired = edge("former-brand", "buyer", "AVOIDS", "maker");
    expired.fact.valid_until = Some(5);
    facts.extend(
        [
            old,
            correction,
            expired,
            edge("battery-pref", "buyer", "PREFERS", "battery"),
            edge("owns-dock", "buyer", "OWNS", "dock"),
        ]
        .map(ModelMutation::CreateEdge),
    );
    facts.push(ModelMutation::BindAlias {
        namespace: "sku".into(),
        identifier: "P-500".into(),
        node_id: "e-battery".into(),
        evidence: "manufacturer-feed".into(),
    });
    commit(t, facts, Some("catalog-relationships".into())).await
}
fn candidates(ids: &[&str]) -> GraphCandidates {
    GraphCandidates::Ids {
        ids: ids.iter().map(|v| (*v).into()).collect(),
    }
}
struct Case<'a> {
    name: &'a str,
    customer: &'a str,
    at: i64,
    constraints: ProductConstraints,
    relevant: &'a [&'a str],
    forbidden: &'a [&'a str],
    stale: &'a [&'a str],
}
fn case<'a>(
    name: &'a str,
    customer: &'a str,
    at: i64,
    relevant: &'a [&'a str],
    forbidden: &'a [&'a str],
) -> Case<'a> {
    Case {
        name,
        customer,
        at,
        constraints: ProductConstraints::default(),
        relevant,
        forbidden,
        stale: &[],
    }
}

pub(super) async fn run(t: &Tenant<'_>) -> Result<()> {
    seed(t).await?;
    let mut preferences = Times::default();
    for iteration in 0..=128 {
        let start = Instant::now();
        let result = read(
            t,
            GraphOperation::CurrentPreferences {
                customer: "buyer".into(),
                policy: PreferencePolicy::default(),
            },
            20,
        )
        .await?;
        if iteration > 0 {
            preferences.add(start);
        }
        let GraphData::Preferences { relationships } = result.data else {
            return Err(Error::Invalid("missing preferences"));
        };
        let mut facts: Vec<_> = relationships
            .iter()
            .map(|row| row.edge.id.as_str())
            .collect();
        facts.sort_unstable();
        if facts != ["battery-pref", "correction", "owns-dock"] {
            return Err(Error::Invalid(
                "current preferences differ from labeled facts",
            ));
        }
    }
    preferences.emit("current_preferences", 128);
    let commerce = ProductConstraints {
        require_available: true,
        currency: Some("USD".into()),
        max_price_minor: Some(3500),
        ..Default::default()
    };
    let mut corrected = case(
        "explicit-correction-and-budget",
        "buyer",
        20,
        &["d-compatible", "e-battery"],
        &["a-curved", "b-expensive", "c-empty"],
    );
    corrected.constraints = commerce.clone();
    corrected.stale = &["a-curved"];
    let mut docking = case(
        "required-dock-and-exclusion",
        "buyer",
        20,
        &["d-compatible", "f-compact"],
        &["a-curved", "b-expensive", "c-empty", "e-battery"],
    );
    docking.constraints = ProductConstraints {
        compatible_with: vec!["dock".into()],
        ..commerce.clone()
    };
    docking.stale = &["a-curved"];
    let mut former = case(
        "as-of-before-brand-avoidance-expired",
        "buyer",
        2,
        &["f-compact"],
        &[
            "a-curved",
            "b-expensive",
            "c-empty",
            "d-compatible",
            "e-battery",
        ],
    );
    former.constraints = commerce.clone();
    let mut availability = case(
        "price-and-stock",
        "plain",
        20,
        &["a-curved", "d-compatible"],
        &["b-expensive", "c-empty", "e-battery", "f-compact"],
    );
    availability.constraints = ProductConstraints {
        max_price_minor: Some(2000),
        ..commerce.clone()
    };
    let mut features = case(
        "battery-without-curved-display",
        "plain",
        20,
        &["d-compatible", "e-battery"],
        &["a-curved", "b-expensive", "c-empty", "f-compact"],
    );
    features.constraints = ProductConstraints {
        required_features: vec!["battery".into()],
        excluded_features: vec!["curved".into()],
        ..commerce
    };
    let mut compact = case(
        "compact-intent-among-eligible-products",
        "plain",
        20,
        &["f-compact", "e-battery"],
        &["a-curved", "b-expensive", "c-empty"],
    );
    compact.constraints = ProductConstraints {
        excluded_features: vec!["curved".into()],
        require_available: true,
        max_price_minor: Some(3500),
        currency: Some("USD".into()),
        ..Default::default()
    };
    for c in [corrected, docking, former, availability, features, compact] {
        let mut intent = semantic();
        if c.name == "compact-intent-among-eligible-products" {
            intent.embedding[0] = 0.;
            intent.embedding[1] = 1.;
        }
        for mode in ["vector", "structured", "graph", "hybrid"] {
            let mut timer = Times::default();
            let mut ids = vec![];
            let mut evidence = vec![];
            let mut facts = BTreeMap::new();
            for i in 0..=16 {
                ids.clear();
                evidence.clear();
                facts.clear();
                let op = match mode {
                    "vector" => GraphOperation::RankEntities {
                        candidates: candidates(&PRODUCTS),
                        filter: Default::default(),
                        vector: intent.clone(),
                        limit: 2,
                    },
                    "structured" => GraphOperation::FindNodes {
                        candidates: candidates(&PRODUCTS),
                        filter: Default::default(),
                        limit: PRODUCTS.len(),
                    },
                    _ => GraphOperation::ProductContext {
                        customer: c.customer.into(),
                        candidates: candidates(&PRODUCTS),
                        constraints: c.constraints.clone(),
                        policy: PreferencePolicy {
                            include_inferred: true,
                            ..Default::default()
                        },
                        ranking: (mode == "hybrid").then(|| intent.clone()),
                        voice_fence: None,
                        limit: 2,
                    },
                };
                let start = Instant::now();
                let result = read(t, op, c.at).await?;
                match result.data {
                    GraphData::Ranked { hits } => {
                        ids.extend(hits.into_iter().map(|h| h.node.node.id))
                    }
                    GraphData::Nodes { nodes } => {
                        for n in nodes {
                            let p = &n.node.properties;
                            if (!c.constraints.require_available || p["available"] == true)
                                && c.constraints
                                    .currency
                                    .as_ref()
                                    .is_none_or(|cur| p["currency"].as_str() == Some(cur.as_str()))
                                && c.constraints.max_price_minor.is_none_or(|cap| {
                                    p["price_minor"].as_i64().is_some_and(|v| v <= cap)
                                })
                            {
                                ids.push(n.node.id);
                            }
                        }
                        ids.sort();
                        ids.truncate(2);
                    }
                    GraphData::Context {
                        products,
                        preferences,
                        ..
                    } => {
                        let mut record_fact = |e: &GraphEdgeRecord| {
                            let invalid = e.edge.fact.valid_from > c.at
                                || e.edge.fact.valid_until.is_some_and(|end| end <= c.at)
                                || (c.at >= 10 && e.edge.id == "prior-like");
                            facts.insert(e.edge.id.clone(), invalid);
                        };
                        preferences.iter().for_each(&mut record_fact);
                        for p in products {
                            p.relationships.iter().for_each(&mut record_fact);
                            if !p.relationships.is_empty()
                                && p.relationships
                                    .iter()
                                    .all(|e| !e.edge.fact.evidence.is_empty())
                            {
                                evidence.push(p.product.node.id.clone());
                            }
                            ids.push(p.product.node.id);
                        }
                    }
                    _ => return Err(Error::Invalid("unexpected recommendation response")),
                }
                if i > 0 {
                    timer.add(start);
                }
            }
            timer.emit(&format!("{}/{mode}", c.name), 16);
            println!(
                "{}",
                json!({"type":"quality","case":c.name,"method":mode,"k":2,"labels_relevant":c.relevant,
                "labels_forbidden":c.forbidden,"labels_stale":c.stale,"ranked_ids":ids,"graph_evidence_ids":evidence,"returned_fact_ids":facts.keys().collect::<Vec<_>>(),
                "returned_stale_fact_ids":facts.iter().filter(|(_,invalid)|**invalid).map(|(id,_)|id).collect::<Vec<_>>(),"valid_at":c.at})
            );
        }
    }
    let exact = read(
        t,
        GraphOperation::Resolve {
            namespace: "sku".into(),
            identifier: "P-500".into(),
        },
        20,
    )
    .await?;
    let duplicate = read(
        t,
        GraphOperation::FindNodes {
            candidates: GraphCandidates::Property {
                name: "name".into(),
                value: json!("Orion"),
            },
            filter: Default::default(),
            limit: 8,
        },
        20,
    )
    .await?;
    let GraphData::Node {
        node: Some(product),
    } = exact.data
    else {
        return Err(Error::Invalid("missing SKU"));
    };
    let GraphData::Nodes { nodes: duplicates } = duplicate.data else {
        return Err(Error::Invalid("missing duplicate candidates"));
    };
    assert_eq!(product.node.id, "e-battery");
    assert_eq!(duplicates.len(), 2);
    println!(
        "{}",
        json!({"type":"identity","exact_product":product.node.id,"ambiguous_name_ids":duplicates.into_iter().map(|n|n.node.id).collect::<Vec<_>>() })
    );
    Ok(())
}
