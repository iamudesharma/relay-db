use super::*;
use crate::{Edge, Fact, ModelMutation, Node};
use serde_json::{Value, json};

tokio::task_local! {
    static CONFIRMATION: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

pub(super) async fn pause_before_confirmation() {
    if let Ok((ready, resume)) = CONFIRMATION.try_with(Clone::clone) {
        ready.notify_one();
        resume.notified().await;
    }
}

fn backends() -> impl Iterator<Item = bool> {
    [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
}

async fn fixture(native: bool) -> (tempfile::TempDir, Database, String) {
    let dir = tempfile::tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.native_storage = native;
    let db = Database::open(options).await.unwrap();
    let (_, credential) = db.provision_tenant("shop".into()).await.unwrap();
    (dir, db, credential)
}

fn fact(id: &str, from: i64, until: Option<i64>) -> Fact {
    Fact {
        evidence: format!("catalog:{id}"),
        inferred: false,
        valid_from: from,
        valid_until: until,
    }
}

fn node(id: &str) -> ModelMutation {
    ModelMutation::PutNode {
        node: Node {
            id: id.into(),
            fact: fact(id, 1, None),
            properties: json!({}),
        },
        labels: vec!["Fixture".into()],
    }
}

fn link(id: &str, memory: &str, version: u64, from: i64, until: Option<i64>) -> ModelMutation {
    ModelMutation::PutEdge {
        edge: Edge {
            id: id.into(),
            from: "anchor".into(),
            to: memory.into(),
            relationship: "REMEMBERS".into(),
            fact: fact(id, from, until),
        },
        properties: json!({"memory_version":version}),
        confidence: None,
    }
}

fn query(at: i64) -> GraphMemoryQuery {
    serde_json::from_value(json!({
        "graph_collection":"graph",
        "memory_collection":"mem",
        "scope":"shared",
        "start":{"by":"id","id":"anchor"},
        "step":{"direction":"outgoing","relationship":"REMEMBERS"},
        "path_limit":16,
        "valid_at_ms":at,
        "limits":{"timeout_ms":2000},
        "recall":{"text":"battery durable", "timeout_ms":2000},
    }))
    .unwrap()
}

fn intelligent_query(at: i64) -> IntelligentContextQuery {
    let graph = query(at);
    IntelligentContextQuery {
        memory_collection: graph.memory_collection,
        scope: graph.scope,
        sources: IntelligentSources {
            graph: Some(IntelligentGraphSource {
                collection: graph.graph_collection,
                start: graph.start,
                step: graph.step,
                path_limit: graph.path_limit,
                limits: graph.limits,
            }),
            ..Default::default()
        },
        recall: MemoryRecall {
            valid_at_ms: Some(at),
            timeout_ms: 2_000,
            ..Default::default()
        },
        candidate_budget: 64,
        max_result_bytes: response_budget(),
        execution: None,
        ranking: None,
        max_context_tokens: None,
    }
}

fn result_revisions(context: &MemoryContext) -> Vec<(&str, u64)> {
    context
        .records
        .iter()
        .map(|row| (row.record.id.as_str(), row.record.version))
        .collect()
}

fn input(text: &str, polarity: &str, source: &str, from: i64, until: Option<i64>) -> Value {
    json!({
        "category":"preference","key":"battery","subject":"purchase","text":text,
        "valid_from_ms":from,"valid_until_ms":until,"polarity":polarity,
        "source":{"kind":"application","reference":source},
    })
}

async fn write_memory(tenant: &Tenant<'_>, op: Value) {
    tenant
        .persistent_memory(
            "mem".into(),
            MemoryScope::Shared,
            serde_json::from_value(op).unwrap(),
        )
        .await
        .unwrap();
}

async fn remember(tenant: &Tenant<'_>, id: &str, input: Value) {
    write_memory(
        tenant,
        json!({"op":"remember","id":id,"mutation_id":id,"input":input}),
    )
    .await;
}

async fn seed_versioned(tenant: &Tenant<'_>) {
    let old = input(
        "battery durable original",
        "positive",
        "positive-evidence",
        1,
        Some(100),
    );
    remember(tenant, "positive", old.clone()).await;
    remember(tenant, "alias", old).await;
    remember(
        tenant,
        "negative",
        input(
            "battery durable excluded",
            "negative",
            "independent-evidence",
            1,
            None,
        ),
    )
    .await;
    write_memory(
        tenant,
        json!({"op":"correct","id":"positive","mutation_id":"correct-positive",
        "expected_version":1,"input":input(
            "battery durable corrected", "positive", "corrected-evidence", 100, None
        )}),
    )
    .await;
    tenant
        .model_transact(
            "graph".into(),
            vec![
                node("anchor"),
                node("positive"),
                node("alias"),
                node("negative"),
                link("l-negative", "negative", 1, 1, None),
                link("l-old", "positive", 1, 1, Some(100)),
                link("l-corrected", "positive", 2, 100, None),
                link("l-alias", "alias", 1, 1, Some(100)),
                ModelMutation::BindAlias {
                    namespace: "alias".into(),
                    identifier: "memo".into(),
                    node_id: "anchor".into(),
                    evidence: "catalog:alias".into(),
                },
            ],
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn revision_alias_conflict_budgets_and_authority() {
    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;

        let old = tenant.graph_memory_context(query(50)).await.unwrap();
        assert!(old.complete && old.graph_complete);
        assert_eq!(old.candidate_revisions, 3);
        assert_eq!(old.context.records.len(), 2);
        assert_eq!(old.context.conflicts.len(), 1);
        assert!(
            old.context
                .records
                .iter()
                .all(|row| row.record.version == 1)
        );
        assert_eq!(old.links.len(), 3);
        assert_eq!(
            old.links
                .iter()
                .filter(|link| link.retained_as.is_some())
                .count(),
            1
        );
        assert!(old.links.iter().all(|link| {
            let (id, version) = link
                .retained_as
                .as_ref()
                .map_or((&link.memory_id, link.memory_version), |entry| {
                    (&entry.id, entry.version)
                });
            old.context
                .records
                .iter()
                .any(|row| &row.record.id == id && row.record.version == version)
        }));
        let mut from_alias = query(150);
        from_alias.start = GraphMemoryAnchor::Alias {
            namespace: "alias".into(),
            identifier: "memo".into(),
        };
        let current = tenant.graph_memory_context(from_alias).await.unwrap();
        assert!(current.complete);
        assert_eq!(current.candidate_revisions, 2);
        assert!(
            current
                .context
                .records
                .iter()
                .any(|row| { row.record.id == "positive" && row.record.version == 2 })
        );
        assert!(
            current
                .links
                .iter()
                .any(|link| link.evidence == "catalog:l-negative")
        );

        let mut limited = query(50);
        limited.path_limit = 1;
        let limited = tenant.graph_memory_context(limited).await.unwrap();
        assert!(!limited.complete && !limited.graph_complete);
        assert_eq!(limited.candidate_revisions, 1);

        let mut limited = query(150);
        limited.recall.limit = 1;
        let limited = tenant.graph_memory_context(limited).await.unwrap();
        assert!(!limited.complete && limited.graph_complete);
        assert_eq!(limited.context.records.len(), 1);

        let mut limited = query(150);
        limited.max_result_bytes = 512;
        assert!(matches!(
            tenant.graph_memory_context(limited).await,
            Err(Error::GraphOverload(Reason::ResultBytes))
        ));
        let mut invalid = query(150);
        invalid.recall.identities = Some(vec![]);
        assert!(matches!(
            tenant.graph_memory_context(invalid).await,
            Err(Error::Invalid(_))
        ));

        let only_graph = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("graph".into()),
                60,
            )
            .await
            .unwrap();
        let restricted = db.authenticate(&only_graph.api_key).await.unwrap();
        assert!(matches!(
            restricted.graph_memory_context(query(150)).await,
            Err(Error::Forbidden)
        ));
        let (_, other) = db.provision_tenant("outside".into()).await.unwrap();
        let outsider = db.authenticate(&other).await.unwrap();
        let empty = outsider.graph_memory_context(query(150)).await.unwrap();
        assert!(empty.context.records.is_empty() && empty.links.is_empty());
        assert_eq!(empty.candidate_revisions, 0);

        write_memory(
            &tenant,
            json!({"op":"forget","id":"positive",
            "expected_version":2,"mutation_id":"forget-positive"}),
        )
        .await;
        let after_forget = tenant.graph_memory_context(query(150)).await.unwrap();
        assert_eq!(after_forget.context.records.len(), 1);
        assert_eq!(after_forget.context.records[0].record.id, "negative");
        assert!(
            after_forget
                .links
                .iter()
                .all(|link| link.memory_id == "negative")
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_graph_deletion_requires_resynchronization() {
    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;
        let ready = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let (result, ()) = tokio::join!(
            CONFIRMATION.scope(
                (ready.clone(), resume.clone()),
                tenant.graph_memory_context(query(150))
            ),
            async {
                tokio::time::timeout(Duration::from_secs(2), ready.notified())
                    .await
                    .unwrap();
                tenant
                    .model_transact(
                        "graph".into(),
                        vec![ModelMutation::DeleteEdge("l-negative".into())],
                        None,
                    )
                    .await
                    .unwrap();
                resume.notify_one();
            },
        );
        assert!(matches!(result, Err(Error::ResyncRequired)));
        let next = tenant.graph_memory_context(query(150)).await.unwrap();
        assert_eq!(next.links.len(), 1);
        assert_eq!(next.links[0].memory_id, "positive");
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn intelligent_sources_share_bounded_authority_and_preserve_graph_results() {
    use crate::persistent_memory::{ContextCandidateSource, MemoryEmbedding};

    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;
        let mut legacy = query(50);
        legacy.recall.text = None;
        let legacy = tenant.graph_memory_context(legacy).await.unwrap();
        let selected = tenant
            .intelligent_context(intelligent_query(50))
            .await
            .unwrap();
        assert!(selected.complete);
        assert_eq!(
            result_revisions(&selected.context),
            result_revisions(&legacy.context)
        );
        assert_eq!(selected.links, legacy.links);
        assert_eq!(selected.context.conflicts.len(), 1);

        let mut semantic = input("multimodal model", "neutral", "model-evidence", 1, None);
        semantic["key"] = json!("camera");
        semantic["embedding"] = json!({"model":"example","version":"1","values":[1.,0.]});
        remember(&tenant, "semantic", semantic).await;
        let mut lexical = input("rain protection", "neutral", "rain-evidence", 1, None);
        lexical["key"] = json!("waterproof");
        remember(&tenant, "lexical", lexical).await;
        tenant
            .model_transact(
                "graph".into(),
                vec![node("lexical"), link("l-invalid", "lexical", 99, 1, None)],
                None,
            )
            .await
            .unwrap();

        let mut combined = intelligent_query(150);
        combined.recall.category = Some("preference".into());
        combined.sources.lexical = Some("rain".into());
        combined.sources.semantic = Some(MemoryEmbedding {
            model: "example".into(),
            version: "1".into(),
            values: vec![1., 0.],
        });
        let result = tenant.intelligent_context(combined.clone()).await.unwrap();
        let mut identities = result_revisions(&result.context);
        identities.sort_unstable();
        assert_eq!(
            identities,
            [
                ("lexical", 1),
                ("negative", 1),
                ("positive", 2),
                ("semantic", 1)
            ]
        );
        assert_eq!(result.context.conflicts.len(), 1);
        assert!(result.links.iter().all(|link| link.edge_id != "l-invalid"));
        assert_eq!(result.sources.len(), 3);
        assert_eq!(result.sources[0].source, ContextCandidateSource::Graph);
        assert_eq!(result.sources[0].eligible_candidates, 2);
        assert_eq!(
            result
                .sources
                .iter()
                .map(|s| s.candidate_budget)
                .sum::<usize>(),
            64
        );

        combined.sources.structured = true;
        combined.candidate_budget = 4;
        let bounded = tenant.intelligent_context(combined.clone()).await.unwrap();
        assert!(!bounded.complete);
        assert!(bounded.context.records.len() <= 4);
        assert_eq!(bounded.sources.len(), 4);
        assert!(
            bounded
                .sources
                .iter()
                .all(|source| source.candidate_budget == 1)
        );

        let only_graph = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("graph".into()),
                60,
            )
            .await
            .unwrap();
        let restricted = db.authenticate(&only_graph.api_key).await.unwrap();
        assert!(matches!(
            restricted.intelligent_context(combined.clone()).await,
            Err(Error::Forbidden)
        ));
        let (_, outside) = db.provision_tenant("outside".into()).await.unwrap();
        let outside = db.authenticate(&outside).await.unwrap();
        let empty = outside.intelligent_context(combined.clone()).await.unwrap();
        assert!(empty.context.records.is_empty() && empty.links.is_empty());
        assert!(
            empty
                .sources
                .iter()
                .all(|source| source.eligible_candidates == 0)
        );

        combined.sources.graph = None;
        combined.sources.semantic = None;
        combined.sources.structured = false;
        combined.candidate_budget = 32;
        let text_only = tenant.intelligent_context(combined.clone()).await.unwrap();
        assert_eq!(result_revisions(&text_only.context), [("lexical", 1)]);
        assert!(text_only.graph.is_none());
        combined.sources = IntelligentSources::default();
        assert!(matches!(
            tenant.intelligent_context(combined).await,
            Err(Error::Invalid(_))
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn evidence_balancing_selects_a_current_fact_group_before_lexical_noise() {
    use crate::persistent_memory::MemoryEmbedding;

    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;
        let mut decoy = input("reserve charging slot", "neutral", "unrelated", 1, None);
        decoy["key"] = json!("unrelated");
        decoy["embedding"] = json!({"model":"test","version":"1","values":[0.6,0.8]});
        remember(&tenant, "decoy", decoy).await;
        for (id, polarity) in [("positive", "positive"), ("negative", "negative")] {
            let mut rebased = input("battery durable", polarity, id, 100, None);
            rebased["embedding"] = json!({"model":"test","version":"1","values":[1.0,0.0]});
            write_memory(
                &tenant,
                json!({"op":"correct","id":id,"mutation_id":format!("rebased-{id}"),
                    "expected_version":if id == "positive" {2} else {1},"input":rebased}),
            )
            .await;
        }
        tenant
            .model_transact(
                "graph".into(),
                vec![
                    link("verified-positive", "positive", 3, 100, None),
                    link("verified-negative", "negative", 2, 100, None),
                    node("decoy"),
                    link("wrong-revision", "decoy", 99, 100, None),
                ],
                None,
            )
            .await
            .unwrap();

        let mut request = intelligent_query(150);
        request.sources.structured = true;
        request.sources.lexical = Some("reserve charging slot".into());
        request.sources.semantic = Some(MemoryEmbedding {
            model: "test".into(),
            version: "1".into(),
            values: vec![1., 0.],
        });
        request.recall.limit = 2;
        let baseline = Box::pin(tenant.intelligent_context(request.clone()))
            .await
            .unwrap();
        assert_eq!(baseline.ranking, None);
        assert_eq!(baseline.context.records[0].record.id, "decoy");

        request.ranking = Some(IntelligentContextRanking::EvidenceBalanced);
        let ranked = Box::pin(tenant.intelligent_context(request.clone()))
            .await
            .unwrap();
        assert_eq!(ranked.ranking, request.ranking);
        let mut revisions = result_revisions(&ranked.context);
        revisions.sort_unstable();
        assert_eq!(revisions, [("negative", 2), ("positive", 3)]);
        assert_eq!(ranked.context.conflicts.len(), 1);
        assert_eq!(ranked.links.len(), 2);
        assert!(
            ranked
                .links
                .iter()
                .all(|link| link.edge_id != "wrong-revision")
        );
        assert!(!ranked.complete);

        let graph_only = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("graph".into()),
                60,
            )
            .await
            .unwrap();
        let restricted = db.authenticate(&graph_only.api_key).await.unwrap();
        assert!(matches!(
            Box::pin(restricted.intelligent_context(request)).await,
            Err(Error::Forbidden)
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn adaptive_context_shares_covered_candidates_and_budgets_graph_evidence() {
    use crate::persistent_memory::{ContextCandidateSource, MemoryEmbedding};

    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;
        let mut semantic = input(
            "Paraphrased capacity",
            "neutral",
            "embedded-evidence",
            1,
            None,
        );
        semantic["key"] = json!("capacity");
        semantic["embedding"] = json!({"model":"example","version":"1","values":[1.,0.]});
        remember(&tenant, "semantic", semantic).await;

        let mut fixed = intelligent_query(50);
        fixed.recall.subject = Some("purchase".into());
        fixed.sources.lexical = Some("battery".into());
        fixed.sources.semantic = Some(MemoryEmbedding {
            model: "example".into(),
            version: "1".into(),
            values: vec![1., 0.],
        });
        fixed.sources.structured = true;
        fixed.execution = Some(IntelligentContextExecution::Fixed);
        let control = Box::pin(tenant.intelligent_context(fixed.clone()))
            .await
            .unwrap();
        let mut adaptive = fixed.clone();
        adaptive.execution = Some(IntelligentContextExecution::Adaptive);
        adaptive.max_context_tokens = Some(4_096);
        let optimized = Box::pin(tenant.intelligent_context(adaptive.clone()))
            .await
            .unwrap();
        assert!(optimized.complete && control.complete);
        assert_eq!(
            result_revisions(&control.context),
            result_revisions(&optimized.context)
        );
        assert_eq!(optimized.links, control.links);
        assert_eq!(
            serde_json::to_value(&optimized.context.conflicts).unwrap(),
            serde_json::to_value(&control.context.conflicts).unwrap()
        );
        assert!(
            optimized
                .context
                .records
                .iter()
                .any(|row| row.record.id == "semantic")
        );
        assert!(
            optimized
                .links
                .iter()
                .any(|link| link.retained_as.is_some())
        );
        assert_eq!(optimized.sources[0].source, ContextCandidateSource::Graph);
        assert_eq!(optimized.sources[0].candidate_budget, 3);
        assert_eq!(
            optimized
                .sources
                .iter()
                .map(|s| s.candidate_budget)
                .sum::<usize>(),
            64
        );
        assert!(
            optimized.sources[1..]
                .iter()
                .all(|source| source.plan == "shared_structured_postings")
        );
        assert_eq!(
            optimized.execution.as_ref().unwrap().index_hydration_keys,
            7
        );
        assert_eq!(control.execution.as_ref().unwrap().index_hydration_keys, 15);
        let token_budget = optimized.token_budget.unwrap();
        assert_eq!(token_budget.limit, 4_096);
        assert!(token_budget.estimated_tokens > optimized.context.estimated_tokens);

        adaptive.max_context_tokens = Some(optimized.context.estimated_tokens.max(256));
        assert!(matches!(
            Box::pin(tenant.intelligent_context(adaptive.clone())).await,
            Err(Error::GraphOverload(Reason::ContextTokens))
        ));

        let mut capped = adaptive.clone();
        capped.max_context_tokens = None;
        capped.candidate_budget = 4;
        let capped = Box::pin(tenant.intelligent_context(capped)).await.unwrap();
        assert!(!capped.complete && !capped.context.complete);
        assert_eq!(
            capped
                .sources
                .iter()
                .map(|s| s.candidate_budget)
                .sum::<usize>(),
            4
        );
        assert!(capped.sources[1..].iter().all(|s| !s.discovery_complete));

        let mut no_graph = adaptive.clone();
        no_graph.max_context_tokens = None;
        no_graph.sources.graph.as_mut().unwrap().start = GraphMemoryAnchor::Id {
            id: "absent".into(),
        };
        let no_graph = Box::pin(tenant.intelligent_context(no_graph))
            .await
            .unwrap();
        assert!(no_graph.complete && no_graph.links.is_empty());
        assert_eq!(no_graph.sources[0].candidate_budget, 0);
        assert_eq!(
            result_revisions(&no_graph.context),
            result_revisions(&optimized.context)
        );

        // No indexed scope is specified. Keep each requested source's usual
        // read path and the original deadline and result limits.
        adaptive.recall.subject = None;
        adaptive.max_context_tokens = None;
        let fallback = Box::pin(tenant.intelligent_context(adaptive.clone()))
            .await
            .unwrap();
        assert!(
            fallback
                .sources
                .iter()
                .all(|source| source.plan != "shared_structured_postings")
        );
        assert_eq!(
            fallback
                .sources
                .iter()
                .map(|s| s.source)
                .collect::<Vec<_>>(),
            optimized
                .sources
                .iter()
                .map(|s| s.source)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            result_revisions(&fallback.context),
            result_revisions(&optimized.context)
        );

        let only_memory = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("mem".into()),
                60,
            )
            .await
            .unwrap();
        let restricted = db.authenticate(&only_memory.api_key).await.unwrap();
        assert!(matches!(
            Box::pin(restricted.intelligent_context(adaptive)).await,
            Err(Error::Forbidden)
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn intelligent_context_requires_resync_when_the_selected_graph_changes() {
    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        seed_versioned(&tenant).await;
        let ready = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let (result, ()) = tokio::join!(
            CONFIRMATION.scope(
                (ready.clone(), resume.clone()),
                tenant.intelligent_context(intelligent_query(150))
            ),
            async {
                tokio::time::timeout(Duration::from_secs(2), ready.notified())
                    .await
                    .unwrap();
                tenant
                    .model_transact(
                        "graph".into(),
                        vec![ModelMutation::DeleteEdge("l-negative".into())],
                        None,
                    )
                    .await
                    .unwrap();
                resume.notify_one();
            },
        );
        assert!(matches!(result, Err(Error::ResyncRequired)));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn unavailable_knowledge_source_removes_link_evidence() {
    for native in backends() {
        let (_dir, db, credential) = fixture(native).await;
        let tenant = db.authenticate(&credential).await.unwrap();
        let graph_rag =
            |request| tenant.graphrag("knowledge".into(), serde_json::from_value(request).unwrap());
        for request in [
            json!({"op":"configure","definition":{
                "source":"nodes","model":"fixture","model_version":"v1","dimensions":384
            }}),
            json!({"op":"begin","source_id":"manual","version":1,"job_id":"manual-job","parts":1}),
            json!({"op":"stage","source_id":"manual","job_id":"manual-job","part":0,
                "data":{"text":"Battery preference policy"}}),
            json!({"op":"publish","source_id":"manual","job_id":"manual-job"}),
        ] {
            graph_rag(request).await.unwrap();
        }
        let mut grounded = input("battery durable preference", "positive", "unused", 1, None);
        grounded["source"] = json!({"kind":"knowledge","collection":"knowledge",
            "source_id":"manual","source_version":1});
        remember(&tenant, "grounded", grounded).await;
        tenant
            .model_transact(
                "graph".into(),
                vec![
                    node("anchor"),
                    node("grounded"),
                    link("l-grounded", "grounded", 1, 1, None),
                ],
                None,
            )
            .await
            .unwrap();
        let before = tenant.graph_memory_context(query(150)).await.unwrap();
        assert_eq!(before.links.len(), 1);
        assert_eq!(
            before.context.records[0].record.source_verification,
            crate::persistent_memory::SourceVerification::VerifiedKnowledgeVersion
        );
        let ready = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut adaptive = intelligent_query(150);
        adaptive.execution = Some(IntelligentContextExecution::Adaptive);
        adaptive.sources.structured = true;
        adaptive.sources.lexical = Some("battery".into());
        adaptive.recall.subject = Some("purchase".into());
        let (concurrent, ()) = tokio::join!(
            CONFIRMATION.scope(
                (ready.clone(), resume.clone()),
                Box::pin(tenant.intelligent_context(adaptive))
            ),
            async {
                tokio::time::timeout(Duration::from_secs(2), ready.notified())
                    .await
                    .unwrap();
                graph_rag(json!({"op":"delete","source_id":"manual","version":1}))
                    .await
                    .unwrap();
                resume.notify_one();
            },
        );
        assert!(matches!(concurrent, Err(Error::ResyncRequired)));
        let after = tenant.graph_memory_context(query(150)).await.unwrap();
        assert!(after.complete);
        assert_eq!(after.candidate_revisions, 1);
        assert!(after.context.records.is_empty() && after.links.is_empty());
        db.close().await.unwrap();
    }
}
