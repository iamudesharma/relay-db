#![cfg(feature = "native-multimodel")]

use relay_core::graphrag::{
    ChunkInput, GraphRagRequest, KnowledgeProvider, ModelRevision, split_text,
};
use relay_core::{
    Database, Document, Error, Fact, ModelMutation, Mutation, Node, Options, Role, Tenant,
};
use serde_json::{Value, json};

async fn call(tenant: &Tenant<'_>, request: Value) -> relay_core::Result<Value> {
    let request: GraphRagRequest = serde_json::from_value(request).unwrap();
    Ok(serde_json::to_value(tenant.graphrag("knowledge".into(), request).await?).unwrap())
}

fn begin(source: &str, version: u32, job: &str, parts: u8) -> Value {
    json!({"op":"begin","source_id":source,"version":version,"job_id":job,"parts":parts,
        "title":source,"locator":format!("catalog/{source}"),"valid_from":0,
        "extractor":{"model":"supplied","version":"1"}})
}

fn stage(source: &str, job: &str, part: u8, data: Value) -> Value {
    json!({"op":"stage","source_id":source,"job_id":job,"part":part,"data":data})
}

fn publish(source: &str, job: &str) -> Value {
    json!({"op":"publish","source_id":source,"job_id":job})
}

fn one_hot() -> Vec<f32> {
    let mut values = vec![0.; 384];
    values[0] = 1.;
    values
}

fn context(at: i64, retrieval: Value) -> Value {
    json!({"op":"context","query":{"valid_at":at,"retrieval":retrieval,
        "limits":{"max_records":16,"max_bytes":65536,"max_tokens":65536,"timeout_ms":1500}}})
}

async fn setup(tenant: &Tenant<'_>) {
    call(
        tenant,
        json!({"op":"configure","definition":{
            "model":"test","model_version":"v1","dimensions":384,"max_records":96,
            "max_index_bytes":4194304,"source":"nodes","metric":"cosine"
        }}),
    )
    .await
    .unwrap();
}

fn relationship(assertion: bool, class: &str) -> Value {
    json!({"from":"switchboard","to":"console","relationship":"COMPATIBILITY",
        "valid_from":0,"valid_until":20,"properties":{"supported":assertion},
        "classification":class})
}

#[tokio::test]
async fn graph_rag_receipts_are_reserved_across_collection_scoped_writes() {
    const RESERVED_KEY: &str = "relaydb.kr.v1.test-receipt";
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(crash_options(dir.path(), native))
            .await
            .unwrap();
        let (_, token) = db.provision_tenant("knowledge".into()).await.unwrap();
        let manager = db.authenticate(&token).await.unwrap();
        setup(&manager).await;
        let key = db
            .issue_credential(
                "knowledge".into(),
                "default".into(),
                Role::Writer,
                Some("ordinary".into()),
                60,
            )
            .await
            .unwrap()
            .api_key;
        let ordinary = db.authenticate(&key).await.unwrap();
        let document = Mutation::Insert {
            collection: "ordinary".into(),
            document: Document {
                id: "document".into(),
                body: json!({"text":"ordinary"}),
            },
        };
        let model = ModelMutation::CreateNode(Node {
            id: "node".into(),
            properties: json!({"text":"ordinary"}),
            fact: Fact {
                valid_from: 0,
                valid_until: None,
                evidence: "document".into(),
                inferred: false,
            },
        });
        assert!(matches!(
            ordinary
                .transact_idempotent(RESERVED_KEY.into(), vec![document.clone()])
                .await,
            Err(Error::Invalid(
                "idempotency key uses the reserved GraphRAG namespace"
            ))
        ));
        assert!(matches!(
            ordinary
                .model_transact(
                    "ordinary".into(),
                    vec![model.clone()],
                    Some(RESERVED_KEY.into()),
                )
                .await,
            Err(Error::Invalid(
                "idempotency key uses the reserved GraphRAG namespace"
            ))
        ));

        for _ in 0..2 {
            ordinary
                .transact_idempotent("document-write".into(), vec![document.clone()])
                .await
                .unwrap();
            ordinary
                .model_transact(
                    "ordinary".into(),
                    vec![model.clone()],
                    Some("model-write".into()),
                )
                .await
                .unwrap();
        }
        let request = begin("manual", 1, "receipt-guard", 1);
        let acknowledged = call(&manager, request.clone()).await.unwrap();
        let after_begin = manager.event_head().await.unwrap();
        assert_eq!(call(&manager, request).await.unwrap(), acknowledged);
        assert_eq!(manager.event_head().await.unwrap(), after_begin);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn staged_jobs_resume_and_only_current_published_sources_supply_evidence() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path().join("db"));
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        let db = Database::open(options.clone()).await.unwrap();
        let (_, token) = db.provision_tenant("knowledge".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        setup(&tenant).await;
        let pending = begin("manual", 1, "a", 2);
        call(&tenant, pending.clone()).await.unwrap();
        let chunk = stage(
            "manual",
            "a",
            1,
            json!({"text":"Original switchboard connector.", "properties":{"category":"service","allowed":true,"balance":-0.0},
            "entities":["switchboard"],"identifiers":["SKU-A.2"],"embedding":one_hot(),
            "relationships":[relationship(true,"explicit")]}),
        );
        let received = call(&tenant, chunk.clone()).await.unwrap();
        assert_eq!(received["state"]["job"]["received"], json!([1]));
        let before = tenant.event_head().await.unwrap();
        call(&tenant, pending).await.unwrap();
        call(&tenant, chunk.clone()).await.unwrap();
        assert_eq!(tenant.event_head().await.unwrap(), before);
        assert!(matches!(
            call(&tenant, publish("manual", "a")).await,
            Err(Error::Conflict)
        ));
        let mut conflict = chunk;
        conflict["data"]["text"] = json!("colliding part");
        assert!(matches!(
            call(&tenant, conflict).await,
            Err(Error::IdempotencyConflict)
        ));
        let keyword = context(10, json!({"mode":"lexical","text":{"text":"connector"}}));
        assert_eq!(
            call(&tenant, keyword.clone()).await.unwrap()["evidence"],
            json!([])
        );
        db.close().await.unwrap();

        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        assert_eq!(
            call(&tenant, json!({"op":"status","source_id":"manual"}))
                .await
                .unwrap()["state"]["job"]["received"],
            json!([1])
        );
        call(
            &tenant,
            stage("manual", "a", 0, json!({"text":"Inventory introduction."})),
        )
        .await
        .unwrap();
        let first = call(&tenant, publish("manual", "a")).await.unwrap();
        assert_eq!(first["state"]["published"]["version"], 1);
        assert_eq!(
            first["state"]["published"]["chunk_ids"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let old_id = first["state"]["published"]["chunk_ids"][1]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(matches!(
            tenant
                .model_transact(
                    "knowledge".into(),
                    vec![ModelMutation::DeleteNode(old_id.clone())],
                    None
                )
                .await,
            Err(Error::Invalid(_))
        ));
        let result = call(&tenant, keyword.clone()).await.unwrap();
        assert_eq!(result["kind"], "context");
        assert_eq!(
            result["evidence"][0]["quote"],
            "Original switchboard connector."
        );
        assert_eq!(result["evidence"][0]["locator"], "catalog/manual");
        assert_eq!(result["evidence"][0]["record"]["allowed"], true);
        assert_eq!(result["evidence"][0]["extractor"]["model"], "supplied");
        let identifier = context(10, json!({"mode":"identifier","id":"SKU-A.2"}));
        assert_eq!(
            call(&tenant, identifier.clone()).await.unwrap()["evidence"][0]["chunk_id"],
            old_id
        );
        let vector = context(
            10,
            json!({"mode":"vector","vector":{"model":"test","model_version":"v1","embedding":one_hot()}}),
        );
        assert_eq!(
            call(&tenant, vector.clone()).await.unwrap()["evidence"][0]["ranking"]["vector_rank"],
            1
        );
        let structured = context(
            10,
            json!({"mode":"structured","filter":{"properties":{"category":"service","allowed":true}}}),
        );
        assert_eq!(
            call(&tenant, structured).await.unwrap()["evidence"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let signed_zero = context(
            10,
            json!({"mode":"structured","filter":{"properties":{"balance":0.0}}}),
        );
        let evidence = call(&tenant, signed_zero).await.unwrap();
        assert_eq!(evidence["evidence"].as_array().unwrap().len(), 1);
        assert_eq!(evidence["evidence"][0]["chunk_id"], old_id);

        call(&tenant, begin("correction", 1, "b", 1)).await.unwrap();
        call(
            &tenant,
            stage(
                "correction",
                "b",
                0,
                json!({"text":"Correction. The console is unsupported.",
            "entities":["console"],"relationships":[relationship(false,"correction")]}),
            ),
        )
        .await
        .unwrap();
        call(&tenant, publish("correction", "b")).await.unwrap();
        let graph = context(
            10,
            json!({"mode":"graph","entities":["switchboard"],"depth":2}),
        );
        let joined = call(&tenant, graph.clone()).await.unwrap();
        assert_eq!(joined["conflicts"].as_array().unwrap().len(), 1);
        assert_eq!(
            joined["conflicts"][0]["evidence"].as_array().unwrap().len(),
            2
        );
        let expired = context(
            21,
            json!({"mode":"graph","entities":["switchboard"],"depth":2}),
        );
        assert_eq!(
            call(&tenant, expired).await.unwrap()["conflicts"],
            json!([])
        );

        let reader_key = db
            .issue_credential(
                "knowledge".into(),
                "default".into(),
                Role::TenantReader,
                Some("knowledge".into()),
                60,
            )
            .await
            .unwrap()
            .api_key;
        let reader = db.authenticate(&reader_key).await.unwrap();
        assert!(matches!(
            call(&reader, begin("manual", 2, "no", 1)).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            reader
                .graphrag(
                    "other".into(),
                    serde_json::from_value::<GraphRagRequest>(graph.clone()).unwrap()
                )
                .await,
            Err(Error::Forbidden)
        ));
        let (_, other_token) = db.provision_tenant("isolated".into()).await.unwrap();
        let other = db.authenticate(&other_token).await.unwrap();
        setup(&other).await;
        assert_eq!(
            call(&other, graph.clone()).await.unwrap()["evidence"],
            json!([])
        );

        call(&tenant, begin("manual", 2, "c", 1)).await.unwrap();
        call(
            &tenant,
            stage(
                "manual",
                "c",
                0,
                json!({"text":"Revised guide for the new device."}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            call(&tenant, identifier.clone()).await.unwrap()["evidence"][0]["chunk_id"],
            old_id
        );
        let new = call(&tenant, publish("manual", "c")).await.unwrap();
        assert_eq!(new["state"]["history"][0]["state"], "superseded");
        assert_eq!(
            call(&tenant, identifier).await.unwrap()["evidence"],
            json!([])
        );
        assert_eq!(call(&tenant, vector).await.unwrap()["evidence"], json!([]));
        assert_eq!(
            call(&tenant, graph.clone()).await.unwrap()["conflicts"],
            json!([])
        );
        let mut capped = graph.clone();
        capped["query"]["limits"]["max_tokens"] = json!(256);
        let result = call(&tenant, capped).await.unwrap();
        assert!(result["estimated_tokens"].as_u64().unwrap() <= 256);
        assert_eq!(result["evidence"], json!([]));
        assert_eq!(result["complete"], false);

        call(&tenant, begin("manual", 3, "d", 1)).await.unwrap();
        call(
            &tenant,
            stage("manual", "d", 0, json!({"text":"Cancelled draft."})),
        )
        .await
        .unwrap();
        let cancel = json!({"op":"cancel","source_id":"manual","job_id":"d"});
        call(&tenant, cancel.clone()).await.unwrap();
        call(&tenant, cancel).await.unwrap();
        let deleted = json!({"op":"delete","source_id":"manual","version":2});
        call(&tenant, deleted.clone()).await.unwrap();
        let state = call(&tenant, deleted).await.unwrap();
        assert!(state["state"]["published"].is_null());
        assert_eq!(state["state"]["history"][2]["state"], "deleted");
        assert_eq!(
            call(
                &tenant,
                context(
                    10,
                    json!({"mode":"lexical","text":{"text":"revised cancelled"}})
                )
            )
            .await
            .unwrap()["evidence"],
            json!([])
        );
        db.close().await.unwrap();
    }
}

struct Provider;
impl KnowledgeProvider for Provider {
    fn revision(&self) -> ModelRevision {
        ModelRevision {
            model: "supplied".into(),
            version: "1".into(),
        }
    }
    async fn prepare(&self, _: String) -> relay_core::Result<ChunkInput> {
        Ok(ChunkInput {
            text: "a model cannot replace source bytes".into(),
            properties: Default::default(),
            identifiers: vec![],
            embedding: None,
            entities: vec![],
            relationships: vec![],
            summary: Some("derived separately".into()),
        })
    }
}

#[tokio::test]
async fn provider_is_optional_and_never_changes_source_bytes() {
    let original = "Rêlé メモリー 🙂";
    assert_eq!(split_text(original, 7).unwrap().concat(), original);
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, token) = db.provision_tenant("knowledge".into()).await.unwrap();
    let tenant = db.authenticate(&token).await.unwrap();
    setup(&tenant).await;
    call(&tenant, begin("manual", 1, "provider-job", 1))
        .await
        .unwrap();
    tenant
        .prepare_knowledge_chunk(
            "knowledge".into(),
            "manual".into(),
            "provider-job".into(),
            0,
            original.into(),
            &Provider,
        )
        .await
        .unwrap();
    call(&tenant, publish("manual", "provider-job"))
        .await
        .unwrap();
    let result = call(
        &tenant,
        context(10, json!({"mode":"lexical","text":{"text":"メモリー"}})),
    )
    .await
    .unwrap();
    assert_eq!(result["evidence"][0]["quote"], original);
    assert_eq!(
        result["evidence"][0]["derived_summary"],
        "derived separately"
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn restore_preserves_published_source_and_pending_job_without_replaying_events() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut original = Options::new(dir.path().join("original"));
        original.native_storage = native;
        let db = Database::open(original).await.unwrap();
        let (_, credential) = db.provision_tenant("knowledge".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        setup(&tenant).await;
        call(&tenant, begin("catalog", 1, "first", 1))
            .await
            .unwrap();
        call(
            &tenant,
            stage(
                "catalog",
                "first",
                0,
                json!({"text":"Original relay manual."}),
            ),
        )
        .await
        .unwrap();
        call(&tenant, publish("catalog", "first")).await.unwrap();
        let mut replacement = begin("catalog", 2, "later", 2);
        replacement["embedder"] = json!({"model":"test","version":"wrong"});
        assert!(matches!(
            call(&tenant, replacement.clone()).await,
            Err(Error::Invalid(_))
        ));
        replacement["embedder"]["version"] = json!("v1");
        call(&tenant, replacement).await.unwrap();
        let part = stage(
            "catalog",
            "later",
            0,
            json!({"text":"Revised relay manual."}),
        );
        call(&tenant, part.clone()).await.unwrap();
        let backup = dir.path().join("backup");
        db.backup(backup.clone()).await.unwrap();
        let restored = dir.path().join("restored");
        Database::restore_backup(backup, restored.clone())
            .await
            .unwrap();
        let mut options = Options::new(restored);
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let query = context(
            10,
            json!({"mode":"lexical","text":{"text":"relay manual","mode":"phrase"}}),
        );
        let before = tenant.event_head().await.unwrap();
        assert_eq!(
            call(&tenant, part).await.unwrap()["state"]["job"]["received"],
            json!([0])
        );
        assert_eq!(tenant.event_head().await.unwrap(), before);
        assert_eq!(
            call(&tenant, query.clone()).await.unwrap()["evidence"][0]["version"],
            1
        );
        call(
            &tenant,
            stage("catalog", "later", 1, json!({"text":"New policy."})),
        )
        .await
        .unwrap();
        call(&tenant, publish("catalog", "later")).await.unwrap();
        let context = call(&tenant, query).await.unwrap();
        assert_eq!(context["evidence"][0]["quote"], "Revised relay manual.");
        assert_eq!(context["evidence"][0]["version"], 2);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn voice_context_requires_a_live_fence_and_constraint_membership() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, credential) = db.provision_tenant("knowledge".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        setup(&tenant).await;
        call(&tenant, begin("catalog", 1, "first", 1))
            .await
            .unwrap();
        call(
            &tenant,
            stage(
                "catalog",
                "first",
                0,
                json!({"text":"Audio connector","entities":["relay"]}),
            ),
        )
        .await
        .unwrap();
        call(&tenant, publish("catalog", "first")).await.unwrap();
        let session = tenant
            .open_voice_session("voice-session".into(), "conversation".into(), 60)
            .await
            .unwrap();
        tenant
            .commit_voice_turn(
                session.fence.clone(),
                relay_core::VoiceTurn {
                    transcript: "I need a grounded connector.".into(),
                    generated: "I will check.".into(),
                },
            )
            .await
            .unwrap();
        tenant
            .voice_action(relay_core::VoiceAction::MemoryPut {
                fence: session.fence.clone(),
                lease: None,
                id: "preference".into(),
                text: "Prefer grounded adapters".into(),
                embedding: vec![1., 0.],
            })
            .await
            .unwrap();
        let current = tenant
            .advance_voice_turn(session.fence.clone(), "next".into())
            .await
            .unwrap();
        let mut request = context(
            1,
            json!({"mode":"lexical","text":{"text":"connector"},"filter":{"equal":{"source_id":"forbidden"}}}),
        );
        request["query"]["voice_fence"] = serde_json::to_value(&current).unwrap();
        request["query"]["conversation"] = json!({"budget_bytes":1024,"query_embedding":[1.,0.]});
        request["query"]["expansion"] = json!({"entities":["relay"],"depth":1});
        let result = call(&tenant, request.clone()).await.unwrap();
        assert_eq!(result["evidence"], json!([]));
        assert_eq!(result["paths"], json!([]));
        assert_eq!(result["eligible"], 0);
        assert_eq!(
            result["conversation"]["fence"],
            serde_json::to_value(current).unwrap()
        );
        assert_eq!(
            result["conversation"]["turns"][0]["transcript"],
            "I need a grounded connector."
        );
        assert_eq!(
            result["conversation"]["memories"][0]["text"],
            "Prefer grounded adapters"
        );
        request["query"]["limits"]["max_records"] = json!(1);
        let bounded = call(&tenant, request.clone()).await.unwrap();
        assert_eq!(
            bounded["conversation"]["turns"].as_array().unwrap().len(),
            1
        );
        assert_eq!(bounded["conversation"]["memories"], json!([]));
        assert_eq!(bounded["complete"], false);
        request["query"]["voice_fence"] = serde_json::to_value(session.fence).unwrap();
        assert!(matches!(
            call(&tenant, request).await,
            Err(Error::StaleFence)
        ));
        db.close().await.unwrap();
    }
}

struct Reranker {
    inject_unauthorized_id: bool,
}
impl relay_core::graphrag::KnowledgeReranker for Reranker {
    fn revision(&self) -> ModelRevision {
        ModelRevision {
            model: "ordered".into(),
            version: "1".into(),
        }
    }
    async fn order(
        &self,
        evidence: &[relay_core::graphrag::EvidenceQuote],
    ) -> relay_core::Result<Vec<String>> {
        let mut ids: Vec<_> = evidence.iter().rev().map(|e| e.chunk_id.clone()).collect();
        if self.inject_unauthorized_id {
            ids[0] = "another-tenant".into();
        }
        Ok(ids)
    }
}

#[tokio::test]
async fn optional_reranking_only_reorders_authorized_citations() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, credential) = db.provision_tenant("knowledge".into()).await.unwrap();
    let tenant = db.authenticate(&credential).await.unwrap();
    setup(&tenant).await;
    call(&tenant, begin("catalog", 1, "pair", 2)).await.unwrap();
    let first = stage(
        "catalog",
        "pair",
        0,
        json!({"text":"Left relay connector."}),
    );
    let second = stage(
        "catalog",
        "pair",
        1,
        json!({"text":"Right relay connector."}),
    );
    let head = tenant.event_head().await.unwrap();
    let (a, b) = tokio::join!(call(&tenant, first.clone()), call(&tenant, second.clone()));
    for (result, request) in [(a, first), (b, second)] {
        match result {
            Ok(_) => {}
            Err(Error::VersionConflict) => {
                call(&tenant, request).await.unwrap();
            }
            Err(other) => panic!("unexpected concurrent stage failure {other}"),
        }
    }
    assert_eq!(
        tenant.event_head().await.unwrap().sequence,
        head.sequence + 4
    );
    call(&tenant, publish("catalog", "pair")).await.unwrap();
    let request = context(10, json!({"mode":"lexical","text":{"text":"connector"}}));
    let original = call(&tenant, request.clone()).await.unwrap();
    let query: relay_core::graphrag::ContextQuery =
        serde_json::from_value(request["query"].clone()).unwrap();
    let reranked = tenant
        .rerank_knowledge(
            "knowledge".into(),
            query.clone(),
            &Reranker {
                inject_unauthorized_id: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        reranked.evidence[0].chunk_id,
        original["evidence"][1]["chunk_id"].as_str().unwrap()
    );
    assert_eq!(
        reranked.evidence[0].ranking.as_ref().unwrap().score,
        original["evidence"][1]["ranking"]["score"]
    );
    assert_eq!(reranked.reranker.unwrap().model, "ordered");
    assert!(matches!(
        tenant
            .rerank_knowledge(
                "knowledge".into(),
                query,
                &Reranker {
                    inject_unauthorized_id: true
                }
            )
            .await,
        Err(Error::Invalid(_))
    ));
    db.close().await.unwrap();
}

fn crash_options(path: &std::path::Path, native: bool) -> Options {
    let mut options = Options::new(path.join("crash-db"));
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

#[tokio::test]
#[ignore = "subprocess entry point for acknowledged staged knowledge recovery"]
async fn knowledge_writer_child() {
    use std::io::Read;
    let path = std::path::PathBuf::from(std::env::var_os("RELAYDB_KNOWLEDGE_FIXTURE").unwrap());
    let native = std::env::var_os("RELAYDB_KNOWLEDGE_BACKEND").unwrap() == "native";
    let mut credential = String::new();
    std::io::stdin().read_to_string(&mut credential).unwrap();
    let db = Database::open(crash_options(&path, native)).await.unwrap();
    let tenant = db.authenticate(&credential).await.unwrap();
    setup(&tenant).await;
    call(&tenant, begin("guide", 1, "published", 1))
        .await
        .unwrap();
    call(
        &tenant,
        stage(
            "guide",
            "published",
            0,
            json!({"text":"Original safety manual."}),
        ),
    )
    .await
    .unwrap();
    call(&tenant, publish("guide", "published")).await.unwrap();
    call(&tenant, begin("guide", 2, "draft", 2)).await.unwrap();
    call(
        &tenant,
        stage(
            "guide",
            "draft",
            1,
            json!({"text":"Reviewed safety manual."}),
        ),
    )
    .await
    .unwrap();
    let head = tenant.event_head().await.unwrap().sequence;
    std::fs::write(path.join("ack.tmp"), head.to_string()).unwrap();
    std::fs::rename(path.join("ack.tmp"), path.join("ack")).unwrap();
    // The parent kills this process with both database handles live.
    tokio::time::sleep(std::time::Duration::from_secs(90)).await;
    panic!("parent did not kill the acknowledged writer");
}

#[tokio::test]
async fn acknowledged_knowledge_recovers_after_writer_process_kill() {
    use std::{
        io::Write,
        process::{Command, Stdio},
        time::Duration,
    };
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let options = crash_options(dir.path(), native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, credential) = db.provision_tenant("knowledge".into()).await.unwrap();
        db.close().await.unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "knowledge_writer_child"])
            .env("RELAYDB_KNOWLEDGE_FIXTURE", dir.path())
            .env(
                "RELAYDB_KNOWLEDGE_BACKEND",
                if native { "native" } else { "sqlite" },
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(credential.as_bytes())
            .unwrap();
        let witness = dir.path().join("ack");
        let ack = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(contents) = std::fs::read_to_string(&witness) {
                    break contents;
                }
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "writer exited before its acknowledgement"
                );
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await;
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        let ack = ack.unwrap().parse::<i64>().unwrap();
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        assert_eq!(tenant.event_head().await.unwrap().sequence, ack);
        let replay = call(
            &tenant,
            stage(
                "guide",
                "draft",
                1,
                json!({"text":"Reviewed safety manual."}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(replay["state"]["job"]["received"], json!([1]));
        assert_eq!(tenant.event_head().await.unwrap().sequence, ack);
        let q = context(
            10,
            json!({"mode":"lexical","text":{"text":"safety manual","mode":"phrase"}}),
        );
        assert_eq!(
            call(&tenant, q.clone()).await.unwrap()["evidence"][0]["quote"],
            "Original safety manual."
        );
        call(
            &tenant,
            stage("guide", "draft", 0, json!({"text":"Index page."})),
        )
        .await
        .unwrap();
        call(&tenant, publish("guide", "draft")).await.unwrap();
        assert_eq!(
            call(&tenant, q).await.unwrap()["evidence"][0]["quote"],
            "Reviewed safety manual."
        );
        db.close().await.unwrap();
    }
}
