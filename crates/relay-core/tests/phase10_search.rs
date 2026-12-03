#![cfg(feature = "native-multimodel")]
use relay_core::{
    retrieval::{SearchRequest, SearchResult},
    *,
};
use serde_json::{Value, json};
fn op(v: Value) -> ModelMutation {
    serde_json::from_value(v).unwrap()
}
fn schema(source: &str) -> ModelMutation {
    op(
        json!({"op":"define_search_index","value":{"source":source,"model":"products","model_version":"v1","dimensions":384,"max_records":256,"max_index_bytes":2097152}}),
    )
}
fn vecop(id: &str, axis: usize) -> ModelMutation {
    let mut v = vec![0.; 384];
    v[axis] = 1.;
    op(
        json!({"op":"upsert_vector","value":{"id":id,"values":v,"metadata":{"model":"products","model_version":"v1"}}}),
    )
}
fn node(id: &str, vid: &str, available: bool) -> ModelMutation {
    op(
        json!({"op":"put_node","value":{"labels":["Product"],"node":{"id":id,"properties":{"embedding_id":vid,"text":"résistant folding dock","identifiers":[format!("SKU-{id}")],"in_stock":available,"price":9007199254740993u64,"decimal":-0.0},"fact":{"valid_from":0,"valid_until":20,"evidence":format!("catalog/{id}"),"inferred":false}}}}),
    )
}
async fn req(t: &Tenant<'_>, v: Value) -> Result<Value> {
    let r: SearchRequest = serde_json::from_value(v)?;
    Ok(serde_json::to_value(t.search("catalog".into(), r).await?)?)
}
fn query(text: Option<&str>) -> Value {
    let mut embedding = vec![0.; 384];
    embedding[0] = 1.;
    json!({"op":"query","query":{"valid_at":10,"vector":{"model":"products","model_version":"v1","embedding":embedding,"distance":"cosine"},"text":text.map(|t|json!({"text":t})),"limit":1,"rank_window":2}})
}
#[tokio::test]
async fn scoped_search_indexes_replay_recover_and_preserve_hard_filters() {
    for native in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::new(tmp.path().join("db"));
        opts.native_storage = native;
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let (_, other) = db.provision_tenant("neighbor".into()).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        let key = Some("seed".into());
        let seed = vec![
            schema("nodes"),
            vecop("va", 0),
            vecop("vb", 0),
            node("a", "va", true),
            node("b", "vb", false),
        ];
        t.model_transact("catalog".into(), seed.clone(), key.clone())
            .await
            .unwrap();
        let head = t.event_head().await.unwrap();
        t.model_transact("catalog".into(), seed, key).await.unwrap();
        assert_eq!(head, t.event_head().await.unwrap());
        assert!(matches!(
            req(
                &db.authenticate(&other).await.unwrap(),
                json!({"op":"status"})
            )
            .await,
            Err(Error::NotFound)
        ));
        let cold = req(&t, query(None)).await.unwrap();
        assert_eq!(cold["plan"], "stream_exact");
        assert_eq!(cold["hits"][0]["id"], "a");
        let mut excluded = query(None);
        excluded["query"]["filter"] = json!({"exclude":{"text":"résistant folding dock"}});
        assert_eq!(req(&t, excluded.clone()).await.unwrap()["hits"], json!([]));
        let mut bounded = query(Some("folding"));
        bounded["query"]["max_scan"] = json!(1);
        assert!(matches!(req(&t, bounded).await, Err(Error::Overloaded)));
        let mut q = query(Some("résistant"));
        q["query"]["filter"] = json!({"equal":{"in_stock":true},"labels":["Product"]});
        let built = req(&t, json!({"op":"rebuild"})).await.unwrap();
        let mut zero = query(None);
        zero["query"]["filter"] = json!({"equal":{"decimal":0.0}});
        assert_eq!(req(&t, zero).await.unwrap()["hits"][0]["id"], "a");
        assert_eq!(req(&t, excluded).await.unwrap()["hits"], json!([]));
        assert_eq!(built["state"]["ready"], true);
        let found = req(&t, q.clone()).await.unwrap();
        assert_eq!(found["hits"][0]["evidence"], "catalog/a");
        assert_eq!(found["eligible"], 1);
        let mut large = q.clone();
        large["query"]["filter"]["ranges"] = json!([{"field":"price","max":9007199254740992u64}]);
        assert_eq!(req(&t, large).await.unwrap()["hits"], json!([]));
        let mut expired = q.clone();
        expired["query"]["valid_at"] = 20.into();
        assert_eq!(req(&t, expired).await.unwrap()["hits"], json!([]));
        let mut wrong = q.clone();
        wrong["query"]["vector"]["model_version"] = "v2".into();
        assert!(matches!(req(&t, wrong).await, Err(Error::Invalid(_))));
        let mut wrong_op = serde_json::to_value(vecop("va", 0)).unwrap();
        wrong_op["value"]["metadata"]["model"] = "other".into();
        let err = t
            .model_transact("catalog".into(), vec![op(wrong_op)], None)
            .await;
        assert!(matches!(err, Err(Error::Invalid(_))));
        assert_eq!(t.event_head().await.unwrap(), head);
        t.model_transact("catalog".into(), vec![vecop("va", 1)], None)
            .await
            .unwrap();
        let mut page = q.clone();
        page["query"]["expected_watermark"] = found["watermark"].clone();
        assert!(matches!(req(&t, page).await, Err(Error::ResyncRequired)));
        assert_eq!(
            req(&t, q.clone()).await.unwrap()["hits"][0]["vector_score"],
            0.0
        );
        t.model_transact("catalog".into(), vec![vecop("va", 0)], None)
            .await
            .unwrap();
        assert_eq!(
            req(&t, query(None)).await.unwrap()["hits"][0]["id"],
            "a",
            "score ties after replacement"
        );
        req(&t, json!({"op":"verify"})).await.unwrap();
        t.model_transact(
            "catalog".into(),
            vec![
                ModelMutation::DeleteNode("a".into()),
                ModelMutation::DeleteVector("va".into()),
            ],
            None,
        )
        .await
        .unwrap();
        assert_eq!(req(&t, q.clone()).await.unwrap()["hits"], json!([]));
        db.backup(tmp.path().join("backup")).await.unwrap();
        Database::restore_backup(tmp.path().join("backup"), tmp.path().join("restored"))
            .await
            .unwrap();
        for root in ["db", "restored"] {
            let mut next = Options::new(tmp.path().join(root));
            next.native_storage = native;
            let reopened = Database::open(next).await.unwrap();
            let t = reopened.authenticate(&token).await.unwrap();
            assert!(
                !req(&t, json!({"op":"status"})).await.unwrap()["state"]["ready"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(req(&t, query(None)).await.unwrap()["hits"][0]["id"], "b");
            req(&t, json!({"op":"rebuild"})).await.unwrap();
            req(&t, json!({"op":"verify"})).await.unwrap();
            reopened.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn vector_record_timestamps_and_document_derived_text_follow_commits() {
    for native in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut o = Options::new(d.path());
        o.native_storage = native;
        let db = Database::open(o).await.unwrap();
        let (_, key) = db.provision_tenant("test".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        t.model_transact(
            "catalog".into(),
            vec![schema("vectors"), vecop("item", 0)],
            None,
        )
        .await
        .unwrap();
        let result = req(&t, query(None)).await.unwrap();
        let created = result["hits"][0]["created_at_ms"].as_i64().unwrap();
        t.model_transact("catalog".into(), vec![vecop("item", 1)], None)
            .await
            .unwrap();
        let result = req(&t, query(None)).await.unwrap();
        assert_eq!(result["hits"][0]["created_at_ms"], created);
        assert!(result["hits"][0]["modified_at_ms"].as_i64().unwrap() > created);
        t.model_transact("catalog".into(),vec![schema("documents"),ModelMutation::Document(Mutation::Upsert{collection:"catalog".into(),document:Document{id:"doc".into(),body:json!({"text":"connector compatible","identifiers":["ORDER-10"],"embedding_id":"item"})}})],None).await.unwrap();
        req(&t, json!({"op":"rebuild"})).await.unwrap();
        let q = json!({"op":"query","query":{"valid_at":0,"text":{"mode":"identifier","text":"ORDER-10"}}});
        assert_eq!(req(&t, q.clone()).await.unwrap()["hits"][0]["id"], "doc");
        t.model_transact(
            "catalog".into(),
            vec![ModelMutation::Document(Mutation::Delete {
                id: "doc".into(),
                collection: "catalog".into(),
            })],
            None,
        )
        .await
        .unwrap();
        assert_eq!(req(&t, q).await.unwrap()["hits"], json!([]));
        let state = t
            .search("catalog".into(), SearchRequest::Release)
            .await
            .unwrap();
        assert!(matches!(state,SearchResult::Index{state}if !state.ready));
        db.close().await.unwrap();
    }
}
#[tokio::test]
async fn finalized_voice_recall_requires_the_live_fence_and_voice_collection_grant() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path());
        opts.native_storage = native;
        let db = Database::open(opts).await.unwrap();
        let (_, key) = db.provision_tenant("speaker".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        t.model_transact(
            "voice".into(),
            vec![schema("nodes"), vecop("turn-vector", 0)],
            None,
        )
        .await
        .unwrap();
        let session = t
            .open_voice_session("chat".into(), "user".into(), 60)
            .await
            .unwrap();
        let fence = session.fence;
        let index = SearchRequest::IndexTurn {
            fence: fence.clone(),
            valid_from: 5,
            embedding_id: Some("turn-vector".into()),
            idempotency_key: "turn-1".into(),
        };
        assert!(matches!(
            t.search("voice".into(), index.clone()).await,
            Err(Error::NotFound)
        ));
        t.commit_voice_turn(
            fence.clone(),
            VoiceTurn {
                transcript: "Find a folding dock".into(),
                generated: "Checking the catalog".into(),
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            t.search("public".into(), index.clone()).await,
            Err(Error::Forbidden)
        ));
        let SearchResult::IndexedTurn { id, .. } = t.search("voice".into(), index).await.unwrap()
        else {
            panic!()
        };
        let mut q = query(Some("folding"));
        q["query"]["voice_fence"] = serde_json::to_value(&fence).unwrap();
        q["query"]["filter"] = json!({"equal":{"conversation_id": "user", "session_id": "chat"}});
        let call: SearchRequest = serde_json::from_value(q).unwrap();
        let SearchResult::Matches { hits, .. } =
            t.search("voice".into(), call.clone()).await.unwrap()
        else {
            panic!()
        };
        assert_eq!(hits[0].evidence.as_deref(), Some(id.as_str()));
        t.advance_voice_turn(fence, "advance".into()).await.unwrap();
        assert!(matches!(
            t.search("voice".into(), call).await,
            Err(Error::StaleFence)
        ));
    }
}

#[tokio::test]
async fn evicted_journal_and_failed_build_fall_back_without_exposing_stale_data() {
    for native in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut opts = Options::new(d.path());
        opts.native_storage = native;
        let db = Database::open(opts).await.unwrap();
        let (_, key) = db.provision_tenant("holder".into()).await.unwrap();
        let t = db.authenticate(&key).await.unwrap();
        t.model_transact(
            "catalog".into(),
            vec![schema("vectors"), vecop("old", 0)],
            None,
        )
        .await
        .unwrap();
        req(&t, json!({"op":"rebuild"})).await.unwrap();
        for batch in 0..9 {
            let updates = (0..16)
                .map(|i| {
                    ModelMutation::Document(Mutation::Upsert {
                        collection: "catalog".into(),
                        document: Document {
                            id: format!("event-{i}"),
                            body: json!({"batch":batch}),
                        },
                    })
                })
                .collect();
            t.model_transact("catalog".into(), updates, None)
                .await
                .unwrap();
        }
        t.model_transact(
            "catalog".into(),
            vec![ModelMutation::DeleteVector("old".into()), vecop("new", 0)],
            None,
        )
        .await
        .unwrap();
        let fresh = req(&t, query(None)).await.unwrap();
        assert_eq!(fresh["plan"], "stream_exact");
        assert_eq!(fresh["hits"][0]["id"], "new");
        assert!(matches!(
            req(&t, json!({"op":"verify"})).await,
            Err(Error::ResyncRequired)
        ));
        let tiny = op(
            json!({"op":"define_search_index","value":{"source":"vectors","model":"products","model_version":"v1","dimensions":384,"max_records":10000,"max_index_bytes":65536}}),
        );
        t.model_transact("catalog".into(), vec![tiny], None)
            .await
            .unwrap();
        assert!(matches!(
            req(&t, json!({"op":"rebuild"})).await,
            Err(Error::Overloaded)
        ));
        assert_eq!(req(&t, query(None)).await.unwrap()["hits"][0]["id"], "new");
        let grant = db
            .issue_credential(
                "holder".into(),
                "default".into(),
                Role::TenantReader,
                Some("catalog".into()),
                60,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&grant.api_key).await.unwrap();
        assert!(matches!(
            req(&reader, json!({"op":"rebuild"})).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            reader.search("voice".into(), SearchRequest::Status).await,
            Err(Error::Forbidden)
        ));
        assert_eq!(
            req(&reader, query(None)).await.unwrap()["hits"][0]["id"],
            "new"
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn derived_document_tracks_absent_and_recreated_embedding_versions() {
    for native in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut options = Options::new(temp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let doc = ModelMutation::Document(Mutation::Upsert {
            collection: "catalog".into(),
            document: Document {
                id: "item".into(),
                body: json!({"text":"adapter", "embedding_id":"future"}),
            },
        });
        tenant
            .model_transact("catalog".into(), vec![schema("documents"), doc], None)
            .await
            .unwrap();
        req(&tenant, json!({"op":"rebuild"})).await.unwrap();
        assert_eq!(req(&tenant, query(None)).await.unwrap()["hits"], json!([]));
        let lexical = json!({"op":"query","query":{"valid_at":10,"text":{"text":"adapter"}}});
        assert!(req(&tenant, lexical.clone()).await.unwrap()["hits"][0]["embedding_id"].is_null());

        tenant
            .model_transact("catalog".into(), vec![vecop("future", 0)], None)
            .await
            .unwrap();
        let indexed = req(&tenant, query(None)).await.unwrap();
        let original_version = indexed["hits"][0]["vector_version"].as_i64().unwrap();
        assert_eq!(indexed["hits"][0]["vector_score"], 1.0);
        let malformed = ModelMutation::Document(Mutation::Upsert {
            collection: "catalog".into(),
            document: Document {
                id: "item".into(),
                body: json!({"valid_until":"expired", "embedding_id":"future"}),
            },
        });
        let head = tenant.event_head().await.unwrap();
        assert!(matches!(
            tenant
                .model_transact("catalog".into(), vec![malformed], None)
                .await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(tenant.event_head().await.unwrap(), head);
        // Both commits can land between queries while the document keeps the same reference.
        tenant
            .model_transact(
                "catalog".into(),
                vec![ModelMutation::DeleteVector("future".into())],
                None,
            )
            .await
            .unwrap();
        tenant
            .model_transact("catalog".into(), vec![vecop("future", 1)], None)
            .await
            .unwrap();
        let replaced = req(&tenant, query(None)).await.unwrap();
        assert!(replaced["hits"][0]["vector_version"].as_i64().unwrap() > original_version);
        assert_eq!(replaced["hits"][0]["vector_score"], 0.0);
        req(&tenant, json!({"op":"verify"})).await.unwrap();
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn lexical_catalog_defers_graph_and_keeps_exact_scalar_filters() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let temp = tempfile::tempdir().unwrap();
        let mut options = Options::new(temp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let first = ModelMutation::Document(Mutation::Upsert {
            collection: "catalog".into(),
            document: Document {
                id: "first".into(),
                body: json!({"text":"válvula térmica", "available":true,
                    "price":9007199254740993u64,"note":null,"embedding_id":"late"}),
            },
        });
        let second = ModelMutation::Document(Mutation::Upsert {
            collection: "catalog".into(),
            document: Document {
                id: "second".into(),
                body: json!({"text":"válvula térmica", "available":true,
                    "price":9007199254740992u64}),
            },
        });
        tenant
            .model_transact(
                "catalog".into(),
                vec![schema("documents"), first, second],
                None,
            )
            .await
            .unwrap();
        let ready = req(&tenant, json!({"op":"rebuild"})).await.unwrap();
        assert_eq!(ready["state"]["vectors"], 0);
        assert!(ready["state"]["retained_bytes"].as_u64().unwrap() < 16_384);
        let mut filtered = json!({"op":"query","query":{"valid_at":10,
            "text":{"mode":"phrase","text":"VÁLVULA TÉRMICA"},
            "filter":{"equal":{"available":true, "note":null,"text":"válvula térmica"},
                "ranges":[{"field":"price","min":9007199254740993u64}]}}});
        let result = req(&tenant, filtered.clone()).await.unwrap();
        assert_eq!(result["hits"].as_array().unwrap().len(), 1);
        assert_eq!(result["hits"][0]["id"], "first");
        // A missing scalar does not equal explicit null. The existing range
        // predicate also distinguishes integers above the exact f64 boundary.
        filtered["query"]["filter"]["exclude"] = json!({"note":null});
        assert_eq!(req(&tenant, filtered).await.unwrap()["hits"], json!([]));

        tenant
            .model_transact("catalog".into(), vec![vecop("late", 0)], None)
            .await
            .unwrap();
        let hit = req(&tenant, query(None)).await.unwrap();
        assert_eq!(hit["hits"][0]["id"], "first");
        assert_eq!(hit["hits"][0]["vector_score"], 1.0);
        let verified = req(&tenant, json!({"op":"verify"})).await.unwrap();
        assert_eq!(verified["state"]["vectors"], 1);
        assert!(verified["state"]["retained_bytes"].as_u64().unwrap() > 16_384);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn lexical_catalog_refuses_oversized_late_graph_without_serving_stale_state() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let temp = tempfile::tempdir().unwrap();
        let mut options = Options::new(temp.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let definition = op(json!({"op":"define_search_index","value":{
            "source":"documents","model":"products","model_version":"v1",
            "dimensions":384,"max_records":128,"max_index_bytes":131072}}));
        let doc = ModelMutation::Document(Mutation::Upsert {
            collection: "catalog".into(),
            document: Document {
                id: "first".into(),
                body: json!({"text":"only identifier","embedding_id":"late"}),
            },
        });
        tenant
            .model_transact("catalog".into(), vec![definition, doc], None)
            .await
            .unwrap();
        assert_eq!(
            req(&tenant, json!({"op":"rebuild"})).await.unwrap()["state"]["ready"],
            true
        );
        tenant
            .model_transact("catalog".into(), vec![vecop("late", 0)], None)
            .await
            .unwrap();
        let fresh = req(&tenant, query(None)).await.unwrap();
        assert_eq!(fresh["plan"], "stream_exact");
        assert_eq!(fresh["hits"][0]["id"], "first");
        assert_eq!(fresh["hits"][0]["vector_score"], 1.0);
        assert!(matches!(
            req(&tenant, json!({"op":"rebuild"})).await,
            Err(Error::Overloaded)
        ));
        assert_eq!(
            req(&tenant, json!({"op":"status"})).await.unwrap()["state"]["ready"],
            false
        );
        db.close().await.unwrap();
    }
}
