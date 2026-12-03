#![cfg(feature = "native-multimodel")]

use relay_core::{retrieval::SearchRequest, *};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

const COLLECTION: &str = "items";

fn record(slot: usize) -> ModelMutation {
    let mut values = vec![0.0f32; 384];
    values[0] = 1.0;
    values[1] = slot as f32 * 0.0125;
    values[2 + slot % 32] = (slot % 13) as f32 * 0.006;
    ModelMutation::PutVector {
        embedding: Embedding {
            id: format!("point-{slot:04}"),
            values,
            metadata: BTreeMap::from([
                ("model".into(), "test-space".into()),
                ("model_version".into(), "1".into()),
                ("evidence".into(), format!("source/{slot}")),
            ]),
        },
        properties: json!({"bucket":slot % 4,"valid_until":slot.is_multiple_of(7).then_some(10)}),
    }
}

async fn request(tenant: &Tenant<'_>, body: Value) -> Result<Value> {
    let request: SearchRequest = serde_json::from_value(body)?;
    Ok(serde_json::to_value(
        tenant.search(COLLECTION.into(), request).await?,
    )?)
}

fn query(explicit_exact: bool) -> Value {
    let mut vector = vec![0.0; 384];
    vector[0] = 1.0;
    json!({"op":"query","query":{
        "valid_at":15,"vector":{"model":"test-space","model_version":"1","distance":"cosine","embedding":vector},
        "limit":5,"rank_window":10,"ef":64,"timeout_ms":2_000,"require_complete":explicit_exact
    }})
}

fn path_in(root: &Path) -> PathBuf {
    let artifacts: Vec<_> = root
        .join("derived-vector-v1")
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "vq"))
        .collect();
    assert_eq!(artifacts.len(), 1);
    artifacts[0].clone()
}

async fn seed(db: &Database, codec: &str) -> String {
    let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
    let tenant = db.authenticate(&token).await.unwrap();
    let spec: ModelMutation = serde_json::from_value(json!({"op":"define_search_index","value":{
        "source":"vectors","model":"test-space","model_version":"1","dimensions":384,
        "max_records":64,"max_index_bytes":if codec == "disk_ivf_int8" {16 << 20} else {524288},"vector_storage":codec
    }}))
    .unwrap();
    tenant
        .model_transact(COLLECTION.into(), vec![spec], Some("definition".into()))
        .await
        .unwrap();
    for batch in 0..4 {
        tenant
            .model_transact(
                COLLECTION.into(),
                (batch * 16..(batch + 1) * 16).map(record).collect(),
                Some(format!("batch-{batch}")),
            )
            .await
            .unwrap();
    }
    token
}

#[cfg(all(feature = "durable-jobs", feature = "reactive-subscriptions"))]
#[tokio::test]
async fn gated_runtime_composes_with_foreground_and_index_work() {
    use relay_core::durable_jobs::{JobRequest, JobResponse};
    use relay_core::graphrag::{GraphRagRequest, GraphRagResult};
    use relay_core::persistent_memory::MemoryScope;

    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = NativeDurability::Global;
        }
        let db = Database::open(options).await.unwrap();
        let token = seed(&db, "disk_ivf_int8").await;
        let actor = db.authenticate(&token).await.unwrap();
        let session = actor
            .open_voice_session("voice".into(), "turns".into(), 60)
            .await
            .unwrap();
        let fence = session.fence;
        let graph = |value| {
            actor.graphrag(
                "knowledge".into(),
                serde_json::from_value::<GraphRagRequest>(value).unwrap(),
            )
        };
        graph(json!({"op":"configure","definition":{"source":"nodes","model":"manual","model_version":"1","dimensions":384}})).await.unwrap();
        graph(
            json!({"op":"begin","source_id":"manual","version":1,"job_id":"publication","parts":1}),
        )
        .await
        .unwrap();
        graph(json!({"op":"stage","source_id":"manual","job_id":"publication","part":0,"data":{"text":"Adapter connector manual"}})).await.unwrap();
        graph(json!({"op":"publish","source_id":"manual","job_id":"publication"}))
            .await
            .unwrap();
        actor.persistent_memory("memory".into(), MemoryScope::Private, serde_json::from_value(json!({
            "op":"remember","id":"adapter","mutation_id":"adapter","input":{"category":"note","key":"adapter",
            "text":"Adapter connector is preferred","source":{"kind":"application","reference":"fixture"}}
        })).unwrap()).await.unwrap();
        let watch: reactive_documents::ReactiveQuery = serde_json::from_value(json!({
            "collection":"notes","target":{"by":"key","id":"note"}
        }))
        .unwrap();
        let plan = watch.prepare().unwrap();
        let filter = plan.filter().clone();
        let cursor = actor.reactive_snapshot(plan).await.unwrap().cursor;
        let jobs: JobRequest = serde_json::from_value(json!({"op":"enqueue_many","specs":[
            {"idempotency_key":"a","task":{"kind":"verify","payload":{"x":1}}},
            {"idempotency_key":"b","task":{"kind":"verify","payload":{"x":2}}}
        ]}))
        .unwrap();
        let mut queries = Box::pin(async {
            let grounded = graph(json!({"op":"context","query":{"valid_at":10,
                "retrieval":{"mode":"lexical","text":{"text":"connector"}}}}))
            .await
            .unwrap();
            assert!(matches!(grounded, GraphRagResult::Context(_)));
            let context = actor
                .intelligent_context(
                    serde_json::from_value(json!({"memory_collection":"memory",
                "sources":{"lexical":"adapter"}}))
                    .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(context.context.records[0].record.id, "adapter");
        });
        let (write, voice, jobs, indexed, ()) = tokio::join!(
            Box::pin(actor.transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "note".into(),
                    body: json!({"status":"ready"})
                }
            }])),
            Box::pin(actor.commit_voice_turn(
                fence,
                VoiceTurn {
                    transcript: "Which adapter?".into(),
                    generated: "Checking.".into()
                }
            )),
            Box::pin(actor.durable_job("job-project".into(), jobs)),
            Box::pin(request(&actor, json!({"op":"rebuild","timeout_ms":10000}))),
            &mut queries,
        );
        write.unwrap();
        voice.unwrap();
        indexed.unwrap();
        assert!(matches!(jobs.unwrap(), JobResponse::Batch { jobs } if jobs.len()==2));
        let replay = actor.read_events(Some(cursor), filter, 8).await.unwrap();
        assert_eq!(replay.events.len(), 1);
        drop(queries);
        db.close().await.unwrap();
    }
}

#[cfg(all(feature = "durable-workflows", feature = "reactive-subscriptions"))]
#[tokio::test]
async fn mixed_workflow_reopens_and_resumes_with_coherent_document_replay() {
    use relay_core::durable_jobs::{JobCompletion, JobRequest, JobResponse, WorkflowState};
    use relay_core::persistent_memory::MemoryScope;
    use std::time::Instant;

    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = NativeDurability::Global;
        }
        let db = Database::open(options.clone()).await.unwrap();
        let owner_key = seed(&db, "disk_ivf_int8").await;
        let owner = db.authenticate(&owner_key).await.unwrap();
        owner.persistent_memory("notes".into(), MemoryScope::Shared, serde_json::from_value(json!({
            "op":"remember","id":"adapter","mutation_id":"adapter","input":{"category":"note","key":"adapter",
            "text":"Adapter connector is preferred","source":{"kind":"application","reference":"fixture"}}
        })).unwrap()).await.unwrap();
        let watch: reactive_documents::ReactiveQuery = serde_json::from_value(json!({
            "collection":"notes","target":{"by":"predicate","query":{"scan_limit":8,
            "filters":[{"field":"status","value":"ready"}],"select":{"kind":"records","limit":8}}}
        }))
        .unwrap();
        let plan = watch.prepare().unwrap();
        let predicate = plan.predicate().unwrap();
        let filter = plan.filter().clone();
        let cursor = owner.reactive_snapshot(plan).await.unwrap().cursor;
        let session = owner
            .open_voice_session("voice".into(), "turns".into(), 60)
            .await
            .unwrap();
        let request_job = serde_json::from_value(json!({"op":"workflow_enqueue","spec":{
            "idempotency_key":"mixed-workflow","steps":[
            {"key":"first","task":{"kind":"verify","payload":1}},
            {"key":"second","task":{"kind":"verify","payload":2}},
            {"key":"cleanup","dependencies":["first","second"],"task":{"kind":"purge_expired_memory","limit":2}}
        ],"document":{"op":"insert","collection":"notes","document":{"id":"workflow-document","body":{"status":"ready"}}}}})).unwrap();
        let started = Instant::now();
        let (enqueue, voice, index, context) = tokio::join!(
            Box::pin(owner.durable_job("notes".into(), request_job)),
            Box::pin(owner.commit_voice_turn(session.fence, VoiceTurn {transcript:"Which adapter?".into(),generated:"Checking.".into()})),
            Box::pin(request(&owner,json!({"op":"rebuild","timeout_ms":10000}))),
            Box::pin(owner.intelligent_context(serde_json::from_value(json!({
                "memory_collection":"notes","scope":"shared","sources":{"lexical":"adapter","structured":true},
                "recall":{"category":"note"},"execution":"adaptive","max_context_tokens":4096
            })).unwrap())),
        );
        let mixed_ms = started.elapsed().as_secs_f64() * 1e3;
        let JobResponse::Workflow { workflow } = enqueue.unwrap() else {
            panic!("expected workflow")
        };
        voice.unwrap();
        index.unwrap();
        assert_eq!(context.unwrap().context.records[0].record.id, "adapter");
        let JobResponse::Batch { jobs } = owner
            .durable_job(
                "notes".into(),
                JobRequest::ClaimMany {
                    worker_id: "mixed-worker".into(),
                    claim_key: "roots".into(),
                    lease_ms: 1_000,
                    limit: 2,
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected roots")
        };
        assert_eq!(jobs.len(), 2);
        owner
            .durable_job(
                "notes".into(),
                JobRequest::CompleteMany {
                    completions: jobs
                        .into_iter()
                        .map(|job| JobCompletion {
                            id: job.id,
                            generation: job.lease.unwrap().generation,
                            result: json!({"verified":true}),
                        })
                        .collect(),
                },
            )
            .await
            .unwrap();

        db.close().await.unwrap();
        let reopened = Database::open(options).await.unwrap();
        let owner = reopened.authenticate(&owner_key).await.unwrap();
        let resumed = Instant::now();
        owner
            .durable_job(
                "notes".into(),
                JobRequest::WorkflowAdvance {
                    id: workflow.id.clone(),
                },
            )
            .await
            .unwrap();
        let cleanup = owner
            .durable_job(
                "notes".into(),
                JobRequest::RunOnce {
                    worker_id: "mixed-worker".into(),
                    claim_key: "cleanup".into(),
                },
            )
            .await
            .unwrap();
        assert!(
            matches!(&cleanup, JobResponse::Claim { job: Some(job) }
                if job.state == relay_core::durable_jobs::JobState::Completed),
            "unexpected workflow cleanup result {cleanup:?}"
        );
        let JobResponse::Workflow { workflow } = owner
            .durable_job(
                "notes".into(),
                JobRequest::WorkflowAdvance {
                    id: workflow.id.clone(),
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected workflow")
        };
        assert_eq!(workflow.state, WorkflowState::Completed);
        let page = owner.read_events(Some(cursor), filter, 8).await.unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].record_id, "workflow-document");
        let member = owner
            .reactive_versions(
                "notes".into(),
                predicate,
                page.cursor,
                vec!["workflow-document".into()],
            )
            .await
            .unwrap();
        assert!(matches!(member.as_deref(), Some([Some(_)])));
        println!(
            "{}",
            json!({"native":native,"mixed_join_ms":mixed_ms,"after_reopen_ms":resumed.elapsed().as_secs_f64()*1e3,"completed_steps":workflow.steps.len(),"replayed_document_events":page.events.len()})
        );
        reopened.close().await.unwrap();
    }
}

#[cfg(all(
    feature = "workflow-runtime",
    feature = "relayql",
    feature = "reactive-subscriptions"
))]
#[tokio::test]
async fn autonomous_application_recovers_and_replays_document_and_workflow() {
    use relay_core::durable_jobs::{
        JobRequest, JobResponse, WorkflowCursor, WorkflowState, WorkflowTickOptions,
    };
    use relay_core::persistent_memory::MemoryScope;
    use std::time::Instant;

    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = NativeDurability::Global;
        }
        let db = Database::open(options.clone()).await.unwrap();
        let key = seed(&db, "disk_ivf_int8").await;
        let owner = db.authenticate(&key).await.unwrap();
        let (_, other_key) = db.provision_tenant("other-shop".into()).await.unwrap();
        owner
            .persistent_memory(
                "notes".into(),
                MemoryScope::Shared,
                serde_json::from_value(json!({
                    "op":"remember","id":"adapter","mutation_id":"adapter","input":{
                        "category":"note","key":"adapter","text":"Adapter C is preferred",
                        "source":{"kind":"application","reference":"fixture"}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let watch: reactive_documents::ReactiveQuery = serde_json::from_value(json!({
            "collection":"notes","target":{"by":"key","id":"ticket"}
        }))
        .unwrap();
        let document_watch = watch.prepare().unwrap();
        let document_filter = document_watch.filter().clone();
        let document_cursor = owner
            .reactive_snapshot(document_watch)
            .await
            .unwrap()
            .cursor;
        let voice = owner
            .open_voice_session("voice".into(), "call".into(), 60)
            .await
            .unwrap();
        let spec = serde_json::from_value(json!({"op":"workflow_enqueue_observed","spec":{
            "idempotency_key":"app-workflow","steps":[
                {"key":"one","task":{"kind":"verify","payload":"ingested"}},
                {"key":"two","dependencies":["one"],"task":{"kind":"verify","payload":"indexed"}},
                {"key":"three","dependencies":["two"],"task":{"kind":"purge_expired_memory","limit":2}}
            ],"document":{"op":"insert","collection":"notes","document":{"id":"ticket","body":{"status":"ready"}}}
        }})).unwrap();
        let started = Instant::now();
        let (created,voice,derived,context) = tokio::join!(
            Box::pin(owner.durable_job("notes".into(),spec)),
            Box::pin(owner.commit_voice_turn(voice.fence,VoiceTurn{transcript:"Which adapter?".into(),generated:"Adapter C.".into()})),
            Box::pin(request(&owner,json!({"op":"rebuild","timeout_ms":10000}))),
            Box::pin(owner.intelligent_context(serde_json::from_value(json!({"memory_collection":"notes",
                "scope":"shared","sources":{"lexical":"adapter","structured":true},"recall":{"category":"note"},
                "execution":"adaptive","max_context_tokens":4096})).unwrap())),
        );
        let concurrent_ms = started.elapsed().as_secs_f64() * 1000.0;
        voice.unwrap();
        assert!(derived.unwrap()["state"]["ready"].as_bool().unwrap());
        assert_eq!(context.unwrap().context.records[0].record.id, "adapter");
        let JobResponse::Workflow { workflow } = created.unwrap() else {
            panic!("expected observed workflow")
        };
        let id = workflow.id;
        let initial = owner.workflow_watch_snapshot("notes", &id).await.unwrap();
        assert_eq!(initial.workflow.state, WorkflowState::Running);
        let tick_options = WorkflowTickOptions::new("application".into());
        let first = owner
            .advance_workflows("notes", &tick_options, &mut WorkflowCursor::default())
            .await
            .unwrap();
        assert_eq!(first.handled_jobs, 1);
        db.close().await.unwrap();

        let restarted = Instant::now();
        let db = Database::open(options).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        assert!(matches!(
            other.workflow_watch_snapshot("notes", &id).await,
            Err(Error::NotFound)
        ));
        let mut cursor = WorkflowCursor::default();
        let mut handled = 0;
        for _ in 0..8 {
            handled += owner
                .advance_workflows("notes", &tick_options, &mut cursor)
                .await
                .unwrap()
                .handled_jobs;
            let JobResponse::Workflow { workflow } = owner
                .durable_job(
                    "notes".into(),
                    JobRequest::WorkflowInspect { id: id.clone() },
                )
                .await
                .unwrap()
            else {
                panic!("expected status")
            };
            if workflow.state == WorkflowState::Completed {
                break;
            }
        }
        assert_eq!(handled, 2);
        let terminal = owner.workflow_watch_snapshot("notes", &id).await.unwrap();
        assert_eq!(terminal.workflow.state, WorkflowState::Completed);
        let workflow_events = owner
            .read_events(Some(initial.cursor), initial.filter, 64)
            .await
            .unwrap();
        assert!(!workflow_events.events.is_empty());
        assert!(
            workflow_events
                .events
                .iter()
                .all(ChangeEvent::is_workflow_status)
        );
        assert!(
            workflow_events
                .events
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
        let document_events = owner
            .read_events(Some(document_cursor), document_filter, 8)
            .await
            .unwrap();
        assert_eq!(document_events.events.len(), 1);
        let query_started = Instant::now();
        let query = owner
            .relayql(
                r#"SELECT status FROM notes WHERE status = "ready" LIMIT 8"#,
                16,
            )
            .await
            .unwrap();
        assert!(
            matches!(query.data,document_query::DocumentQueryData::ProjectedRecords{records}
            if records.len()==1 && records[0].id=="ticket")
        );
        println!(
            "{}",
            json!({"native":native,"concurrent_ms":concurrent_ms,"post_restart_ms":restarted.elapsed().as_secs_f64()*1000.0,
            "query_ms":query_started.elapsed().as_secs_f64()*1000.0,"handled_after_restart":handled,
            "workflow_events":workflow_events.events.len(),"document_events":document_events.events.len()})
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn true_dimension_geometry_reopens_with_exact_authority() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("geometry".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let definition = serde_json::from_value(json!({"op":"define_search_index","value":{
            "source":"vectors","model":"test-space","model_version":"1","dimensions":100,
            "max_records":64,"max_index_bytes":524288,"vector_storage":"disk_int8"
        }}))
        .unwrap();
        tenant
            .model_transact(COLLECTION.into(), vec![definition], None)
            .await
            .unwrap();
        let compact = |slot| {
            let mut mutation = record(slot);
            if let ModelMutation::PutVector { embedding, .. } = &mut mutation {
                embedding.values.truncate(100);
            }
            mutation
        };
        for after in [0, 16, 32, 48] {
            tenant
                .model_transact(
                    COLLECTION.into(),
                    (after..after + 16).map(compact).collect(),
                    None,
                )
                .await
                .unwrap();
        }
        assert!(
            request(&tenant, json!({"op":"rebuild"})).await.unwrap()["state"]["ready"]
                .as_bool()
                .unwrap()
        );
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let mut request_body = query(false);
        request_body["query"]["vector"]["embedding"]
            .as_array_mut()
            .unwrap()
            .truncate(100);
        let disk = request(&tenant, request_body.clone()).await.unwrap();
        assert_eq!(disk["plan"], "disk_int8_rerank");
        assert!(disk["incomplete"].as_bool().unwrap());
        request_body["query"]["require_complete"] = json!(true);
        let exact = request(&tenant, request_body).await.unwrap();
        assert_eq!(disk["hits"], exact["hits"]);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn disk_modes_reopen_rerank_authority_and_fall_back_on_corruption() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        for codec in ["disk_int8", "disk_float16"] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("store");
            let mut options = Options::new(root.clone());
            options.native_storage = native;
            let db = Database::open(options.clone()).await.unwrap();
            let token = seed(&db, codec).await;
            let t = db.authenticate(&token).await.unwrap();
            let exact = request(&t, query(true)).await.unwrap();
            assert_eq!(exact["eligible"], 54);
            let build = request(&t, json!({"op":"rebuild"})).await.unwrap();
            assert!(build["state"]["ready"].as_bool().unwrap());
            assert_eq!(build["state"]["vectors"], 64);
            assert_eq!(build["state"]["retained_bytes"], 0);
            let path = path_in(&root);
            assert_eq!(
                fs::metadata(&path).unwrap().len(),
                build["state"]["persistent_bytes"]
            );
            assert!(matches!(
                request(
                    &db.authenticate(&db.provision_tenant("denied".into()).await.unwrap().1)
                        .await
                        .unwrap(),
                    query(false)
                )
                .await,
                Err(Error::NotFound)
            ));
            db.close().await.unwrap();

            // Simulate an interrupted rebuild that never reached publication.
            let orphan = path.with_extension("building");
            fs::write(&orphan, b"unfinished").unwrap();
            let db = Database::open(options).await.unwrap();
            let t = db.authenticate(&token).await.unwrap();
            let disk = request(&t, query(false)).await.unwrap();
            assert_eq!(disk["plan"], format!("{codec}_rerank"));
            assert_eq!(disk["hits"], exact["hits"]);
            assert_eq!(disk["eligible"], exact["eligible"]);
            assert_eq!(disk["approximate"], true);
            assert_eq!(disk["incomplete"], true);
            assert_eq!(disk["plan_details"]["reason"], "disk_candidates");
            request(&t, json!({"op":"verify"})).await.unwrap();
            #[cfg(unix)]
            let inode = fs::metadata(&path).unwrap().ino();
            request(&t, json!({"op":"rebuild"})).await.unwrap();
            assert!(!orphan.exists());
            #[cfg(unix)]
            assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
            // A foreground query validates every block before returning hits.
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(4096 + 36 + 7)).unwrap();
            file.write_all(&[0xff]).unwrap();
            drop(file);
            assert!(request(&t, json!({"op":"verify"})).await.is_err());
            let fallback = request(&t, query(false)).await.unwrap();
            assert_eq!(fallback["hits"], exact["hits"]);
            assert_eq!(fallback["approximate"], false);
            assert_eq!(fallback["plan_details"]["fallback"], "disk_unavailable");
            request(&t, json!({"op":"release"})).await.unwrap();
            assert!(!path.exists());
            db.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn changed_watermark_and_failed_build_never_publish_old_results() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(temp.path())).await.unwrap();
    let key = seed(&db, "disk_int8").await;
    let t = db.authenticate(&key).await.unwrap();
    request(&t, json!({"op":"rebuild"})).await.unwrap();
    let path = path_in(temp.path());
    let published = fs::read(&path).unwrap();
    let original = request(&t, query(false)).await.unwrap();
    let mut impossible = query(false);
    impossible["query"]["expected_watermark"] = original["watermark"].clone();
    t.model_transact(COLLECTION.into(), vec![record(64)], Some("extra".into()))
        .await
        .unwrap();
    assert!(matches!(
        request(&t, impossible).await,
        Err(Error::ResyncRequired)
    ));
    assert!(matches!(
        request(&t, json!({"op":"rebuild"})).await,
        Err(Error::Overloaded)
    ));
    assert_eq!(fs::read(&path).unwrap(), published);
    assert!(!path.with_extension("building").exists());
    t.model_transact(
        COLLECTION.into(),
        vec![ModelMutation::DeleteVector("point-0001".into())],
        Some("delete".into()),
    )
    .await
    .unwrap();
    let fallback = request(&t, query(false)).await.unwrap();
    assert_eq!(fallback["approximate"], false);
    assert_eq!(
        fallback["plan_details"]["fallback"],
        "index_refresh_required"
    );
    assert_ne!(fallback["hits"][0]["id"], "point-0001");
    assert!(
        !request(&t, json!({"op":"status"})).await.unwrap()["state"]["ready"]
            .as_bool()
            .unwrap()
    );
    request(&t, json!({"op":"rebuild"})).await.unwrap();
    let rebuilt = request(&t, query(false)).await.unwrap();
    assert_eq!(rebuilt["hits"], fallback["hits"]);
    db.purge_tenant("shop".into()).await.unwrap();
    assert!(!path.exists());
    db.close().await.unwrap();
}

fn ivf_vector(slot: usize) -> ModelMutation {
    let ModelMutation::PutVector {
        mut embedding,
        properties,
    } = record(slot)
    else {
        unreachable!()
    };
    embedding.values.fill(0.0);
    embedding.values[slot / 32] = 1.0;
    embedding.values[64 + slot % 7] = (slot % 32) as f32 * 0.003;
    ModelMutation::PutVector {
        embedding,
        properties,
    }
}

#[tokio::test]
async fn ivf_prunes_postings_reranks_and_validates_after_reopen() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let temp = tempfile::tempdir().unwrap();
        let mut cfg = Options::new(temp.path());
        cfg.native_storage = native;
        let db = Database::open(cfg.clone()).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        let mut spec = json!({"op":"define_search_index","value":{
            "source":"vectors","model":"test-space","model_version":"1","dimensions":384,
            "metric":"euclidean","max_records":256,"max_index_bytes":16777216,
            "vector_storage":"disk_ivf_int8"
        }});
        assert!(matches!(
            t.model_transact(
                COLLECTION.into(),
                vec![serde_json::from_value(spec.clone()).unwrap()],
                None
            )
            .await,
            Err(Error::Invalid(_))
        ));
        spec["value"]["metric"] = "cosine".into();
        t.model_transact(
            COLLECTION.into(),
            vec![serde_json::from_value(spec).unwrap()],
            None,
        )
        .await
        .unwrap();
        for batch in (0..256).step_by(16) {
            t.model_transact(
                COLLECTION.into(),
                (batch..batch + 16).map(ivf_vector).collect(),
                None,
            )
            .await
            .unwrap();
        }
        let exact = request(&t, query(true)).await.unwrap();
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        let path = path_in(temp.path());
        let original = fs::read(&path).unwrap();
        assert_eq!(&original[..8], b"RLYVQ002");
        fs::write(path.with_extension("building"), b"interrupted publication").unwrap();
        fs::write(path.with_extension("postings"), b"interrupted spool").unwrap();
        db.close().await.unwrap();

        let db = Database::open(cfg).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        assert_eq!(
            request(&t, json!({"op":"status"})).await.unwrap()["state"]["ready"],
            true
        );
        #[cfg(unix)]
        let inode = fs::metadata(&path).unwrap().ino();
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        assert!(!path.with_extension("building").exists());
        assert!(!path.with_extension("postings").exists());
        #[cfg(unix)]
        assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
        let mut bounded = query(false);
        bounded["query"]["disk_probes"] = 1.into();
        let result = request(&t, bounded.clone()).await.unwrap();
        assert_eq!(result["plan"], "disk_ivf_int8_rerank");
        assert_eq!(result["incomplete"], true);
        let plan = &result["plan_details"]["disk"];
        assert_eq!(plan["lists_scanned"], 1);
        assert_eq!(plan["rows_total"], 256);
        assert!(plan["rows_scanned"].as_u64().unwrap() < 256);
        assert!(plan["bytes_read"].as_u64().unwrap() < original.len() as u64);
        assert!(!result["hits"].as_array().unwrap().is_empty());
        let mut all = bounded.clone();
        all["query"]["disk_probes"] = 128.into();
        assert_eq!(
            request(&t, all.clone()).await.unwrap()["hits"],
            exact["hits"]
        );
        let mut too_small = bounded.clone();
        too_small["query"]["max_scan"] = 1.into();
        assert!(request(&t, too_small.clone()).await.is_err());
        too_small["query"]["filter"] = json!({"ids":["point-0001"]});
        let exact_lookup = request(&t, too_small).await.unwrap();
        assert_eq!(exact_lookup["hits"][0]["id"], "point-0001");
        assert_eq!(exact_lookup["approximate"], false);
        bounded["query"]["disk_probes"] = 129.into();
        assert!(matches!(request(&t, bounded).await, Err(Error::Invalid(_))));
        let (_, unauthorized) = db.provision_tenant("other".into()).await.unwrap();
        assert!(matches!(
            request(&db.authenticate(&unauthorized).await.unwrap(), all.clone()).await,
            Err(Error::NotFound)
        ));

        // Check both routing metadata and selected posting contents on read.
        for offset in [4096 + 52, original.len() - 1] {
            let mut corrupt = original.clone();
            corrupt[offset] ^= 1;
            fs::write(&path, corrupt).unwrap();
            assert!(request(&t, json!({"op":"verify"})).await.is_err());
            let fallback = request(&t, all.clone()).await.unwrap();
            assert_eq!(fallback["hits"], exact["hits"]);
            assert_eq!(fallback["plan_details"]["fallback"], "disk_unavailable");
        }
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        assert!(!path.with_extension("building").exists());
        assert!(!path.with_extension("postings").exists());
        assert_eq!(fs::read(&path).unwrap(), original);
        request(&t, json!({"op":"verify"})).await.unwrap();
        let (mutation, concurrent) = tokio::join!(
            t.model_transact(
                COLLECTION.into(),
                vec![ModelMutation::DeleteVector("point-0001".into())],
                None,
            ),
            request(&t, all.clone()),
        );
        mutation.unwrap();
        let concurrent = concurrent.unwrap();
        let current = request(&t, all.clone()).await.unwrap();
        assert_eq!(current["plan"], "disk_ivf_int8_rerank");
        assert_eq!(
            current["plan_details"]["disk"]["overlay"]["journal_entries"],
            1
        );
        assert!(
            current["hits"]
                .as_array()
                .unwrap()
                .iter()
                .all(|x| x["id"] != "point-0001")
        );
        if concurrent["watermark"] == result["watermark"] {
            assert_eq!(concurrent["hits"], exact["hits"]);
        } else {
            assert_eq!(concurrent["watermark"], current["watermark"]);
            assert_eq!(concurrent["hits"], current["hits"]);
        }
        let rebuilt = request(&t, json!({"op":"rebuild"})).await.unwrap();
        assert_eq!(rebuilt["state"]["indexed_watermark"], current["watermark"]);
        assert_eq!(request(&t, all).await.unwrap()["hits"], current["hits"]);
        request(&t, json!({"op":"release"})).await.unwrap();
        assert!(!path.exists());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn ivf_publishes_bounded_mutations_and_recovers_delta_corruption() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let temp = tempfile::tempdir().unwrap();
        let mut cfg = Options::new(temp.path());
        cfg.native_storage = native;
        let db = Database::open(cfg.clone()).await.unwrap();
        let (_, token) = db.provision_tenant("delta".into()).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        let spec = serde_json::from_value(json!({"op":"define_search_index","value":{
            "source":"vectors","model":"test-space","model_version":"1","dimensions":384,
            "metric":"cosine","max_records":256,"max_index_bytes":16777216,
            "vector_storage":"disk_ivf_int8"
        }}))
        .unwrap();
        t.model_transact(COLLECTION.into(), vec![spec], None)
            .await
            .unwrap();
        for batch in (0..128).step_by(16) {
            t.model_transact(
                COLLECTION.into(),
                (batch..batch + 16).map(ivf_vector).collect(),
                None,
            )
            .await
            .unwrap();
        }
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        let base = path_in(temp.path());
        let original = fs::read(&base).unwrap();
        let base_watermark =
            request(&t, json!({"op":"status"})).await.unwrap()["state"]["indexed_watermark"]
                .clone();
        let delta = base.with_extension("vq-delta");
        let pending = base.with_extension("vq-delta-building");
        assert!(!delta.exists());

        let ModelMutation::PutVector { mut embedding, .. } = ivf_vector(0) else {
            unreachable!()
        };
        embedding.id = "aaa-inserted".into();
        let mut updated = ivf_vector(80);
        if let ModelMutation::PutVector {
            embedding,
            properties,
        } = &mut updated
        {
            embedding.id = "point-0000".into();
            *properties = json!({"valid_until":10});
        }
        t.model_transact(
            COLLECTION.into(),
            vec![
                ModelMutation::PutVector {
                    embedding,
                    properties: json!({}),
                },
                updated,
                ModelMutation::DeleteVector("point-0001".into()),
            ],
            Some("delta-1".into()),
        )
        .await
        .unwrap();
        assert_eq!(
            request(&t, json!({"op":"status"})).await.unwrap()["state"]["ready"],
            false
        );
        let exact = request(&t, query(true)).await.unwrap();
        assert_eq!(exact["hits"][0]["id"], "aaa-inserted");
        assert!(
            exact["hits"]
                .as_array()
                .unwrap()
                .iter()
                .all(|h| { h["id"] != "point-0000" && h["id"] != "point-0001" })
        );
        let mut all = query(false);
        all["query"]["disk_probes"] = 128.into();
        fs::write(&pending, b"interrupted delta").unwrap();
        let served = request(&t, all.clone()).await.unwrap();
        assert_eq!(served["plan"], "disk_ivf_int8_rerank");
        assert_eq!(served["watermark"], exact["watermark"]);
        assert_eq!(served["hits"], exact["hits"]);
        assert_eq!(served["incomplete"], true);
        assert_eq!(
            served["plan_details"]["disk"]["overlay"],
            json!({"base_watermark":base_watermark,"touched_records":3,"journal_entries":3})
        );
        assert!(!delta.exists());
        assert!(matches!(
            request(&t, json!({"op":"verify"})).await,
            Err(Error::ResyncRequired)
        ));
        let (rebuilt, concurrent) = tokio::join!(
            request(&t, json!({"op":"rebuild"})),
            request(&t, all.clone()),
        );
        let rebuilt = rebuilt.unwrap();
        let concurrent = concurrent.unwrap();
        assert_eq!(concurrent["watermark"], exact["watermark"]);
        assert_eq!(concurrent["hits"], exact["hits"]);
        assert_eq!(concurrent["plan"], "disk_ivf_int8_rerank");
        assert_eq!(rebuilt["state"]["indexed_watermark"], exact["watermark"]);
        assert_eq!(rebuilt["state"]["vectors"], 128);
        assert_eq!(fs::read(&base).unwrap(), original);
        assert!(fs::metadata(&delta).unwrap().len() < 4096);

        let patched = request(&t, all.clone()).await.unwrap();
        assert_eq!(patched["plan"], "disk_ivf_int8_rerank");
        assert_eq!(patched["hits"], exact["hits"]);
        assert_eq!(
            patched["plan_details"]["disk"]["overlay"]["journal_entries"],
            0
        );
        let mut scoped = all.clone();
        scoped["query"]["filter"] = json!({"ids":["point-0001"]});
        assert_eq!(request(&t, scoped).await.unwrap()["hits"], json!([]));
        let ModelMutation::PutVector { mut embedding, .. } = ivf_vector(0) else {
            unreachable!()
        };
        embedding.id = "aaa-inserted".into();
        embedding
            .metadata
            .insert("evidence".into(), "source/updated".into());
        t.model_transact(
            COLLECTION.into(),
            vec![ModelMutation::PutVector {
                embedding,
                properties: json!({"valid_from":5}),
            }],
            Some("metadata-only".into()),
        )
        .await
        .unwrap();
        let exact = request(&t, query(true)).await.unwrap();
        let updated = request(&t, all.clone()).await.unwrap();
        assert_eq!(updated["hits"], exact["hits"]);
        assert_eq!(updated["hits"][0]["evidence"], "source/updated");
        assert_eq!(updated["hits"][0]["valid_from"], 5);
        assert_eq!(
            updated["plan_details"]["disk"]["overlay"]["journal_entries"],
            1
        );
        fs::write(&pending, b"interrupted delta").unwrap();
        db.close().await.unwrap();

        let db = Database::open(cfg).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        let recovered = request(&t, all.clone()).await.unwrap();
        assert_eq!(recovered["hits"], exact["hits"]);
        assert_eq!(recovered["watermark"], exact["watermark"]);
        assert_eq!(
            recovered["plan_details"]["disk"]["overlay"]["journal_entries"],
            1
        );
        assert!(matches!(
            request(&t, json!({"op":"verify"})).await,
            Err(Error::ResyncRequired)
        ));
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        request(&t, json!({"op":"verify"})).await.unwrap();
        assert!(!pending.exists());
        let mut damaged = fs::read(&delta).unwrap();
        let last = damaged.last_mut().unwrap();
        *last ^= 0xff;
        fs::write(&delta, damaged).unwrap();
        assert!(request(&t, json!({"op":"verify"})).await.is_err());
        let fallback = request(&t, all.clone()).await.unwrap();
        assert_eq!(fallback["plan_details"]["fallback"], "disk_unavailable");
        assert_eq!(fallback["hits"], exact["hits"]);
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        assert!(!delta.exists());
        request(&t, json!({"op":"verify"})).await.unwrap();

        // More mutations than the retained journal requires a fresh base.
        for batch in 0..9 {
            t.model_transact(
                COLLECTION.into(),
                (0..16).map(|i| ivf_vector(i + 2)).collect(),
                Some(format!("overflow-{batch}")),
            )
            .await
            .unwrap();
        }
        let exhausted = request(&t, all.clone()).await.unwrap();
        assert_eq!(
            exhausted["plan_details"]["fallback"],
            "index_refresh_required"
        );
        assert_eq!(
            exhausted["hits"],
            request(&t, query(true)).await.unwrap()["hits"]
        );
        request(&t, json!({"op":"rebuild"})).await.unwrap();
        assert!(!delta.exists());
        assert_eq!(
            request(&t, all).await.unwrap()["hits"],
            request(&t, query(true)).await.unwrap()["hits"]
        );
        request(&t, json!({"op":"release"})).await.unwrap();
        assert!(!base.exists());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn authoritative_backup_recovers_with_a_fresh_derived_generation() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(temp.path().join("store")))
        .await
        .unwrap();
    let credential = seed(&db, "disk_int8").await;
    let tenant = db.authenticate(&credential).await.unwrap();
    request(&tenant, json!({"op":"rebuild"})).await.unwrap();
    let original = request(&tenant, query(false)).await.unwrap();
    let archive = temp.path().join("archive");
    db.backup(archive.clone()).await.unwrap();

    let destination = temp.path().join("restored");
    Database::restore_backup(archive, destination.clone())
        .await
        .unwrap();
    assert!(!destination.join("derived-vector-v1").exists());
    let restored = Database::open(Options::new(&destination)).await.unwrap();
    let tenant = restored.authenticate(&credential).await.unwrap();
    assert_eq!(
        request(&tenant, json!({"op":"status"})).await.unwrap()["state"]["ready"],
        false,
    );
    let exact = request(&tenant, query(false)).await.unwrap();
    assert_eq!(exact["plan_details"]["fallback"], "disk_unavailable");
    assert_eq!(exact["hits"], original["hits"]);
    request(&tenant, json!({"op":"rebuild"})).await.unwrap();
    let disk = request(&tenant, query(false)).await.unwrap();
    assert_eq!(disk["plan"], "disk_int8_rerank");
    assert_eq!(disk["hits"], original["hits"]);
    restored.close().await.unwrap();

    let moved = temp.path().join("moved");
    fs::rename(destination, &moved).unwrap();
    let db = Database::open(Options::new(&moved)).await.unwrap();
    let tenant = db.authenticate(&credential).await.unwrap();
    let path = path_in(&moved);
    let exact = request(&tenant, query(false)).await.unwrap();
    assert_eq!(exact["plan_details"]["fallback"], "disk_unavailable");
    assert_eq!(exact["hits"], original["hits"]);
    request(&tenant, json!({"op":"release"})).await.unwrap();
    assert!(!path.exists());
    db.close().await.unwrap();
}
