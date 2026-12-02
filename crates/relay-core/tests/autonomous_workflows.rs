#![cfg(feature = "workflow-runtime")]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use relay_core::{
    Database, Document, Error, Mutation, Options, Role, Tenant,
    durable_jobs::{
        JobRequest, JobResponse, JobState, JobTask, WORKFLOW_STATUS_TOPIC, Workflow,
        WorkflowCursor, WorkflowScheduleControl, WorkflowScheduleSpec, WorkflowScheduleState,
        WorkflowState, WorkflowStepSpec, WorkflowTickOptions,
    },
};
use serde_json::{Value, json};

const COLLECTION: &str = "notes";

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

async fn job(tenant: &Tenant<'_>, request: Value) -> JobResponse {
    tenant
        .durable_job(COLLECTION.into(), serde_json::from_value(request).unwrap())
        .await
        .unwrap()
}

fn workflow(response: JobResponse) -> Workflow {
    let JobResponse::Workflow { workflow } = response else {
        panic!("expected workflow");
    };
    *workflow
}

async fn scenario(mut options: Options, native: bool) {
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("automation".into()).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    let start = now() + 300;
    let request = json!({
        "op":"workflow_enqueue_observed",
        "spec": {
            "idempotency_key":"attached",
            "document": {"op":"insert","collection":"notes","document":{"id":"published","body":{"stage":"ready"}}},
            "steps":[
                {"key":"root","run_at_ms":start,"task":{"kind":"verify","payload":{"owner":"test"}}},
                {"key":"left","dependencies":["root"],"task":{"kind":"verify","payload":{"side":1}}},
                {"key":"right","dependencies":["root"],"task":{"kind":"verify","payload":{"side":2}}},
                {"key":"join","dependencies":["left","right"],"task":{"kind":"verify","payload":{"join":true}}}
            ]
        }
    });
    let before = owner.event_head().await.unwrap();
    let created = workflow(job(&owner, request.clone()).await);
    let snapshot = owner
        .workflow_watch_snapshot(COLLECTION, &created.id)
        .await
        .unwrap();
    assert_eq!(snapshot.workflow, created);
    assert_eq!(snapshot.cursor.sequence, before.sequence + 2);
    let page = owner
        .read_events(Some(before), snapshot.filter.clone(), 8)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert!(page.events[0].is_workflow_status());
    assert_eq!(page.events[0].conversation_id.as_deref(), Some("running"));
    assert_eq!(page.events[0].record_id, created.id);
    assert!(
        owner
            .get(COLLECTION.into(), "published".into())
            .await
            .unwrap()
            .is_some()
    );
    let mut runtime = WorkflowTickOptions::new("first-runtime".into());
    runtime.batch_reconciliation = true;
    assert_eq!(
        owner
            .advance_workflows(COLLECTION, &runtime, &mut WorkflowCursor::default())
            .await
            .unwrap()
            .handled_jobs,
        0,
    );
    let reader = db
        .issue_credential(
            "automation".into(),
            "default".into(),
            Role::Reader,
            Some(COLLECTION.into()),
            60,
        )
        .await
        .unwrap();
    let reader = db.authenticate(&reader.api_key).await.unwrap();
    assert!(
        reader
            .workflow_watch_snapshot(COLLECTION, &created.id)
            .await
            .is_ok()
    );
    assert!(matches!(
        reader
            .advance_workflows(COLLECTION, &runtime, &mut WorkflowCursor::default())
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        reader.workflow_watch_snapshot("other", &created.id).await,
        Err(Error::Forbidden)
    ));
    let (_, other_key) = db.provision_tenant("unrelated".into()).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    assert!(matches!(
        other.workflow_watch_snapshot(COLLECTION, &created.id).await,
        Err(Error::NotFound)
    ));
    tokio::time::sleep(Duration::from_millis((start - now()).max(0) as u64 + 2)).await;
    let lease = job(
        &owner,
        json!({"op":"claim","worker_id":"interrupted","claim_key":"interrupted","lease_ms":20}),
    )
    .await;
    let JobResponse::Claim { job: Some(leased) } = lease else {
        panic!("due root not leased")
    };
    assert_eq!(leased.workflow_id.as_deref(), Some(created.id.as_str()));
    let expiry = leased.lease.unwrap().expires_at_ms;
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    tokio::time::sleep(Duration::from_millis((expiry - now()).max(0) as u64 + 2)).await;
    let mut a = WorkflowCursor::default();
    let mut b = WorkflowCursor::default();
    let mut competing = WorkflowTickOptions::new("second-runtime".into());
    competing.batch_reconciliation = true;
    let mut handled = 0;
    let mut reclaimed = 0;
    for _ in 0..20 {
        let (x, y) = tokio::join!(
            Box::pin(owner.advance_workflows(COLLECTION, &runtime, &mut a)),
            Box::pin(owner.advance_workflows(COLLECTION, &competing, &mut b)),
        );
        for tick in [x, y] {
            match tick {
                Ok(tick) => {
                    assert!(tick.scanned_workflows <= 8);
                    assert!(tick.handled_jobs + tick.reclaimed_leases <= 1);
                    handled += tick.handled_jobs;
                    reclaimed += tick.reclaimed_leases;
                }
                Err(Error::Overloaded | Error::VersionConflict) => {}
                Err(error) => panic!("automatic reconciliation failed: {error:?}"),
            }
        }
        if workflow(job(&owner, json!({"op":"workflow_inspect","id":created.id})).await).state
            == WorkflowState::Completed
        {
            break;
        }
    }
    let finished = workflow(job(&owner, json!({"op":"workflow_inspect","id":created.id})).await);
    assert_eq!(finished.state, WorkflowState::Completed);
    assert_eq!(handled, 4);
    assert_eq!(reclaimed, 1);
    assert!(
        finished
            .steps
            .iter()
            .all(|step| step.state == JobState::Completed)
    );
    assert_eq!(
        finished
            .steps
            .iter()
            .find(|step| step.key == "root")
            .unwrap()
            .attempts,
        2
    );
    let replay = owner
        .read_events(Some(snapshot.cursor), snapshot.filter.clone(), 8)
        .await
        .unwrap();
    assert_eq!(replay.events.len(), 3);
    assert!(replay.events.iter().all(|event| event.is_workflow_status()));
    assert!(
        replay
            .events
            .windows(2)
            .all(|w| w[0].sequence < w[1].sequence)
    );
    assert_eq!(
        replay.events.last().unwrap().conversation_id.as_deref(),
        Some("completed")
    );
    assert_eq!(workflow(job(&owner, request.clone()).await), finished);
    assert!(
        owner
            .read_events(Some(replay.cursor.clone()), snapshot.filter.clone(), 8)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    // The generic topic index includes application-authored topics as well.
    // Only the system-authored operation carries workflow status.
    owner
        .transact(vec![Mutation::Upsert {
            collection: COLLECTION.into(),
            document: Document {
                id: created.id.clone(),
                body: json!({"topic":WORKFLOW_STATUS_TOPIC,"conversation_id":"cancelled"}),
            },
        }])
        .await
        .unwrap();
    let topic_only = owner
        .read_events(Some(replay.cursor), snapshot.filter.clone(), 8)
        .await
        .unwrap();
    assert_eq!(topic_only.events.len(), 1);
    assert!(!topic_only.events[0].is_workflow_status());
    let root_id = finished
        .steps
        .iter()
        .find(|step| step.key == "root")
        .unwrap()
        .job_id
        .clone();
    assert!(
        matches!(job(&owner, json!({"op":"inspect","id":root_id})).await, JobResponse::Record { job } if job.result.is_some())
    );
    let standalone_spec = json!({"op":"enqueue","spec":{"idempotency_key":"standalone",
        "task":{"kind":"verify","payload":{"terminal":true}}}});
    let JobResponse::Record { job: standalone } = job(&owner, standalone_spec.clone()).await else {
        panic!("expected standalone job");
    };
    let standalone_receipt =
        json!({"op":"run_once","worker_id":"local","claim_key":"retained-receipt"});
    assert!(matches!(job(&owner, standalone_receipt.clone()).await,
        JobResponse::Claim { job: Some(job) } if job.id == standalone.id && job.result.is_some()));
    let active = job(
        &owner,
        json!({"op":"enqueue","spec":{"idempotency_key":"active",
        "run_at_ms":now()+60_000,"task":{"kind":"verify","payload":"live"}}}),
    )
    .await;
    let JobResponse::Record { job: active } = active else {
        panic!("expected active job")
    };
    tokio::time::sleep(Duration::from_millis(1_020)).await;
    let mut cleanup = WorkflowTickOptions::new("retainer".into());
    cleanup.retain_terminal_ms = Some(1_000);
    let tick = owner
        .advance_workflows(COLLECTION, &cleanup, &mut WorkflowCursor::default())
        .await
        .unwrap();
    assert_eq!((tick.retired_workflows, tick.retired_jobs), (1, 5));
    let retired = workflow(job(&owner, request.clone()).await);
    assert_eq!(retired.id, finished.id);
    assert_eq!(retired.state, finished.state);
    assert!(retired.terminal_payloads_retired_at_ms.is_some());
    assert!(
        matches!(job(&owner, json!({"op":"inspect","id":root_id})).await,
        JobResponse::Record { job } if job.terminal_payloads_retired_at_ms.is_some() && job.result.is_none()
            && matches!(job.task,JobTask::Verify { payload: Value::Null }))
    );
    assert!(matches!(job(&owner, standalone_spec).await,
        JobResponse::Record { job } if job.id == standalone.id
            && job.terminal_payloads_retired_at_ms.is_some()));
    assert!(matches!(job(&owner, standalone_receipt).await,
        JobResponse::Claim { job: Some(job) } if job.id == standalone.id && job.result.is_none()));
    assert!(
        matches!(job(&owner, json!({"op":"inspect","id":active.id})).await,
        JobResponse::Record { job } if job.terminal_payloads_retired_at_ms.is_none()
            && matches!(&job.task, JobTask::Verify { payload } if payload == "live"))
    );
    assert!(
        owner
            .read_events(Some(topic_only.cursor), snapshot.filter, 8)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn autonomous_workflows_reclaim_restart_replay_and_retire() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        Box::pin(scenario(Options::new(root.path()), native)).await;
    }
}

#[tokio::test]
async fn batched_completion_preserves_fences_status_and_recovery() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        for batched in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut options = Options::new(root.path());
            options.native_storage = native;
            #[cfg(feature = "native-shared-wal")]
            if native {
                options.native_durability = relay_core::NativeDurability::Global;
            }
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("batched".into()).await.unwrap();
            let owner = db.authenticate(&key).await.unwrap();
            let created_at = owner.event_head().await.unwrap();
            let submitted = workflow(job(&owner, json!({
                "op":"workflow_enqueue_observed",
                "spec":{"idempotency_key":"diamond","steps":[
                    {"key":"root","task":{"kind":"verify","payload":1}},
                    {"key":"left","dependencies":["root"],"task":{"kind":"verify","payload":2}},
                    {"key":"right","dependencies":["root"],"task":{"kind":"verify","payload":3}},
                    {"key":"join","dependencies":["left","right"],"task":{"kind":"verify","payload":4}}
                ]}
            })).await);
            #[cfg(feature = "native-shared-wal")]
            let transactions = || {
                db.native_durability_stats()
                    .into_iter()
                    .map(|group| group.stats.logical_transactions)
                    .sum::<u64>()
            };
            #[cfg(feature = "native-shared-wal")]
            let before = transactions();
            let mut runtime = WorkflowTickOptions::new("worker".into());
            runtime.batch_reconciliation = batched;
            let mut cursor = WorkflowCursor::default();
            let mut progress = 0;
            for _ in 0..12 {
                let tick = owner
                    .advance_workflows(COLLECTION, &runtime, &mut cursor)
                    .await
                    .unwrap();
                progress += tick.handled_jobs;
                if progress == 4 {
                    break;
                }
            }
            assert_eq!(progress, 4);
            #[cfg(feature = "native-shared-wal")]
            if native {
                assert_eq!(transactions() - before, if batched { 8 } else { 11 });
            }
            db.close().await.unwrap();
            let db = Database::open(options).await.unwrap();
            let owner = db.authenticate(&key).await.unwrap();
            let recovered = owner
                .workflow_watch_snapshot(COLLECTION, &submitted.id)
                .await
                .unwrap();
            assert_eq!(recovered.workflow.state, WorkflowState::Completed);
            assert_eq!(recovered.workflow.steps.len(), 4);
            for step in &recovered.workflow.steps {
                assert_eq!(step.state, JobState::Completed);
                assert_eq!(step.attempts, 1);
                let stale = owner
                    .durable_job(
                        COLLECTION.into(),
                        JobRequest::Complete {
                            id: step.job_id.clone(),
                            generation: 1,
                            result: json!({"wrong":"stale completion"}),
                        },
                    )
                    .await;
                assert!(matches!(stale, Err(Error::VersionConflict)));
            }
            let page = owner
                .read_events(Some(created_at), recovered.filter, 8)
                .await
                .unwrap();
            let states: Vec<_> = page
                .events
                .iter()
                .map(|event| event.conversation_id.as_deref())
                .collect();
            assert_eq!(
                states,
                [
                    Some("running"),
                    Some("running"),
                    Some("running"),
                    Some("completed")
                ]
            );
            db.close().await.unwrap();
        }
    }
}

fn schedule(key: &str, at: i64, interval: Option<i64>) -> WorkflowScheduleSpec {
    WorkflowScheduleSpec {
        idempotency_key: key.into(),
        first_at_ms: at,
        interval_ms: interval,
        observe_status: false,
        steps: vec![WorkflowStepSpec {
            key: "verify".into(),
            dependencies: Vec::new(),
            task: JobTask::Verify {
                payload: json!({"scheduled":true}),
            },
            run_at_ms: None,
            priority: 0,
            max_attempts: 2,
            retry_delay_ms: 0,
        }],
    }
}

async fn schedules_recover(options: Options) {
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("schedules".into()).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    let first_at = now() - 3_600_000;
    let interval = 60_000;
    let spec = schedule("hour-missed", first_at, Some(interval));
    let initial = owner
        .schedule_workflow(COLLECTION, spec.clone())
        .await
        .unwrap();
    assert_eq!(
        initial,
        owner
            .schedule_workflow(COLLECTION, spec.clone())
            .await
            .unwrap()
    );
    assert!(matches!(
        owner
            .schedule_workflow(COLLECTION, schedule("hour-missed", first_at, None))
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        owner
            .schedule_workflow(COLLECTION, schedule("invalid", 0, Some(1)))
            .await,
        Err(Error::Invalid(_))
    ));
    let reader = db
        .issue_credential(
            "schedules".into(),
            "default".into(),
            Role::Reader,
            Some(COLLECTION.into()),
            60,
        )
        .await
        .unwrap();
    let reader = db.authenticate(&reader.api_key).await.unwrap();
    assert_eq!(
        reader
            .inspect_workflow_schedule(COLLECTION, &initial.id)
            .await
            .unwrap(),
        initial
    );
    assert!(matches!(
        reader
            .control_workflow_schedule(COLLECTION, &initial.id, WorkflowScheduleControl::Cancel)
            .await,
        Err(Error::Forbidden)
    ));
    let runtime = WorkflowTickOptions::new("schedule-worker".into());
    let paused = owner
        .control_workflow_schedule(COLLECTION, &initial.id, WorkflowScheduleControl::Pause)
        .await
        .unwrap();
    assert_eq!(paused.state, WorkflowScheduleState::Paused);
    assert_eq!(
        owner
            .advance_workflows(COLLECTION, &runtime, &mut WorkflowCursor::default())
            .await
            .unwrap()
            .scheduled_workflows,
        0
    );
    owner
        .control_workflow_schedule(COLLECTION, &initial.id, WorkflowScheduleControl::Resume)
        .await
        .unwrap();
    let (mut a, mut b) = (WorkflowCursor::default(), WorkflowCursor::default());
    let (left, right) = tokio::join!(
        Box::pin(owner.advance_workflows(COLLECTION, &runtime, &mut a)),
        Box::pin(owner.advance_workflows(COLLECTION, &runtime, &mut b)),
    );
    for result in [left, right] {
        if let Err(error) = result {
            assert!(
                matches!(error, Error::Overloaded | Error::VersionConflict),
                "{error:?}"
            );
        }
    }
    let recurrent = owner
        .inspect_workflow_schedule(COLLECTION, &initial.id)
        .await
        .unwrap();
    let slot = recurrent
        .last_slot_ms
        .expect("a due generation was persisted");
    assert!((now() - interval..=now()).contains(&slot));
    assert_eq!((slot - first_at) % interval, 0);
    assert_eq!(recurrent.next_at_ms, Some(slot + interval));
    let JobResponse::Page { jobs, .. } = owner
        .durable_job(
            COLLECTION.into(),
            JobRequest::List {
                after: None,
                limit: 8,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected job page")
    };
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].workflow_id, recurrent.last_workflow_id);

    let one_shot = owner
        .schedule_workflow(COLLECTION, schedule("once", 0, None))
        .await
        .unwrap();
    let control = owner
        .control_workflow_schedule(COLLECTION, &initial.id, WorkflowScheduleControl::Cancel)
        .await
        .unwrap();
    assert_eq!(control.state, WorkflowScheduleState::Cancelled);
    assert_eq!(control.next_at_ms, None);
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    assert_eq!(
        owner
            .inspect_workflow_schedule(COLLECTION, &initial.id)
            .await
            .unwrap(),
        control
    );
    assert_eq!(
        owner.schedule_workflow(COLLECTION, spec).await.unwrap(),
        control
    );
    let mut cursor = WorkflowCursor::default();
    let mut activations = 0;
    for _ in 0..4 {
        activations += owner
            .advance_workflows(COLLECTION, &runtime, &mut cursor)
            .await
            .unwrap()
            .scheduled_workflows;
    }
    let dispatched = owner
        .inspect_workflow_schedule(COLLECTION, &one_shot.id)
        .await
        .unwrap();
    assert_eq!(activations, 1);
    assert_eq!(dispatched.state, WorkflowScheduleState::Dispatched);
    assert!(dispatched.last_workflow_id.is_some());
    assert_eq!(dispatched.next_at_ms, None);
    db.close().await.unwrap();
}

#[tokio::test]
async fn recurring_workflows_coalesce_misses_and_resume_one_shot_after_restart() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        Box::pin(schedules_recover(options)).await;
    }
}
