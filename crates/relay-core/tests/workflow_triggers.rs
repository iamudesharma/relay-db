#![cfg(feature = "workflow-event-triggers")]

use relay_core::{
    Database, Document, Error, EventFilter, Mutation, Options, Role, Tenant, VoiceTurn,
    durable_jobs::{
        JobRequest, JobResponse, WORKFLOW_STATUS_TOPIC, WorkflowCursor, WorkflowState,
        WorkflowTickOptions, WorkflowTrigger, WorkflowTriggerControl, WorkflowTriggerEvent,
        WorkflowTriggerRequest, WorkflowTriggerSpec, WorkflowTriggerState,
    },
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

fn options(path: &std::path::Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

fn registration(id: &str, event: WorkflowTriggerEvent) -> WorkflowTriggerRequest {
    let spec = WorkflowTriggerSpec {
        idempotency_key: id.into(),
        event,
        steps: serde_json::from_value(json!([{
            "key":"verify","task":{"kind":"verify","payload":{"fixture":true}}
        }]))
        .unwrap(),
    };
    WorkflowTriggerRequest::Register { spec }
}

fn document(id: &str, body: Value) -> Mutation {
    Mutation::Upsert {
        collection: "notes".into(),
        document: Document {
            id: id.into(),
            body,
        },
    }
}

async fn inspect(tenant: &Tenant<'_>, collection: &str, id: &str) -> WorkflowTrigger {
    tenant
        .workflow_trigger(
            collection,
            WorkflowTriggerRequest::Inspect { id: id.into() },
        )
        .await
        .unwrap()
}

async fn control(
    tenant: &Tenant<'_>,
    collection: &str,
    id: &str,
    action: WorkflowTriggerControl,
) -> relay_core::Result<WorkflowTrigger> {
    tenant
        .workflow_trigger(
            collection,
            WorkflowTriggerRequest::Control {
                id: id.into(),
                control: action,
            },
        )
        .await
}

fn runtime_options() -> WorkflowTickOptions {
    let mut options = WorkflowTickOptions::new("trigger-runtime".into());
    options.event_triggers = true;
    options.batch_reconciliation = true;
    options
}

async fn drive(tenant: &Tenant<'_>, collection: &str, rounds: usize) -> u32 {
    let options = runtime_options();
    let mut cursor = WorkflowCursor::default();
    let mut added = 0;
    for _ in 0..rounds {
        added += tenant
            .advance_workflows(collection, &options, &mut cursor)
            .await
            .unwrap()
            .triggered_workflows;
    }
    added
}

#[tokio::test]
async fn durable_ingress_is_fenced_and_recovers_without_duplicate_workflows() {
    for native in backends() {
        let root = tempdir().unwrap();
        let options = options(root.path(), native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db
            .provision_tenant("workflow-trigger".into())
            .await
            .unwrap();
        let (_, foreign_key) = db.provision_tenant("foreign-trigger".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        owner
            .transact(vec![document("selected", json!({"before_register":true}))])
            .await
            .unwrap();
        let definition = || {
            registration(
                "document",
                WorkflowTriggerEvent::DocumentCommitted {
                    record_id: Some("selected".into()),
                },
            )
        };
        let first = owner.workflow_trigger("notes", definition()).await.unwrap();
        assert_eq!(
            owner.workflow_trigger("notes", definition()).await.unwrap(),
            first
        );
        assert_eq!(drive(&owner, "notes", 1).await, 0);
        assert!(matches!(
            owner
                .workflow_trigger(
                    "notes",
                    registration(
                        "document",
                        WorkflowTriggerEvent::DocumentCommitted { record_id: None }
                    )
                )
                .await,
            Err(Error::IdempotencyConflict)
        ));
        let reader = db
            .issue_credential(
                "workflow-trigger".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        assert_eq!(inspect(&reader, "notes", &first.id).await, first);
        assert!(matches!(
            reader.workflow_trigger("notes", definition()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            reader
                .workflow_trigger(
                    "other",
                    WorkflowTriggerRequest::Inspect {
                        id: first.id.clone()
                    }
                )
                .await,
            Err(Error::Forbidden)
        ));
        let foreign = db.authenticate(&foreign_key).await.unwrap();
        assert!(matches!(
            foreign
                .workflow_trigger(
                    "notes",
                    WorkflowTriggerRequest::Inspect {
                        id: first.id.clone()
                    }
                )
                .await,
            Err(Error::NotFound)
        ));
        assert_eq!(
            control(&owner, "notes", &first.id, WorkflowTriggerControl::Pause)
                .await
                .unwrap()
                .state,
            WorkflowTriggerState::Paused
        );
        owner
            .transact_idempotent(
                "new-document".into(),
                vec![document("selected", json!({"revision":2}))],
            )
            .await
            .unwrap();
        assert_eq!(drive(&owner, "notes", 1).await, 0);
        control(&owner, "notes", &first.id, WorkflowTriggerControl::Resume)
            .await
            .unwrap();
        owner
            .advance_workflows(
                "notes",
                &WorkflowTickOptions::new("without-triggers".into()),
                &mut WorkflowCursor::default(),
            )
            .await
            .unwrap();
        assert!(
            inspect(&owner, "notes", &first.id)
                .await
                .last_workflow_id
                .is_none()
        );
        db.close().await.unwrap();

        let db = Database::open(options.clone()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let runtime = runtime_options();
        let mut left = WorkflowCursor::default();
        let mut right = WorkflowCursor::default();
        let (first_tick, second_tick) = tokio::join!(
            owner.advance_workflows("notes", &runtime, &mut left),
            owner.advance_workflows("notes", &runtime, &mut right)
        );
        assert_eq!(
            first_tick.unwrap().triggered_workflows + second_tick.unwrap().triggered_workflows,
            1
        );
        let processed = inspect(&owner, "notes", &first.id).await;
        assert!(processed.last_event_id.is_some());
        assert!(processed.cursor.sequence > first.cursor.sequence);
        let workflow_id = processed.last_workflow_id.unwrap();
        db.close().await.unwrap();

        let db = Database::open(options).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        owner
            .transact_idempotent(
                "new-document".into(),
                vec![document("selected", json!({"revision":2}))],
            )
            .await
            .unwrap();
        assert_eq!(drive(&owner, "notes", 4).await, 0);
        let JobResponse::Workflow { workflow } = owner
            .durable_job(
                "notes".into(),
                JobRequest::WorkflowInspect { id: workflow_id },
            )
            .await
            .unwrap()
        else {
            panic!("expected a triggered workflow");
        };
        assert_eq!(workflow.state, WorkflowState::Completed);
        let JobResponse::Page { jobs, .. } = owner
            .durable_job(
                "notes".into(),
                JobRequest::List {
                    after: None,
                    limit: 8,
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected a job list");
        };
        assert_eq!(jobs.len(), 1);
        for slot in 1..16 {
            owner
                .workflow_trigger(
                    "notes",
                    registration(
                        &format!("slot-{slot}"),
                        WorkflowTriggerEvent::DocumentCommitted { record_id: None },
                    ),
                )
                .await
                .unwrap();
        }
        // The previous job quota format remains writable after trigger
        // registration. Rewriting it cannot reset the separate trigger count.
        owner
            .durable_job(
                "notes".into(),
                serde_json::from_value(json!({
                    "op":"enqueue",
                    "spec":{"idempotency_key":"ordinary-job","task":{"kind":"verify","payload":1}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            owner
                .workflow_trigger(
                    "notes",
                    registration(
                        "too-many",
                        WorkflowTriggerEvent::DocumentCommitted { record_id: None },
                    ),
                )
                .await,
            Err(Error::Overloaded)
        ));
        assert_eq!(
            owner
                .workflow_trigger("notes", definition())
                .await
                .unwrap()
                .id,
            first.id
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn terminal_and_voice_events_accept_system_markers_and_do_not_recurse() {
    for native in backends() {
        let root = tempdir().unwrap();
        let db = Database::open(options(root.path(), native)).await.unwrap();
        let (_, key) = db
            .provision_tenant("workflow-trigger".into())
            .await
            .unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let trigger = owner
            .workflow_trigger(
                "notes",
                registration(
                    "observed",
                    WorkflowTriggerEvent::WorkflowTerminal { workflow_id: None },
                ),
            )
            .await
            .unwrap();
        owner
            .transact(vec![document(
                "forged",
                json!({"topic":WORKFLOW_STATUS_TOPIC,"conversation_id":"completed"}),
            )])
            .await
            .unwrap();
        assert_eq!(drive(&owner, "notes", 2).await, 0);
        let JobResponse::Workflow { workflow: source } = owner
            .durable_job(
                "notes".into(),
                serde_json::from_value(json!({
                    "op": "workflow_enqueue_observed",
                    "spec": {
                        "idempotency_key": "source",
                        "steps":[{"key":"work","task":{"kind":"verify","payload":"ok"}}]
                    }
                }))
                .unwrap(),
            )
            .await
            .unwrap()
        else {
            panic!("expected the observed workflow");
        };
        assert_eq!(drive(&owner, "notes", 7).await, 1);
        let dispatched = inspect(&owner, "notes", &trigger.id).await;
        let output = dispatched.last_workflow_id.as_deref().unwrap();
        assert_ne!(output, source.id);
        let page = owner
            .read_events(
                Some(trigger.cursor),
                EventFilter {
                    collection: Some("notes".into()),
                    topic: Some(WORKFLOW_STATUS_TOPIC.into()),
                    ..EventFilter::default()
                },
                8,
            )
            .await
            .unwrap();
        let genuine = page
            .events
            .iter()
            .filter(|event| event.is_workflow_status())
            .collect::<Vec<_>>();
        assert_eq!(genuine.len(), 2);
        assert!(genuine.iter().all(|event| event.record_id == source.id));
        assert_eq!(genuine[1].event_id, dispatched.last_event_id.unwrap());

        let voice = owner
            .workflow_trigger(
                "voice",
                registration(
                    "voice",
                    WorkflowTriggerEvent::ConversationFinalized {
                        session_id: Some("selected".into()),
                    },
                ),
            )
            .await
            .unwrap();
        let turn = VoiceTurn {
            transcript: "fixture".into(),
            generated: "reply".into(),
        };
        for session in ["other", "selected"] {
            let opened = owner
                .open_voice_session(session.into(), "call".into(), 120)
                .await
                .unwrap();
            owner
                .commit_voice_turn(opened.fence, turn.clone())
                .await
                .unwrap();
        }
        assert_eq!(drive(&owner, "voice", 6).await, 1);
        assert!(
            inspect(&owner, "voice", &voice.id)
                .await
                .last_workflow_id
                .is_some()
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn retention_gap_is_durable_and_requires_explicit_restart() {
    for native in backends() {
        let root = tempdir().unwrap();
        let db = Database::open(options(root.path(), native)).await.unwrap();
        let (_, key) = db
            .provision_tenant("workflow-trigger".into())
            .await
            .unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let trigger = owner
            .workflow_trigger(
                "notes",
                registration(
                    "retention",
                    WorkflowTriggerEvent::DocumentCommitted { record_id: None },
                ),
            )
            .await
            .unwrap();
        for begin in (0..4097).step_by(32) {
            owner
                .transact(
                    (begin..(begin + 32).min(4097))
                        .map(|index| {
                            document(&format!("retained-{index}"), json!({"retention":true}))
                        })
                        .collect(),
                )
                .await
                .unwrap();
        }
        assert_eq!(drive(&owner, "notes", 1).await, 0);
        let stale = inspect(&owner, "notes", &trigger.id).await;
        assert_eq!(stale.state, WorkflowTriggerState::ResyncRequired);
        assert_eq!(stale.cursor, trigger.cursor);
        assert!(matches!(
            control(&owner, "notes", &trigger.id, WorkflowTriggerControl::Resume).await,
            Err(Error::ResyncRequired)
        ));
        let restarted = control(
            &owner,
            "notes",
            &trigger.id,
            WorkflowTriggerControl::RestartAtHead,
        )
        .await
        .unwrap();
        assert_eq!(restarted.state, WorkflowTriggerState::Active);
        assert_eq!(restarted.cursor, owner.event_head().await.unwrap());
        owner
            .transact(vec![document("source", json!({"retained":true}))])
            .await
            .unwrap();
        assert_eq!(drive(&owner, "notes", 2).await, 1);
        db.close().await.unwrap();
    }
}
