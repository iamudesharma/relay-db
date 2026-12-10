#![cfg(feature = "workflow-event-triggers")]

use relay_core::{
    Database, Document, Error, EventFilter, Mutation, Options, Role, Tenant, VoiceAction,
    VoiceLifecycleTransition, VoiceResult, VoiceTurn,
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
    #[cfg(feature = "native-storage")]
    if native {
        options.native_compact_events = true;
    }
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
async fn fenced_lifecycle_replays_durably_and_rejects_document_impersonation() {
    use VoiceLifecycleTransition::{Cleanup, End, Expire};

    for native in backends() {
        let root = tempdir().unwrap();
        let options = options(root.path(), native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("lifecycle".into()).await.unwrap();
        let (_, other_key) = db.provision_tenant("neighbor".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        let reader = db
            .issue_credential(
                "lifecycle".into(),
                "default".into(),
                Role::Reader,
                Some("voice".into()),
                600,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        let ended = owner
            .open_voice_session("ended".into(), "conversation".into(), 120)
            .await
            .unwrap();
        let ended_action = |transition| VoiceAction::SessionLifecycle {
            fence: ended.fence.clone(),
            transition,
        };
        let mut cancellation = owner.voice_cancellation(ended.fence.clone()).await.unwrap();
        owner
            .voice_action(VoiceAction::SnapshotPut {
                fence: ended.fence.clone(),
                lease: None,
                expected_version: None,
                value: json!({"fixture": true}),
            })
            .await
            .unwrap();
        let start = owner.event_head().await.unwrap();
        let mut triggers = Vec::new();
        for (name, event) in [
            (
                "ended",
                WorkflowTriggerEvent::SessionEnded {
                    session_id: Some("ended".into()),
                },
            ),
            (
                "expired",
                WorkflowTriggerEvent::SessionExpired {
                    session_id: Some("expired".into()),
                },
            ),
            (
                "cleaned",
                WorkflowTriggerEvent::SessionCleanup {
                    session_id: Some("ended".into()),
                },
            ),
        ] {
            triggers.push(
                owner
                    .workflow_trigger("voice", registration(name, event))
                    .await
                    .unwrap(),
            );
        }
        owner
            .transact(vec![Mutation::Insert {
                collection: "voice".into(),
                document: Document {
                    id: "ended".into(),
                    body: json!({"operation":"voice_session_ended", "topic":"voice_session_ended"}),
                },
            }])
            .await
            .unwrap();
        assert_eq!(drive(&owner, "voice", 4).await, 0);
        assert!(matches!(
            reader.voice_action(ended_action(End)).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            other.voice_action(ended_action(End)).await,
            Err(Error::StaleFence)
        ));
        for transition in [Expire, Cleanup] {
            assert!(matches!(
                owner.voice_action(ended_action(transition)).await,
                Err(Error::Conflict)
            ));
        }
        let (first, second) = tokio::join!(
            owner.voice_action(ended_action(End)),
            owner.voice_action(ended_action(End))
        );
        let mut changed = 0;
        for result in [first.unwrap(), second.unwrap()] {
            let VoiceResult::Lifecycle { changed: emitted } = result else {
                panic!("expected voice lifecycle result");
            };
            changed += u32::from(emitted);
        }
        assert_eq!(changed, 1);
        tokio::time::timeout(std::time::Duration::from_secs(1), cancellation.cancelled())
            .await
            .unwrap();
        assert!(matches!(
            owner.voice_session("ended".into()).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            owner.voice_action(ended_action(Cleanup)).await.unwrap(),
            VoiceResult::Lifecycle { changed: true }
        ));
        assert!(matches!(
            owner
                .voice_action(VoiceAction::SnapshotRead {
                    session_id: "ended".into()
                })
                .await
                .unwrap(),
            VoiceResult::Snapshot(None)
        ));

        let expired = owner
            .open_voice_session("expired".into(), "conversation".into(), 1)
            .await
            .unwrap();
        let expired_action = || VoiceAction::SessionLifecycle {
            fence: expired.fence.clone(),
            transition: Expire,
        };
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        assert!(matches!(
            owner.voice_action(expired_action()).await.unwrap(),
            VoiceResult::Lifecycle { changed: true }
        ));
        // Simulate a discarded client acknowledgement before scheduling any
        // callbacks. The committed lifecycle receipt and feed survive reopen.
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        for action in [expired_action(), ended_action(End), ended_action(Cleanup)] {
            assert!(matches!(
                owner.voice_action(action).await.unwrap(),
                VoiceResult::Lifecycle { changed: false }
            ));
        }
        let page = owner
            .read_events(
                Some(start),
                EventFilter {
                    collection: Some("voice".into()),
                    ..EventFilter::default()
                },
                8,
            )
            .await
            .unwrap();
        assert_eq!(
            page.events
                .iter()
                .map(|event| event.operation.as_str())
                .collect::<Vec<_>>(),
            [
                "insert",
                "voice_session_ended",
                "voice_session_cleaned",
                "voice_session_expired"
            ]
        );
        assert_eq!(drive(&owner, "voice", 16).await, 3);
        let mut workflow_ids = std::collections::BTreeSet::new();
        for trigger in triggers {
            assert!(
                workflow_ids.insert(
                    inspect(&owner, "voice", &trigger.id)
                        .await
                        .last_workflow_id
                        .unwrap()
                )
            );
        }
        assert_eq!(drive(&owner, "voice", 6).await, 0);
        let replacement = owner
            .open_voice_session("ended".into(), "conversation".into(), 120)
            .await
            .unwrap();
        assert_ne!(replacement.fence.generation, ended.fence.generation);
        assert!(matches!(
            owner.voice_action(ended_action(Cleanup)).await,
            Err(Error::StaleFence)
        ));
        db.purge_tenant("lifecycle".into()).await.unwrap();
        assert!(matches!(
            owner.voice_action(ended_action(End)).await,
            Err(Error::Unauthorized)
        ));
        let other = db.authenticate(&other_key).await.unwrap();
        assert_eq!(other.event_head().await.unwrap().sequence, 0);
        db.close().await.unwrap();
    }
}

#[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
#[tokio::test]
async fn terminal_voice_receipts_and_outbox_survive_layout_conversion() {
    let root = tempdir().unwrap();
    let mut db = Database::open(options(&root.path().join("sqlite"), false))
        .await
        .unwrap();
    let (_, key) = db
        .provision_tenant("voice-conversion".into())
        .await
        .unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    let session = owner
        .open_voice_session("call".into(), "conversation".into(), 120)
        .await
        .unwrap();
    let turn = VoiceTurn {
        transcript: "retained turn".into(),
        generated: "fixture".into(),
    };
    owner
        .commit_voice_turn(session.fence.clone(), turn.clone())
        .await
        .unwrap();
    let action = |transition| VoiceAction::SessionLifecycle {
        fence: session.fence.clone(),
        transition,
    };
    for transition in [
        VoiceLifecycleTransition::End,
        VoiceLifecycleTransition::Cleanup,
    ] {
        assert!(matches!(
            owner.voice_action(action(transition)).await.unwrap(),
            VoiceResult::Lifecycle { changed: true }
        ));
    }

    for native in [true, false] {
        let archive = root.path().join(format!("archive-{native}"));
        db.backup(archive.clone()).await.unwrap();
        let destination = options(&root.path().join(format!("converted-{native}")), native);
        Database::convert_storage_backup(archive, destination.clone())
            .await
            .unwrap();
        db = Database::open(destination).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        for transition in [
            VoiceLifecycleTransition::End,
            VoiceLifecycleTransition::Cleanup,
        ] {
            assert!(matches!(
                owner.voice_action(action(transition)).await.unwrap(),
                VoiceResult::Lifecycle { changed: false }
            ));
        }
        assert_eq!(
            owner.voice_turn(session.fence.clone()).await.unwrap(),
            Some(turn.clone())
        );
        let page = owner
            .read_events(None, EventFilter::default(), 8)
            .await
            .unwrap();
        assert_eq!(
            page.events
                .iter()
                .map(|event| event.operation.as_str())
                .collect::<Vec<_>>(),
            [
                "finalize_turn",
                "voice_session_ended",
                "voice_session_cleaned"
            ]
        );
    }
    db.close().await.unwrap();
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
