#![cfg(feature = "agent-task-checkpoints")]

use relay_core::durable_jobs::{
    AgentTask, AgentTaskRequest, AgentTaskState, JobRequest, JobResponse, JobState, JobTask,
    WorkflowSpec, WorkflowStepSpec,
};
use relay_core::{Database, Error, Options, Role, Tenant};
use serde_json::{Value, json};

const TENANT: &str = "checkpoint-owner";
const COLLECTION: &str = "project";

async fn job(actor: &Tenant<'_>, request: JobRequest) -> relay_core::Result<JobResponse> {
    // The all-feature dispatcher has large debug futures. Keep them out of
    // the outer fixture's state, including its concurrent checkpoint calls.
    Box::pin(actor.durable_job(COLLECTION.into(), request)).await
}

async fn checkpoint(actor: &Tenant<'_>, request: Value) -> relay_core::Result<AgentTask> {
    let request: AgentTaskRequest = serde_json::from_value(request).unwrap();
    let result = job(actor, JobRequest::TaskCheckpoint { request }).await?;
    let JobResponse::TaskCheckpoint { checkpoint } = result else {
        panic!("expected a task checkpoint")
    };
    Ok(*checkpoint)
}

fn transition(task: &AgentTask, key: &str, action: Value) -> Value {
    json!({
        "op": "transition", "id": task.id, "expected_version": task.version,
        "operation_key": key, "action": action
    })
}

async fn issue(db: &Database, identity: &str, role: Role, collection: &str) -> (String, String) {
    let issued = db
        .issue_agent_identity_credential(
            TENANT.into(),
            "default".into(),
            identity.into(),
            role,
            Some(collection.into()),
            300,
        )
        .await
        .unwrap();
    (issued.id, issued.api_key)
}

#[tokio::test]
async fn agent_task_resumes_with_exact_tool_references_and_authorized_handoff() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path().join("db"));
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_, tenant_key) = db.provision_tenant(TENANT.into()).await.unwrap();
        let (_, outsider_key) = db.provision_tenant("other-tenant".into()).await.unwrap();
        let owner = db
            .create_agent_identity(TENANT.into(), "default".into(), None)
            .await
            .unwrap();
        let peer = db
            .create_agent_identity(TENANT.into(), "default".into(), None)
            .await
            .unwrap();
        let (owner_credential, owner_key) = issue(&db, &owner.id, Role::Writer, COLLECTION).await;
        let (_, peer_key) = issue(&db, &peer.id, Role::Writer, COLLECTION).await;
        let (_, peer_reader) = issue(&db, &peer.id, Role::Reader, COLLECTION).await;
        let (_, peer_wrong_project) = issue(&db, &peer.id, Role::Writer, "other-project").await;
        let actor = db.authenticate(&owner_key).await.unwrap();
        let workflow_request = JobRequest::WorkflowEnqueue {
            spec: WorkflowSpec {
                idempotency_key: "verify-followup".into(),
                steps: vec![WorkflowStepSpec {
                    key: "verify".into(),
                    dependencies: Vec::new(),
                    task: JobTask::Verify {
                        payload: json!({"stage":"draft"}),
                    },
                    run_at_ms: None,
                    priority: 0,
                    max_attempts: 1,
                    retry_delay_ms: 0,
                }],
                document: None,
            },
        };
        let JobResponse::Workflow { workflow } = job(&actor, workflow_request).await.unwrap()
        else {
            panic!("expected linked workflow")
        };
        let start = json!({
            "op":"start", "idempotency_key":"implement", "workflow_id":workflow.id,
            "context":{"stage":"draft"}
        });
        let events = actor.event_head().await.unwrap();
        let initial = checkpoint(&actor, start.clone()).await.unwrap();
        assert_eq!(initial.version, 1);
        let mut changed_start = start.clone();
        changed_start["context"]["stage"] = json!("a different task");
        assert!(matches!(
            checkpoint(&actor, changed_start).await,
            Err(Error::IdempotencyConflict)
        ));

        let save = transition(
            &initial,
            "save-step",
            json!({"action":"save", "context":{"stage":"review"},
                "tools":[{"key":"test", "outcome_id":"test-result", "outcome":"completed"}]}),
        );
        let (first, duplicate) = tokio::join!(
            checkpoint(&actor, save.clone()),
            checkpoint(&actor, save.clone())
        );
        let (first, duplicate) = (first.unwrap(), duplicate.unwrap());
        assert_eq!(first, duplicate);
        assert_eq!(first.version, 2);
        assert_eq!(first.context["stage"], "review");
        assert_eq!(first.tools["test"].outcome_id, "test-result");
        assert_eq!(first.workflow_id.as_deref(), Some(workflow.id.as_str()));
        assert_eq!(actor.event_head().await.unwrap(), events);
        let inspect = json!({"op":"inspect", "id":first.id});
        let first_owner = db.authenticate(&tenant_key).await.unwrap();
        let outsider = db.authenticate(&outsider_key).await.unwrap();
        assert!(matches!(
            checkpoint(&first_owner, inspect.clone()).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            checkpoint(&outsider, inspect.clone()).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            checkpoint(
                &actor,
                transition(
                    &first,
                    "oversize",
                    json!({"action":"save","context":{"large":"x".repeat(2048)}})
                )
            )
            .await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            checkpoint(
                &actor,
                transition(
                    &first,
                    "overwrite-tool",
                    json!({"action":"save","context":{},"tools":[
                        {"key":"test", "outcome_id":"different", "outcome":"completed"}
                    ]})
                )
            )
            .await,
            Err(Error::IdempotencyConflict)
        ));
        db.close().await.unwrap();

        let db = Database::open(options.clone()).await.unwrap();
        let before_rotation = db.authenticate(&owner_key).await.unwrap();
        let (_, fresh_key) = issue(&db, &owner.id, Role::Writer, COLLECTION).await;
        db.revoke_credential(owner_credential).await.unwrap();
        assert!(matches!(
            checkpoint(&before_rotation, inspect.clone()).await,
            Err(Error::Unauthorized)
        ));
        let actor = db.authenticate(&fresh_key).await.unwrap();
        assert_eq!(checkpoint(&actor, inspect.clone()).await.unwrap(), first);
        assert_eq!(checkpoint(&actor, start).await.unwrap(), first);
        assert_eq!(checkpoint(&actor, save).await.unwrap(), first);
        let claimed = job(
            &actor,
            JobRequest::RunOnce {
                worker_id: "resumed-fixture".into(),
                claim_key: "review-draft".into(),
            },
        )
        .await
        .unwrap();
        let JobResponse::Claim { job: Some(job) } = claimed else {
            panic!("resumed task did not execute its linked job")
        };
        assert_eq!(job.state, JobState::Completed);
        assert_eq!(job.workflow_id.as_deref(), first.workflow_id.as_deref());
        let continued = checkpoint(
            &actor,
            transition(
                &first,
                "continue-from-review",
                json!({"action":"save", "context":{"stage":"verified"},
                    "tools":[{"key":"test", "outcome_id":"test-result", "outcome":"completed"},
                        {"key":"verify", "outcome_id":job.id, "outcome":"completed"}]}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(continued.version, 3);
        assert_eq!(continued.context["stage"], "verified");

        let offered = checkpoint(
            &actor,
            transition(
                &continued,
                "handoff",
                json!({"action":"offer","agent_id":peer.id}),
            ),
        )
        .await
        .unwrap();
        let peer = db.authenticate(&peer_key).await.unwrap();
        let reader = db.authenticate(&peer_reader).await.unwrap();
        let wrong_project = db.authenticate(&peer_wrong_project).await.unwrap();
        assert!(matches!(
            checkpoint(&peer, inspect.clone()).await,
            Err(Error::NotFound)
        ));
        let accept = transition(&offered, "accept", json!({"action":"accept"}));
        assert!(matches!(
            checkpoint(&reader, accept.clone()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            checkpoint(&wrong_project, accept.clone()).await,
            Err(Error::Forbidden)
        ));
        let transferred = checkpoint(&peer, accept.clone()).await.unwrap();
        assert_eq!(checkpoint(&peer, accept).await.unwrap(), transferred);
        assert_eq!(
            checkpoint(&reader, inspect.clone()).await.unwrap(),
            transferred
        );
        assert_eq!(transferred.context, continued.context);
        assert_eq!(transferred.tools, continued.tools);
        assert!(matches!(
            checkpoint(&actor, inspect.clone()).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            checkpoint(
                &peer,
                transition(&offered, "stale", json!({"action":"complete"}))
            )
            .await,
            Err(Error::VersionConflict)
        ));
        let cancelled = checkpoint(
            &peer,
            transition(&transferred, "stop", json!({"action":"cancel"})),
        )
        .await
        .unwrap();
        assert_eq!(cancelled.state, AgentTaskState::Cancelled);
        assert!(matches!(
            checkpoint(
                &peer,
                transition(&cancelled, "resume", json!({"action":"complete"}))
            )
            .await,
            Err(Error::Conflict)
        ));

        let archive = root.path().join("archive");
        db.backup(archive.clone()).await.unwrap();
        let db = Database::open(options.clone()).await.unwrap();
        let peer = db.authenticate(&peer_key).await.unwrap();
        db.purge_tenant(TENANT.into()).await.unwrap();
        assert!(matches!(
            checkpoint(&peer, inspect.clone()).await,
            Err(Error::Unauthorized)
        ));
        let (_, replacement_key) = db.provision_tenant(TENANT.into()).await.unwrap();
        let replacement = db.authenticate(&replacement_key).await.unwrap();
        assert!(matches!(
            checkpoint(&replacement, inspect.clone()).await,
            Err(Error::NotFound)
        ));
        db.close().await.unwrap();

        options.data_dir = root.path().join("restored");
        Database::restore_backup(archive, options.data_dir.clone())
            .await
            .unwrap();
        let restored = Database::open(options).await.unwrap();
        let peer = restored.authenticate(&peer_key).await.unwrap();
        assert_eq!(checkpoint(&peer, inspect.clone()).await.unwrap(), cancelled);
        restored.close().await.unwrap();
    }
}
