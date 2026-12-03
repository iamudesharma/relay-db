#![cfg(feature = "durable-workflows")]

use relay_core::durable_jobs::{
    Job, JobCompletion, JobFailure, JobRequest, JobResponse, JobState, JobTask, Workflow,
    WorkflowSpec, WorkflowState, WorkflowStepSpec,
};
use relay_core::{Database, Document, Error, EventFilter, Mutation, Options, Role, Tenant};
use serde_json::json;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

fn options(path: &Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

fn step(key: &str, dependencies: &[&str]) -> WorkflowStepSpec {
    WorkflowStepSpec {
        key: key.into(),
        dependencies: dependencies.iter().map(|key| (*key).into()).collect(),
        task: JobTask::Verify {
            payload: json!({"step": key}),
        },
        run_at_ms: None,
        priority: 0,
        max_attempts: 2,
        retry_delay_ms: 0,
    }
}

fn graph(key: &str, steps: Vec<WorkflowStepSpec>) -> WorkflowSpec {
    WorkflowSpec {
        idempotency_key: key.into(),
        steps,
        document: None,
    }
}

fn attached(collection: &str, id: &str) -> Mutation {
    Mutation::Insert {
        collection: collection.into(),
        document: Document {
            id: id.into(),
            body: json!({"version": 1}),
        },
    }
}

fn enqueue(spec: WorkflowSpec) -> JobRequest {
    JobRequest::WorkflowEnqueue { spec }
}

fn inspect(id: &str) -> JobRequest {
    JobRequest::WorkflowInspect { id: id.into() }
}

fn advance(id: &str) -> JobRequest {
    JobRequest::WorkflowAdvance { id: id.into() }
}

fn cancel(id: &str) -> JobRequest {
    JobRequest::WorkflowCancel { id: id.into() }
}

async fn issue(tenant: &Tenant<'_>, operation: JobRequest) -> relay_core::Result<JobResponse> {
    tenant.durable_job("project".into(), operation).await
}

async fn workflow(tenant: &Tenant<'_>, operation: JobRequest) -> Workflow {
    let JobResponse::Workflow { workflow } = issue(tenant, operation).await.unwrap() else {
        panic!("expected a workflow");
    };
    *workflow
}

fn state(value: &Workflow, key: &str) -> JobState {
    value
        .steps
        .iter()
        .find(|step| step.key == key)
        .unwrap()
        .state
}

async fn claim(tenant: &Tenant<'_>, key: &str) -> Vec<Job> {
    let result = issue(
        tenant,
        JobRequest::ClaimMany {
            worker_id: "worker".into(),
            claim_key: key.into(),
            lease_ms: 30_000,
            limit: 8,
        },
    )
    .await
    .unwrap();
    let JobResponse::Batch { jobs } = result else {
        panic!("expected a job batch");
    };
    jobs
}

fn completion(job: &Job) -> JobCompletion {
    JobCompletion {
        id: job.id.clone(),
        generation: job.lease.as_ref().unwrap().generation,
        result: json!({"verified": true}),
    }
}

async fn run(tenant: &Tenant<'_>, key: &str) -> Job {
    let result = issue(
        tenant,
        JobRequest::RunOnce {
            worker_id: "fixture".into(),
            claim_key: key.into(),
        },
    )
    .await
    .unwrap();
    let JobResponse::Claim { job: Some(job) } = result else {
        panic!("expected a completed job");
    };
    assert_eq!(job.state, JobState::Completed);
    *job
}

#[tokio::test]
async fn workflow_branch_and_join_recover_after_worker_loss_with_document_replay() {
    for native in backends() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("live");
        let profile = options(&root, native);
        let db = Database::open(profile.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("workflow-owner".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let before = actor.event_head().await.unwrap();
        let mut spec = graph(
            "branching",
            vec![
                step("join", &["left", "right"]),
                step("right", &["input"]),
                step("input", &[]),
                step("left", &["input"]),
            ],
        );
        spec.document = Some(attached("project", "source"));
        let (created, retry) = tokio::join!(
            workflow(&actor, enqueue(spec.clone())),
            workflow(&actor, enqueue(spec.clone())),
        );
        assert_eq!(created, retry);
        assert_eq!(state(&created, "input"), JobState::Queued);
        assert_eq!(state(&created, "join"), JobState::Blocked);
        assert_eq!(state(&created, "left"), JobState::Blocked);
        assert!(
            actor
                .get("project".into(), "source".into())
                .await
                .unwrap()
                .is_some()
        );
        db.close().await.unwrap();

        let ready = temp.path().join("committed");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "durable_workflow_child", "--ignored"])
            .env("RELAYDB_WORKFLOW_FIXTURE_ROOT", &root)
            .env("RELAYDB_WORKFLOW_FIXTURE_READY", &ready)
            .env("RELAYDB_WORKFLOW_FIXTURE_CREDENTIAL", &key)
            .env(
                "RELAYDB_WORKFLOW_FIXTURE_NATIVE",
                if native { "1" } else { "0" },
            )
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !ready.exists() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("workflow child did not complete its root job");
            }
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());

        let db = Database::open(profile).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let recovered = workflow(&actor, inspect(&created.id)).await;
        assert_eq!(state(&recovered, "input"), JobState::Completed);
        assert_eq!(state(&recovered, "left"), JobState::Blocked);
        assert_eq!(workflow(&actor, enqueue(spec.clone())).await, recovered);
        assert_eq!(
            run(&actor, "root-receipt").await.id,
            recovered.steps[0].job_id
        );
        assert!(claim(&actor, "still-blocked").await.is_empty());

        let (first, replay) = tokio::join!(
            workflow(&actor, advance(&created.id)),
            workflow(&actor, advance(&created.id)),
        );
        assert_eq!(first, replay);
        assert_eq!(state(&first, "left"), JobState::Queued);
        assert_eq!(state(&first, "right"), JobState::Queued);
        assert_eq!(state(&first, "join"), JobState::Blocked);
        let branches = claim(&actor, "branch-pair").await;
        assert_eq!(branches.len(), 2);
        assert!(claim(&actor, "wait-for-branches").await.is_empty());
        let finish = JobRequest::CompleteMany {
            completions: branches.iter().map(completion).collect(),
        };
        for _ in 0..2 {
            let JobResponse::Batch { jobs } = issue(&actor, finish.clone()).await.unwrap() else {
                panic!("expected completed branch batch");
            };
            assert!(jobs.iter().all(|job| job.state == JobState::Completed));
        }
        let next = workflow(&actor, advance(&created.id)).await;
        assert_eq!(state(&next, "join"), JobState::Queued);
        assert_eq!(
            run(&actor, "merge").await.id,
            next.steps.last().unwrap().job_id
        );
        let terminal = workflow(&actor, advance(&created.id)).await;
        assert_eq!(terminal.state, WorkflowState::Completed);
        assert_eq!(workflow(&actor, cancel(&created.id)).await, terminal);
        let events = actor
            .read_events(Some(before), EventFilter::default(), 16)
            .await
            .unwrap();
        assert_eq!(events.events.len(), 1);
        assert_eq!(events.events[0].collection, "project");
        assert_eq!(events.events[0].record_id, "source");

        if let Some(branch) = spec.steps.iter_mut().find(|step| step.key == "left") {
            branch.priority = 1;
        }
        assert!(matches!(
            issue(&actor, enqueue(spec)).await,
            Err(Error::IdempotencyConflict)
        ));
        let backup = temp.path().join("archive");
        db.backup(backup.clone()).await.unwrap();
        let restored = temp.path().join("restored");
        Database::restore_backup(backup, restored.clone())
            .await
            .unwrap();
        let db = Database::open(options(&restored, native)).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        assert_eq!(workflow(&actor, inspect(&created.id)).await, terminal);
        assert_eq!(
            actor
                .read_events(None, EventFilter::default(), 16)
                .await
                .unwrap()
                .events,
            events.events
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "isolated workflow worker fixture"]
async fn durable_workflow_child() {
    let Ok(root) = std::env::var("RELAYDB_WORKFLOW_FIXTURE_ROOT") else {
        return;
    };
    let native = std::env::var("RELAYDB_WORKFLOW_FIXTURE_NATIVE").unwrap() == "1";
    let db = Database::open(options(Path::new(&root), native))
        .await
        .unwrap();
    let key = std::env::var("RELAYDB_WORKFLOW_FIXTURE_CREDENTIAL").unwrap();
    let actor = db.authenticate(&key).await.unwrap();
    run(&actor, "root-receipt").await;
    std::fs::write(
        std::env::var_os("RELAYDB_WORKFLOW_FIXTURE_READY").unwrap(),
        [],
    )
    .unwrap();
    tokio::time::sleep(Duration::from_secs(30)).await;
}

#[tokio::test]
async fn workflow_failure_propagates_and_cancellation_fences_claims() {
    for native in backends() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(options(temp.path(), native)).await.unwrap();
        let (_, key) = db.provision_tenant("workflow-owner".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let mut bad = step("bad", &[]);
        bad.priority = 3;
        let created = workflow(
            &actor,
            enqueue(graph(
                "failure",
                vec![
                    bad,
                    step("independent", &[]),
                    step("child", &["bad"]),
                    step("grandchild", &["child"]),
                ],
            )),
        )
        .await;
        let failed_id = created
            .steps
            .iter()
            .find(|step| step.key == "bad")
            .unwrap()
            .job_id
            .clone();
        let first = claim(&actor, "first").await;
        assert_eq!(first.len(), 2);
        let independent = first.iter().find(|job| job.id != failed_id).unwrap();
        let first = first.iter().find(|job| job.id == failed_id).unwrap();
        let fail = |job: &Job| JobRequest::Fail {
            id: job.id.clone(),
            generation: job.lease.as_ref().unwrap().generation,
            failure: JobFailure {
                code: "TEST_FAILURE".into(),
                detail: None,
            },
            retryable: true,
        };
        issue(&actor, fail(first)).await.unwrap();
        assert_eq!(
            state(&workflow(&actor, advance(&created.id)).await, "child"),
            JobState::Blocked
        );
        let retried = claim(&actor, "retry").await;
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].attempts, 2);
        issue(&actor, fail(&retried[0])).await.unwrap();
        let progress = workflow(&actor, advance(&created.id)).await;
        assert_eq!(progress.state, WorkflowState::Running);
        for child in progress
            .steps
            .iter()
            .filter(|step| ["child", "grandchild"].contains(&step.key.as_str()))
        {
            assert_eq!(child.state, JobState::Cancelled);
            assert_eq!(child.failure.as_ref().unwrap().code, "DEPENDENCY_FAILED");
        }
        assert!(matches!(
            issue(
                &actor,
                JobRequest::Retry {
                    id: failed_id,
                    failed_attempt: 2
                }
            )
            .await,
            Err(Error::VersionConflict)
        ));
        issue(
            &actor,
            JobRequest::CompleteMany {
                completions: vec![completion(independent)],
            },
        )
        .await
        .unwrap();
        assert_eq!(
            workflow(&actor, advance(&created.id)).await.state,
            WorkflowState::Failed
        );

        let current = workflow(
            &actor,
            enqueue(graph(
                "cancel",
                vec![step("root", &[]), step("child", &["root"])],
            )),
        )
        .await;
        let leased = claim(&actor, "leased-before-cancel").await;
        assert_eq!(leased.len(), 1);
        let cancelled = workflow(&actor, cancel(&current.id)).await;
        assert_eq!(cancelled.state, WorkflowState::Cancelled);
        assert!(
            cancelled
                .steps
                .iter()
                .all(|step| step.state == JobState::Cancelled)
        );
        assert!(matches!(
            issue(
                &actor,
                JobRequest::CompleteMany {
                    completions: vec![completion(&leased[0])]
                }
            )
            .await,
            Err(Error::VersionConflict)
        ));
        assert_eq!(workflow(&actor, advance(&current.id)).await, cancelled);
        assert!(claim(&actor, "cancelled-idle").await.is_empty());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn workflow_bounds_scope_document_rollback_and_purge() {
    for native in backends() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(options(temp.path(), native)).await.unwrap();
        let (_, key) = db.provision_tenant("workflow-owner".into()).await.unwrap();
        let (_, other) = db.provision_tenant("workflow-other".into()).await.unwrap();
        let scoped = |role, collection: &str| {
            db.issue_credential(
                "workflow-owner".into(),
                "default".into(),
                role,
                Some(collection.into()),
                600,
            )
        };
        let reader = scoped(Role::Reader, "project").await.unwrap();
        let mis_scoped = scoped(Role::Writer, "other-project").await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let outsider = db.authenticate(&other).await.unwrap();
        let invalid = [
            vec![],
            vec![step("a", &["b"]), step("b", &["a"])],
            vec![step("a", &["missing"])],
            vec![step("a", &[]), step("a", &[])],
            vec![step("a", &[]), step("b", &["a", "a"])],
            (0..9).map(|i| step(&format!("{i}"), &[])).collect(),
        ];
        for steps in invalid {
            assert!(matches!(
                issue(&actor, enqueue(graph("invalid", steps))).await,
                Err(Error::Invalid(_))
            ));
        }
        let mut spec = graph("attached", vec![step("root", &[])]);
        spec.document = Some(attached("other-project", "blocked"));
        assert!(matches!(
            issue(&actor, enqueue(spec.clone())).await,
            Err(Error::Forbidden)
        ));
        actor
            .transact(vec![attached("project", "already-exists")])
            .await
            .unwrap();
        let before = actor.event_head().await.unwrap();
        spec.document = Some(attached("project", "already-exists"));
        assert!(matches!(
            issue(&actor, enqueue(spec.clone())).await,
            Err(Error::Conflict)
        ));
        assert!(claim(&actor, "rollback-idle").await.is_empty());
        assert_eq!(actor.event_head().await.unwrap(), before);

        spec.document = None;
        let existing = workflow(&actor, enqueue(spec.clone())).await;
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        let mis_scoped = db.authenticate(&mis_scoped.api_key).await.unwrap();
        assert_eq!(workflow(&reader, inspect(&existing.id)).await, existing);
        assert!(matches!(
            issue(&reader, advance(&existing.id)).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            issue(&reader, enqueue(spec.clone())).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            issue(&mis_scoped, inspect(&existing.id)).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            issue(&outsider, inspect(&existing.id)).await,
            Err(Error::NotFound)
        ));
        let neighbor = workflow(&outsider, enqueue(spec.clone())).await;
        assert_eq!(neighbor.id, existing.id);
        assert_ne!(neighbor.tenant_id, existing.tenant_id);

        db.purge_tenant("workflow-owner".into()).await.unwrap();
        assert!(matches!(
            issue(&actor, inspect(&existing.id)).await,
            Err(Error::Unauthorized)
        ));
        assert_eq!(workflow(&outsider, inspect(&neighbor.id)).await, neighbor);
        db.close().await.unwrap();
    }
}
