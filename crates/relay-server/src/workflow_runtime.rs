use std::{io, sync::Arc, time::Duration};

use futures_util::stream::{FuturesUnordered, StreamExt};
use relay_core::{
    Database, Error, EventFilter, Result, Role, StreamCursor,
    durable_jobs::{WORKFLOW_STATUS_TOPIC, WorkflowCursor, WorkflowTick, WorkflowTickOptions},
    with_request_deadline,
};
use serde::Deserialize;
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval_at, sleep},
};

const PERIOD: Duration = Duration::from_millis(250);
const STATUS_MIN_INTERVAL: Duration = Duration::from_millis(100);
const STATUS_ERROR_DELAY: Duration = Duration::from_secs(1);
const STATUS_LIMIT: u32 = 8;
const MAX_SCOPES: usize = 16;
const CONTINUATION_BUDGET: Duration = Duration::from_millis(25);

/// A trusted local configuration anchors background work to a current writer grant.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowRuntimeScope {
    credential_id: String,
    collection: String,
    #[serde(default)]
    wake_on_status: bool,
    /// Continue with at most one additional handler after a committed batch.
    #[serde(default)]
    continue_after_commit: bool,
    /// Defer extra dispatch when a foreground write owns a reservation or the cycle is over budget.
    #[serde(default)]
    foreground_aware_continuation: bool,
    /// Reclaim one bounded batch of expired inbox messages on periodic ticks.
    #[cfg(feature = "agent-inbox")]
    #[serde(default)]
    sweep_expired_inbox: bool,
    options: WorkflowTickOptions,
}

pub(crate) fn validate(scopes: &[WorkflowRuntimeScope]) -> io::Result<()> {
    if scopes.len() > MAX_SCOPES
        || scopes.iter().any(|scope| {
            scope.credential_id.len() != 32
                || !scope.credential_id.bytes().all(|ch| ch.is_ascii_hexdigit())
                || !(1..=128).contains(&scope.collection.len())
                || scope.collection.contains('\0')
                || scope.options.validate().is_err()
                || (scope.continue_after_commit && !scope.options.batch_reconciliation)
                || (scope.foreground_aware_continuation && !scope.continue_after_commit)
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid workflow runtime configuration",
        ));
    }
    Ok(())
}

async fn step(
    db: &Database,
    scope: &WorkflowRuntimeScope,
    cursor: &mut WorkflowCursor,
) -> Result<WorkflowTick> {
    let writer = db
        .authenticate_transport_identity(scope.credential_id.clone(), None)
        .await?;
    writer
        .advance_workflows(&scope.collection, &scope.options, cursor)
        .await
}

async fn run_scope_cycle(
    db: &Database,
    scope: &WorkflowRuntimeScope,
    cursor: &mut WorkflowCursor,
) -> Result<()> {
    let started = Instant::now();
    let first = step(db, scope, cursor).await?;
    // Successful batched completion can make a dependency runnable without
    // changing the public workflow status. Preserve the round-robin cursor.
    if scope.continue_after_commit && first.handled_jobs != 0 && allow_follow_up(db, scope, started)
    {
        let next = step(db, scope, cursor).await?;
        if next.wrapped_workflows
            && next.scanned_workflows == 0
            && allow_follow_up(db, scope, started)
        {
            // Crossing the end of the scope consumes one additional discovery
            // tick. It cannot have invoked a second handler.
            step(db, scope, cursor).await?;
        }
    }
    Ok(())
}

#[cfg(feature = "agent-inbox")]
async fn sweep_inbox(db: &Database, scope: &WorkflowRuntimeScope) -> Result<()> {
    use relay_core::durable_jobs::{AgentInboxRequest, JobRequest};

    let budget = db.write_budget_metrics();
    if budget.voice_reserved != 0 || budget.regular_reserved != budget.bulk_reserved {
        return Ok(());
    }
    let writer = db
        .authenticate_transport_identity(scope.credential_id.clone(), None)
        .await?;
    writer
        .durable_job(
            scope.collection.clone(),
            JobRequest::AgentInbox {
                request: AgentInboxRequest::SweepExpired { limit: 7 },
            },
        )
        .await?;
    Ok(())
}

fn allow_follow_up(db: &Database, scope: &WorkflowRuntimeScope, started: Instant) -> bool {
    if !scope.foreground_aware_continuation {
        return true;
    }
    let budget = db.write_budget_metrics();
    // Bulk work is charged to both quotas. Treat inconsistent samples as
    // pressure rather than using a reservation race to admit extra work.
    started.elapsed() < CONTINUATION_BUDGET
        && budget.voice_reserved == 0
        && budget.regular_reserved == budget.bulk_reserved
}

async fn status_wakeup(
    db: &Database,
    scope: &WorkflowRuntimeScope,
    index: usize,
    cursor: Option<StreamCursor>,
    delay: Duration,
) -> (usize, Option<StreamCursor>, bool, Duration) {
    sleep(delay).await;
    let status = with_request_deadline(Duration::from_secs(2), async {
        let writer = db
            .authenticate_transport_identity(scope.credential_id.clone(), None)
            .await?;
        if writer.role() != Role::Writer
            || writer
                .authorized_collection()
                .is_some_and(|name| name != scope.collection)
        {
            return Err(Error::Forbidden);
        }
        let cursor = match cursor {
            Some(cursor) => cursor,
            None => writer.event_head().await?,
        };
        writer
            .wait_events(
                cursor,
                EventFilter {
                    collection: Some(scope.collection.clone()),
                    topic: Some(WORKFLOW_STATUS_TOPIC.into()),
                    ..EventFilter::default()
                },
                STATUS_LIMIT,
            )
            .await
    })
    .await;
    match status {
        Ok(page) => (
            index,
            Some(page.cursor),
            page.events
                .iter()
                .any(relay_core::ChangeEvent::is_workflow_status),
            STATUS_MIN_INTERVAL,
        ),
        Err(_) => (index, None, false, STATUS_ERROR_DELAY),
    }
}

pub(crate) async fn run(
    db: Arc<Database>,
    scopes: Vec<WorkflowRuntimeScope>,
    stop: watch::Receiver<bool>,
) {
    run_periodic(db, scopes, stop, PERIOD).await;
}

async fn run_periodic(
    db: Arc<Database>,
    scopes: Vec<WorkflowRuntimeScope>,
    mut stop: watch::Receiver<bool>,
    period: Duration,
) {
    if scopes.is_empty() {
        let _ = stop.changed().await;
        return;
    }
    let mut cursors: Vec<_> = scopes.iter().map(|_| WorkflowCursor::default()).collect();
    let mut next = (0..scopes.len()).cycle();
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut wakeups = FuturesUnordered::new();
    for (index, scope) in scopes
        .iter()
        .enumerate()
        .filter(|(_, scope)| scope.wake_on_status)
    {
        wakeups.push(status_wakeup(&db, scope, index, None, Duration::ZERO));
    }
    loop {
        let (index, _scheduled) = tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = ticks.tick() => (next.next().expect("at least one configured scope"), true),
            Some((index, cursor, matching, delay)) = wakeups.next(), if !wakeups.is_empty() => {
                // One pending future and cursor per scope. A replay page is a
                // coalesced discovery hint, never a work count or authorization.
                wakeups.push(status_wakeup(&db, &scopes[index], index, cursor, delay));
                if !matching {
                    continue;
                }
                (index, false)
            }
        };
        let pending = with_request_deadline(Duration::from_secs(8), async {
            let scope = &scopes[index];
            let cycle = run_scope_cycle(&db, scope, &mut cursors[index]).await;
            #[cfg(feature = "agent-inbox")]
            if _scheduled && scope.sweep_expired_inbox {
                return cycle.and(sweep_inbox(&db, scope).await);
            }
            cycle
        });
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = pending => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_core::{
        Document, Mutation, Options,
        durable_jobs::{JobRequest, JobResponse, WorkflowState},
    };
    use serde_json::json;

    #[tokio::test]
    async fn continuation_follows_one_batched_dependency_and_leaves_further_work() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = !cfg!(feature = "sqlite-backend");
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("continuation".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let writer = db
            .issue_credential(
                "continuation".into(),
                "default".into(),
                Role::Writer,
                Some("notes".into()),
                60,
            )
            .await
            .unwrap();
        let queued = owner
            .durable_job(
                "notes".into(),
                serde_json::from_value(json!({
                    "op":"workflow_enqueue",
                    "spec":{"idempotency_key":"chain","steps":[
                        {"key":"a","task":{"kind":"verify","payload":1}},
                        {"key":"b","dependencies":["a"],"task":{"kind":"verify","payload":2}},
                        {"key":"c","dependencies":["b"],"task":{"kind":"verify","payload":3}}
                    ]}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let JobResponse::Workflow { workflow } = queued else {
            panic!("expected workflow");
        };
        let mut scope = WorkflowRuntimeScope {
            credential_id: writer.id,
            collection: "notes".into(),
            wake_on_status: false,
            continue_after_commit: true,
            foreground_aware_continuation: false,
            #[cfg(feature = "agent-inbox")]
            sweep_expired_inbox: false,
            options: WorkflowTickOptions::new("continuation".into()),
        };
        assert!(validate(std::slice::from_ref(&scope)).is_err());
        scope.options.batch_reconciliation = true;
        scope.foreground_aware_continuation = true;
        assert!(!allow_follow_up(
            &db,
            &scope,
            Instant::now() - CONTINUATION_BUDGET
        ));
        scope.continue_after_commit = false;
        assert!(validate(std::slice::from_ref(&scope)).is_err());
        scope.continue_after_commit = true;
        scope.foreground_aware_continuation = false;
        validate(std::slice::from_ref(&scope)).unwrap();
        let mut cursor = WorkflowCursor::default();
        run_scope_cycle(&db, &scope, &mut cursor).await.unwrap();
        let listed = owner
            .durable_job(
                "notes".into(),
                JobRequest::List {
                    after: None,
                    limit: 8,
                },
            )
            .await
            .unwrap();
        let JobResponse::Page { jobs, .. } = listed else {
            panic!("expected jobs");
        };
        assert_eq!(
            jobs.iter()
                .filter(|job| job.state == relay_core::durable_jobs::JobState::Completed)
                .count(),
            2
        );
        for _ in 0..2 {
            run_scope_cycle(&db, &scope, &mut cursor).await.unwrap();
        }
        assert!(matches!(
            owner
                .durable_job(
                    "notes".into(),
                    JobRequest::WorkflowInspect { id: workflow.id },
                )
                .await
                .unwrap(),
            JobResponse::Workflow { workflow } if workflow.state == WorkflowState::Completed
        ));
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn wakeups_require_system_events_and_live_writer_scope() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = !cfg!(feature = "sqlite-backend");
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("workflow-wakeup".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let credential = db
            .issue_credential(
                "workflow-wakeup".into(),
                "default".into(),
                Role::Writer,
                Some("notes".into()),
                60,
            )
            .await
            .unwrap();
        let scope = WorkflowRuntimeScope {
            credential_id: credential.id.clone(),
            collection: "notes".into(),
            wake_on_status: true,
            continue_after_commit: false,
            foreground_aware_continuation: false,
            #[cfg(feature = "agent-inbox")]
            sweep_expired_inbox: false,
            options: WorkflowTickOptions::new("observer".into()),
        };
        let before = owner.event_head().await.unwrap();
        owner
            .transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "user-created".into(),
                    body: json!({"topic": WORKFLOW_STATUS_TOPIC}),
                },
            }])
            .await
            .unwrap();
        let (_, cursor, matching, _) =
            status_wakeup(&db, &scope, 0, Some(before), Duration::ZERO).await;
        assert!(cursor.is_some());
        assert!(!matching);
        owner
            .durable_job(
                "notes".into(),
                serde_json::from_value(json!({
                    "op": "workflow_enqueue_observed",
                    "spec": {"idempotency_key": "observed", "steps": [
                        {"key": "verify", "task": {"kind": "verify", "payload": 1}}
                    ]}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let (_, cursor, matching, _) = status_wakeup(&db, &scope, 0, cursor, Duration::ZERO).await;
        assert!(cursor.is_some());
        assert!(matching);
        db.revoke_credential(credential.id).await.unwrap();
        let (_, cursor, matching, _) = status_wakeup(&db, &scope, 0, cursor, Duration::ZERO).await;
        assert!(cursor.is_none());
        assert!(!matching);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn scheduled_server_runtime_runs_only_under_the_scoped_writer_grant() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = !cfg!(feature = "sqlite-backend");
        let db = Arc::new(Database::open(options).await.unwrap());
        let (_, key) = db.provision_tenant("workflow-server".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let job = owner.durable_job("notes".into(), serde_json::from_value(json!({
            "op": "workflow_enqueue",
            "spec": {"idempotency_key": "verify", "steps": [
                {"key": "one", "task": {"kind": "verify", "payload": 1}},
                {"key": "two", "dependencies": ["one"], "task": {"kind": "verify", "payload": 2}}
            ]}
        })).unwrap()).await.unwrap();
        let JobResponse::Workflow { workflow } = job else {
            panic!("workflow enqueue response")
        };
        let scoped = db
            .issue_credential(
                "workflow-server".into(),
                "default".into(),
                Role::Writer,
                Some("notes".into()),
                60,
            )
            .await
            .unwrap();
        let reader = db
            .issue_credential(
                "workflow-server".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                60,
            )
            .await
            .unwrap();
        let scope = |id: String, collection: &str| WorkflowRuntimeScope {
            credential_id: id,
            collection: collection.into(),
            wake_on_status: false,
            continue_after_commit: false,
            foreground_aware_continuation: false,
            #[cfg(feature = "agent-inbox")]
            sweep_expired_inbox: false,
            options: WorkflowTickOptions::new("test-runner".into()),
        };
        assert!(matches!(
            step(
                &db,
                &scope(reader.id, "notes"),
                &mut WorkflowCursor::default()
            )
            .await,
            Err(relay_core::Error::Forbidden)
        ));
        assert!(matches!(
            step(
                &db,
                &scope(scoped.id.clone(), "other"),
                &mut WorkflowCursor::default()
            )
            .await,
            Err(relay_core::Error::Forbidden)
        ));
        let scopes = vec![scope(scoped.id, "notes")];
        validate(&scopes).unwrap();
        let (trigger, stop) = watch::channel(false);
        let handle = tokio::spawn(run_periodic(
            db.clone(),
            scopes,
            stop,
            Duration::from_millis(5),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let response = owner.durable_job("notes".into(), JobRequest::WorkflowInspect { id: workflow.id.clone() }).await.unwrap();
                if matches!(response, JobResponse::Workflow { workflow } if workflow.state == WorkflowState::Completed) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        trigger.send(true).unwrap();
        handle.await.unwrap();
        drop(owner);
        Arc::into_inner(db)
            .unwrap_or_else(|| panic!("runtime retained database"))
            .close()
            .await
            .unwrap();
    }
}
