use std::{io, sync::Arc, time::Duration};

use relay_core::persistent_memory::{
    MemoryConsolidationStep, MemoryScope, PersistentMemoryRequest, PersistentMemoryResult,
};
use relay_core::{Database, Error, Result, with_request_deadline};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval_at},
};

use crate::ServerMetrics;

const PERIOD: Duration = Duration::from_secs(30);
const BATCH: u32 = 4;

/// A trusted local configuration binds expiry work to an existing writer identity.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistentExpiryScope {
    credential_id: String,
    collection: String,
    #[serde(default)]
    scope: MemoryScope,
    #[serde(default)]
    consolidation_review: Option<String>,
}

/// An opt-in sweep using one existing voice writer and its tenant partition.
#[cfg(feature = "workflow-event-triggers")]
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoiceExpiryScope {
    credential_id: String,
    #[serde(default = "default_reconnect_grace")]
    reconnect_grace_seconds: u64,
}

#[cfg(feature = "workflow-event-triggers")]
fn default_reconnect_grace() -> u64 {
    30
}

#[cfg(feature = "workflow-event-triggers")]
#[derive(Clone, Default, Serialize)]
pub struct VoiceExpiryMetrics {
    pub configured_scopes: usize,
    pub pages: u64,
    pub examined: u64,
    pub expired: u64,
    pub skipped: u64,
    pub retries: u64,
    pub authorization_failures: u64,
    pub errors: u64,
}

#[derive(Clone, Default, Serialize)]
pub struct PersistentExpiryMetrics {
    pub configured_scopes: usize,
    pub pages: u64,
    pub completed_passes: u64,
    pub removed_revisions: u64,
    pub retries: u64,
    pub authorization_failures: u64,
    pub errors: u64,
    pub consolidation_pages: u64,
    pub consolidation_completed_reviews: u64,
    #[cfg(feature = "workflow-event-triggers")]
    pub voice_sessions: VoiceExpiryMetrics,
}

#[cfg(feature = "workflow-event-triggers")]
pub(crate) fn validate_voice(scopes: &[VoiceExpiryScope], memory_scopes: usize) -> io::Result<()> {
    let mut ids = std::collections::HashSet::new();
    if scopes.len().saturating_add(memory_scopes) > 32
        || scopes.iter().any(|scope| {
            scope.credential_id.len() != 32
                || !scope.credential_id.bytes().all(|b| b.is_ascii_hexdigit())
                || scope.reconnect_grace_seconds > 3600
                || !ids.insert(&scope.credential_id)
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid voice session expiry configuration",
        ));
    }
    Ok(())
}

enum ScheduledScope {
    Memory(PersistentExpiryScope),
    #[cfg(feature = "workflow-event-triggers")]
    Voice(VoiceExpiryScope),
}

pub(crate) fn validate(scopes: &[PersistentExpiryScope]) -> io::Result<()> {
    if scopes.len() > 32
        || scopes.iter().any(|scope| {
            scope.credential_id.len() != 32
                || !scope.credential_id.bytes().all(|b| b.is_ascii_hexdigit())
                || scope.collection.is_empty()
                || scope.collection.len() > 128
                || scope.collection.contains('\0')
                || scope
                    .consolidation_review
                    .as_ref()
                    .is_some_and(|id| id.is_empty() || id.len() > 128 || id.contains('\0'))
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid persistent memory expiry configuration",
        ));
    }
    Ok(())
}

async fn page(
    db: &Database,
    scope: &PersistentExpiryScope,
    after: Option<String>,
) -> Result<PersistentMemoryResult> {
    let writer = db
        .authenticate_transport_identity(scope.credential_id.clone(), None)
        .await?;
    writer
        .persistent_memory(
            scope.collection.clone(),
            scope.scope,
            PersistentMemoryRequest::PurgeExpired {
                after,
                limit: Some(BATCH),
            },
        )
        .await
}

enum MaintenanceOutcome {
    Expiry {
        count: usize,
        next_after: Option<String>,
        complete: bool,
    },
    Review(MemoryConsolidationStep),
    #[cfg(feature = "workflow-event-triggers")]
    Voice(relay_core::VoiceExpiryPage),
}

async fn maintenance(
    db: &Database,
    scope: &ScheduledScope,
    after: Option<String>,
) -> Result<MaintenanceOutcome> {
    #[cfg(not(feature = "workflow-event-triggers"))]
    let ScheduledScope::Memory(scope) = scope;
    #[cfg(feature = "workflow-event-triggers")]
    let scope = match scope {
        ScheduledScope::Memory(scope) => scope,
        ScheduledScope::Voice(scope) => {
            let writer = db
                .authenticate_transport_identity(scope.credential_id.clone(), None)
                .await?;
            return writer
                .expire_voice_sessions_page(after, scope.reconnect_grace_seconds)
                .await
                .map(MaintenanceOutcome::Voice);
        }
    };
    if let Some(job) = &scope.consolidation_review {
        let writer = db
            .authenticate_transport_identity(scope.credential_id.clone(), None)
            .await?;
        writer
            .review_persistent_memory(&scope.collection, scope.scope, job)
            .await
            .map(MaintenanceOutcome::Review)
    } else {
        match page(db, scope, after).await? {
            PersistentMemoryResult::Purged {
                count,
                next_after,
                complete,
            } => Ok(MaintenanceOutcome::Expiry {
                count,
                next_after,
                complete,
            }),
            _ => Err(Error::Layout("unexpected memory expiry result".into())),
        }
    }
}

pub(crate) async fn run(
    db: Arc<Database>,
    scopes: Vec<PersistentExpiryScope>,
    #[cfg(feature = "workflow-event-triggers")] voice_scopes: Vec<VoiceExpiryScope>,
    metrics: ServerMetrics,
    stop: watch::Receiver<bool>,
) {
    let scopes = scopes.into_iter().map(ScheduledScope::Memory);
    #[cfg(feature = "workflow-event-triggers")]
    let scopes = scopes.chain(voice_scopes.into_iter().map(ScheduledScope::Voice));
    run_periodic(db, scopes.collect(), metrics, stop, PERIOD).await;
}

async fn run_periodic(
    db: Arc<Database>,
    scopes: Vec<ScheduledScope>,
    metrics: ServerMetrics,
    mut stop: watch::Receiver<bool>,
    period: Duration,
) {
    if scopes.is_empty() {
        let _ = stop.changed().await;
        return;
    }
    metrics.update_persistent_expiry(|m| {
        m.configured_scopes = scopes
            .iter()
            .filter(|scope| matches!(scope, ScheduledScope::Memory(_)))
            .count();
        #[cfg(feature = "workflow-event-triggers")]
        {
            m.voice_sessions.configured_scopes = scopes.len() - m.configured_scopes;
        }
    });
    let mut cursors = vec![None; scopes.len()];
    let mut next = (0..scopes.len()).cycle();
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = ticks.tick() => {}
        }
        let index = next.next().expect("at least one configured scope");
        let pending = with_request_deadline(
            Duration::from_secs(2),
            maintenance(&db, &scopes[index], cursors[index].clone()),
        );
        let outcome = tokio::select! {
            biased;
            _ = stop.changed() => return,
            outcome = pending => outcome,
        };
        metrics.update_persistent_expiry(|m| match outcome {
            Ok(MaintenanceOutcome::Expiry {
                count,
                next_after,
                complete,
            }) => {
                m.pages += 1;
                m.completed_passes += u64::from(complete);
                m.removed_revisions += count as u64;
                cursors[index] = next_after;
            }
            Ok(MaintenanceOutcome::Review(step)) => {
                m.consolidation_pages += u64::from(step.advanced);
                m.consolidation_completed_reviews +=
                    u64::from(step.advanced && step.progress.complete);
            }
            #[cfg(feature = "workflow-event-triggers")]
            Ok(MaintenanceOutcome::Voice(page)) => {
                m.voice_sessions.pages += 1;
                m.voice_sessions.examined += page.examined as u64;
                m.voice_sessions.expired += page.expired as u64;
                m.voice_sessions.skipped += page.skipped as u64;
                cursors[index] = page.next_after;
            }
            Err(error) => {
                let (authorization_failures, retries, errors) = match &scopes[index] {
                    ScheduledScope::Memory(_) => {
                        (&mut m.authorization_failures, &mut m.retries, &mut m.errors)
                    }
                    #[cfg(feature = "workflow-event-triggers")]
                    ScheduledScope::Voice(_) => (
                        &mut m.voice_sessions.authorization_failures,
                        &mut m.voice_sessions.retries,
                        &mut m.voice_sessions.errors,
                    ),
                };
                match error {
                    Error::Unauthorized | Error::Forbidden => *authorization_failures += 1,
                    Error::Overloaded
                    | Error::GraphOverload(_)
                    | Error::ShardUnavailable
                    | Error::Conflict
                    | Error::VersionConflict
                    | Error::DeadlineExceeded
                    | Error::WriteOutcomeUnknown
                    | Error::ResyncRequired => *retries += 1,
                    _ => *errors += 1,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_core::Options;
    use serde_json::json;

    #[cfg(feature = "workflow-event-triggers")]
    #[tokio::test]
    async fn voice_expiry_schedule_reauthenticates_scopes_and_records_one_committed_transition() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
        let (_, key) = db.provision_tenant("voice".into()).await.unwrap();
        let writer = db.authenticate(&key).await.unwrap();
        let revoked = db
            .issue_credential(
                writer.id().into(),
                writer.partition_id().into(),
                relay_core::Role::Writer,
                Some("voice".into()),
                60,
            )
            .await
            .unwrap();
        db.revoke_credential(revoked.id.clone()).await.unwrap();
        writer
            .open_voice_session("call".into(), "conversation".into(), 1)
            .await
            .unwrap();
        let scopes = vec![
            VoiceExpiryScope {
                credential_id: writer.credential_id().into(),
                reconnect_grace_seconds: 0,
            },
            VoiceExpiryScope {
                credential_id: revoked.id,
                reconnect_grace_seconds: 0,
            },
        ];
        validate_voice(&scopes, 0).unwrap();
        assert!(validate_voice(&scopes, 31).is_err());
        assert!(validate_voice(&[scopes[0].clone(), scopes[0].clone()], 0).is_err());
        let metrics = ServerMetrics::default();
        let (trigger, stop) = watch::channel(false);
        let task = tokio::spawn(run_periodic(
            db.clone(),
            scopes.into_iter().map(ScheduledScope::Voice).collect(),
            metrics.clone(),
            stop,
            Duration::from_millis(25),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = metrics.persistent_expiry().voice_sessions;
                if stats.expired == 1 && stats.authorization_failures != 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        trigger.send(true).unwrap();
        task.await.unwrap();
        let stats = metrics.persistent_expiry();
        assert_eq!(stats.configured_scopes, 0);
        assert_eq!(stats.voice_sessions.configured_scopes, 2);
        assert_eq!(stats.voice_sessions.expired, 1);
        assert_eq!(writer.event_head().await.unwrap().sequence, 1);
        Arc::into_inner(db)
            .unwrap_or_else(|| panic!("scheduler retained database"))
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn explicit_consolidation_scope_completes_one_durable_review() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
        let (_, credential) = db.provision_tenant("review".into()).await.unwrap();
        let writer = db.authenticate(&credential).await.unwrap();
        for id in ["first", "second"] {
            let request = serde_json::from_value(json!({
                "op":"remember", "id":id, "mutation_id":id, "input":{
                    "category":"reference", "key":"choice", "text":"consider the choice",
                    "valid_from_ms":1, "source":{"kind":"application","reference":"same"}}
            }))
            .unwrap();
            writer
                .persistent_memory("notes".into(), MemoryScope::Private, request)
                .await
                .unwrap();
        }
        let scope = serde_json::from_value(json!({
            "credential_id":writer.credential_id(), "collection":"notes", "consolidation_review":"audit-1"
        })).unwrap();
        validate(std::slice::from_ref(&scope)).unwrap();
        let metrics = ServerMetrics::default();
        let (trigger, stop) = watch::channel(false);
        let task = tokio::spawn(run_periodic(
            db.clone(),
            vec![ScheduledScope::Memory(scope)],
            metrics.clone(),
            stop,
            Duration::from_millis(5),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while metrics.persistent_expiry().consolidation_completed_reviews == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        trigger.send(true).unwrap();
        task.await.unwrap();
        let metrics = metrics.persistent_expiry();
        assert_eq!(metrics.consolidation_pages, 1);
        assert_eq!(metrics.removed_revisions, 0);
        let step = writer
            .review_persistent_memory("notes", MemoryScope::Private, "audit-1")
            .await
            .unwrap();
        assert!(!step.advanced);
        assert_eq!(
            (step.progress.examined, step.progress.exact_repeats),
            (2, 1)
        );
        Arc::into_inner(db)
            .unwrap_or_else(|| panic!("scheduler retained database"))
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn expiry_schedule_limits_deletion_to_configured_scope_and_stops() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
        let (_, selected) = db.provision_tenant("selected".into()).await.unwrap();
        let (_, unrelated) = db.provision_tenant("unrelated".into()).await.unwrap();
        let expires = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            + 1_500;
        for key in [&selected, &unrelated] {
            let writer = db.authenticate(key).await.unwrap();
            let remember = serde_json::from_value(json!({
                "op":"remember","id":"obsolete","mutation_id":"insert",
                "input":{"category":"preference","key":"format","text":"temporary",
                    "valid_from_ms":1,"retention_until_ms":expires,
                    "source":{"kind":"application","reference":"source"}}
            }))
            .unwrap();
            writer
                .persistent_memory("notes".into(), MemoryScope::Private, remember)
                .await
                .unwrap();
        }
        let writer = db.authenticate(&selected).await.unwrap();
        let scope = PersistentExpiryScope {
            credential_id: writer.credential_id().into(),
            collection: "notes".into(),
            scope: MemoryScope::Private,
            consolidation_review: None,
        };
        validate(std::slice::from_ref(&scope)).unwrap();
        let metrics = ServerMetrics::default();
        let (trigger, stop) = watch::channel(false);
        let task = tokio::spawn(run_periodic(
            db.clone(),
            vec![ScheduledScope::Memory(scope.clone())],
            metrics.clone(),
            stop,
            Duration::from_millis(10),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while metrics.persistent_expiry().removed_revisions == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        trigger.send(true).unwrap();
        task.await.unwrap();
        let report = metrics.persistent_expiry();
        assert_eq!(report.removed_revisions, 1);
        assert_eq!(report.configured_scopes, 1);
        assert!(report.pages >= 1);
        let remaining = page(&db, &scope, None).await.unwrap();
        assert!(matches!(
            remaining,
            PersistentMemoryResult::Purged { count: 0, .. }
        ));
        let other = db.authenticate(&unrelated).await.unwrap();
        let remaining = page(
            &db,
            &PersistentExpiryScope {
                credential_id: other.credential_id().into(),
                ..scope
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            remaining,
            PersistentMemoryResult::Purged { count: 1, .. }
        ));
        Arc::into_inner(db)
            .unwrap_or_else(|| panic!("scheduler retained database"))
            .close()
            .await
            .unwrap();
    }
}
