#![cfg(feature = "agent-inbox")]

use relay_core::durable_jobs::{
    AgentInboxMessage, AgentInboxRequest, AgentInboxResult, AgentInboxState, AgentTask, JobRequest,
    JobResponse,
};
use relay_core::{Database, Error, IssuedCredential, Options, Role, Tenant};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TENANT: &str = "inbox-owner";
const COLLECTION: &str = "project";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

async fn job(
    actor: &Tenant<'_>,
    collection: &str,
    request: JobRequest,
) -> relay_core::Result<JobResponse> {
    Box::pin(actor.durable_job(collection.into(), request)).await
}

async fn inbox(
    actor: &Tenant<'_>,
    request: AgentInboxRequest,
) -> relay_core::Result<AgentInboxResult> {
    let JobResponse::AgentInbox { result } =
        job(actor, COLLECTION, JobRequest::AgentInbox { request }).await?
    else {
        panic!("expected inbox result");
    };
    Ok(*result)
}

async fn message(
    actor: &Tenant<'_>,
    request: AgentInboxRequest,
) -> relay_core::Result<AgentInboxMessage> {
    let AgentInboxResult::Message { message } = inbox(actor, request).await? else {
        panic!("expected inbox message");
    };
    Ok(message)
}

async fn checkpoint(actor: &Tenant<'_>, request: Value) -> AgentTask {
    let JobResponse::TaskCheckpoint { checkpoint } = job(
        actor,
        COLLECTION,
        JobRequest::TaskCheckpoint {
            request: serde_json::from_value(request).unwrap(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected task checkpoint");
    };
    *checkpoint
}

async fn issue(
    db: &Database,
    tenant: &str,
    identity: &str,
    role: Role,
    collection: &str,
) -> IssuedCredential {
    db.issue_agent_identity_credential(
        tenant.into(),
        "default".into(),
        identity.into(),
        role,
        Some(collection.into()),
        300,
    )
    .await
    .unwrap()
}

fn send(
    task: &AgentTask,
    recipient: &str,
    key: &str,
    expires_at_ms: i64,
    payload: Value,
) -> AgentInboxRequest {
    AgentInboxRequest::Send {
        task_id: task.id.clone(),
        recipient_agent_id: recipient.into(),
        idempotency_key: key.into(),
        expires_at_ms,
        payload,
    }
}

fn list(task: &AgentTask, after: Option<String>, limit: u32) -> AgentInboxRequest {
    AgentInboxRequest::List {
        task_id: task.id.clone(),
        after,
        limit,
    }
}

async fn page(
    actor: &Tenant<'_>,
    request: AgentInboxRequest,
) -> (Vec<AgentInboxMessage>, Option<String>) {
    let AgentInboxResult::Page {
        messages,
        next_after,
    } = inbox(actor, request).await.unwrap()
    else {
        panic!("expected inbox page");
    };
    (messages, next_after)
}

async fn identity(db: &Database, tenant: &str) -> String {
    db.create_agent_identity(tenant.into(), "default".into(), None)
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn bidirectional_handoff_is_ordered_private_and_recovers_from_archive() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        Box::pin(exchange_and_restore(native)).await;
    }
}

async fn exchange_and_restore(native: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path().join("live"));
    options.native_storage = native;
    let mut db = Database::open(options.clone()).await.unwrap();
    let (_, root_key) = db.provision_tenant(TENANT.into()).await.unwrap();
    db.provision_tenant("other".into()).await.unwrap();
    let owner_id = identity(&db, TENANT).await;
    let peer_id = identity(&db, TENANT).await;
    let local_id = identity(&db, TENANT).await;
    let outsider_id = identity(&db, "other").await;
    let owner_key = issue(&db, TENANT, &owner_id, Role::Writer, COLLECTION).await;
    let peer_key = issue(&db, TENANT, &peer_id, Role::Writer, COLLECTION).await;
    let peer_reader = issue(&db, TENANT, &peer_id, Role::Reader, COLLECTION).await;
    let wrong_scope = issue(&db, TENANT, &peer_id, Role::Writer, "other-project").await;
    let local_key = issue(&db, TENANT, &local_id, Role::Writer, COLLECTION).await;
    let outsider_key = issue(&db, "other", &outsider_id, Role::Writer, COLLECTION).await;
    let owner = db.authenticate(&owner_key.api_key).await.unwrap();
    let peer = db.authenticate(&peer_key.api_key).await.unwrap();
    let reader = db.authenticate(&peer_reader.api_key).await.unwrap();
    let wrong_project = db.authenticate(&wrong_scope.api_key).await.unwrap();
    let unrelated = db.authenticate(&local_key.api_key).await.unwrap();
    let outsider = db.authenticate(&outsider_key.api_key).await.unwrap();
    let unregistered = db.authenticate(&root_key).await.unwrap();
    let task = checkpoint(
        &owner,
        json!({"op":"start","idempotency_key":"draft","context":{"stage":1}}),
    )
    .await;
    let expires = now_ms() + 60_000;
    assert!(matches!(
        message(
            &owner,
            send(&task, &peer_id, "premature", expires, json!({}))
        )
        .await,
        Err(Error::NotFound)
    ));
    let task = checkpoint(
        &owner,
        json!({
            "op":"transition","id":task.id,"expected_version":task.version,"operation_key":"offer",
            "action":{"action":"offer","agent_id":peer_id}
        }),
    )
    .await;
    let initial_head = owner.event_head().await.unwrap();
    let progress = send(
        &task,
        &peer_id,
        "progress",
        expires,
        json!({"stage":"ready"}),
    );
    let (watch, first) = tokio::join!(
        inbox(
            &reader,
            AgentInboxRequest::Watch {
                task_id: task.id.clone(),
                after: None,
                limit: 1,
            }
        ),
        message(&owner, progress.clone()),
    );
    let first = first.unwrap();
    let AgentInboxResult::Notification {
        deliveries,
        unread_in_page,
        ..
    } = watch.unwrap()
    else {
        panic!("expected a notification");
    };
    assert_eq!(unread_in_page, 1);
    assert_eq!(deliveries[0].message, first);
    let received_revision = deliveries[0].revision;
    assert_eq!(message(&owner, progress.clone()).await.unwrap(), first);
    assert!(matches!(
        message(
            &owner,
            send(
                &task,
                &peer_id,
                "progress",
                expires + 1,
                json!({"stage":"ready"})
            )
        )
        .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        message(
            &owner,
            send(
                &task,
                &peer_id,
                "progress",
                expires,
                json!({"stage":"changed"})
            )
        )
        .await,
        Err(Error::IdempotencyConflict)
    ));
    let second = message(
        &owner,
        send(
            &task,
            &peer_id,
            "next",
            expires,
            json!({"stage":"verified"}),
        ),
    )
    .await
    .unwrap();
    let outcome = message(
        &peer,
        send(
            &task,
            &owner_id,
            "tool",
            expires,
            json!({"tool":"verify","result":true}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        (
            first.sender_agent_id.as_str(),
            outcome.sender_agent_id.as_str()
        ),
        (owner_id.as_str(), peer_id.as_str())
    );
    assert_eq!(page(&owner, list(&task, None, 16)).await.0, [outcome]);
    let (messages, after) = page(&reader, list(&task, None, 1)).await;
    assert_eq!(messages.as_slice(), std::slice::from_ref(&first));
    assert_eq!(after.as_deref(), Some(first.cursor.as_str()));
    assert_eq!(
        page(&reader, list(&task, after, 1)).await,
        (vec![second.clone()], None)
    );

    for denied in [&unrelated, &outsider] {
        assert!(page(denied, list(&task, None, 16)).await.0.is_empty());
        assert!(matches!(
            message(
                denied,
                AgentInboxRequest::Acknowledge {
                    id: first.id.clone()
                }
            )
            .await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            message(
                denied,
                send(&task, &peer_id, "forged", expires, json!(true))
            )
            .await,
            Err(Error::NotFound)
        ));
    }
    assert!(matches!(
        inbox(&unregistered, list(&task, None, 16)).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        inbox(&wrong_project, list(&task, None, 16)).await,
        Err(Error::Forbidden)
    ));
    let ack = AgentInboxRequest::Acknowledge {
        id: first.id.clone(),
    };
    assert!(matches!(
        message(&reader, ack.clone()).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        message(
            &peer,
            AgentInboxRequest::AcknowledgeFenced {
                id: first.id.clone(),
                revision: received_revision + 1,
            }
        )
        .await,
        Err(Error::VersionConflict)
    ));
    let acknowledged = message(
        &peer,
        AgentInboxRequest::AcknowledgeFenced {
            id: first.id.clone(),
            revision: received_revision,
        },
    )
    .await
    .unwrap();
    assert_eq!(acknowledged.state, AgentInboxState::Acknowledged);
    assert_eq!(message(&peer, ack.clone()).await.unwrap(), acknowledged);
    let cancel = AgentInboxRequest::Cancel { id: second.id };
    assert!(matches!(
        message(&peer, cancel.clone()).await,
        Err(Error::NotFound)
    ));
    let cancelled = message(&owner, cancel.clone()).await.unwrap();
    assert_eq!(cancelled.state, AgentInboxState::Cancelled);
    assert_eq!(message(&owner, cancel).await.unwrap(), cancelled);
    assert_eq!(
        page(&peer, list(&task, None, 16)).await.0.as_slice(),
        std::slice::from_ref(&acknowledged)
    );
    assert_eq!(owner.event_head().await.unwrap(), initial_head);

    let accepted = checkpoint(
        &peer,
        json!({
            "op":"transition","id":task.id,"expected_version":task.version,"operation_key":"accept",
            "action":{"action":"accept"}
        }),
    )
    .await;
    assert_eq!(accepted.owner_agent_id, peer_id);
    assert!(matches!(
        message(
            &owner,
            send(&task, &peer_id, "stale-send", expires, json!(null))
        )
        .await,
        Err(Error::NotFound)
    ));
    assert_eq!(message(&owner, progress).await.unwrap(), acknowledged);
    db.revoke_credential(peer_key.id).await.unwrap();
    assert!(matches!(
        inbox(&peer, list(&task, None, 16)).await,
        Err(Error::Unauthorized)
    ));
    let replacement = issue(&db, TENANT, &peer_id, Role::Writer, COLLECTION).await;
    let archive = root.path().join("archive");
    db.backup(archive.clone()).await.unwrap();
    db = Database::open(options.clone()).await.unwrap();
    let peer = db.authenticate(&replacement.api_key).await.unwrap();
    assert_eq!(message(&peer, ack.clone()).await.unwrap(), acknowledged);
    db.purge_tenant(TENANT.into()).await.unwrap();
    assert!(matches!(
        inbox(&peer, list(&task, None, 16)).await,
        Err(Error::Unauthorized)
    ));
    db.provision_tenant(TENANT.into()).await.unwrap();
    let new_identity = identity(&db, TENANT).await;
    let key = issue(&db, TENANT, &new_identity, Role::Writer, COLLECTION).await;
    let recreated = db.authenticate(&key.api_key).await.unwrap();
    assert!(page(&recreated, list(&task, None, 16)).await.0.is_empty());
    db.close().await.unwrap();

    options.data_dir = root.path().join("restored");
    Database::restore_backup(archive, options.data_dir.clone())
        .await
        .unwrap();
    let restored = Database::open(options).await.unwrap();
    let peer = restored.authenticate(&replacement.api_key).await.unwrap();
    assert_eq!(message(&peer, ack).await.unwrap(), acknowledged);
    assert!(matches!(
        restored.authenticate(&peer_key.api_key).await,
        Err(Error::Unauthorized)
    ));
    restored.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_transitions_and_bounded_expiry_never_reuse_message_identity() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        Box::pin(expiry_and_races(native)).await;
    }
}

async fn expiry_and_races(native: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path().join("live"));
    options.native_storage = native;
    let db = Database::open(options.clone()).await.unwrap();
    let (_, operator_key) = db.provision_tenant(TENANT.into()).await.unwrap();
    let operator = db.authenticate(&operator_key).await.unwrap();
    let owner_id = identity(&db, TENANT).await;
    let peer_id = identity(&db, TENANT).await;
    let owner_key = issue(&db, TENANT, &owner_id, Role::Writer, COLLECTION).await;
    let peer_key = issue(&db, TENANT, &peer_id, Role::Writer, COLLECTION).await;
    let owner = db.authenticate(&owner_key.api_key).await.unwrap();
    let peer = db.authenticate(&peer_key.api_key).await.unwrap();
    let task = checkpoint(
        &owner,
        json!({"op":"start","idempotency_key":"draft","context":{}}),
    )
    .await;
    let task = checkpoint(
        &owner,
        json!({
            "op":"transition","id":task.id,"expected_version":task.version,"operation_key":"offer",
            "action":{"action":"offer","agent_id":peer_id}
        }),
    )
    .await;
    let expires = now_ms() + 1500;
    let request = send(&task, &peer_id, "short-lived", expires, json!(1));
    let (a, b) = tokio::join!(
        message(&owner, request.clone()),
        message(&owner, request.clone())
    );
    let first = a.unwrap();
    assert_eq!(b.unwrap(), first);
    let ack = AgentInboxRequest::Acknowledge {
        id: first.id.clone(),
    };
    let cancel = AgentInboxRequest::Cancel {
        id: first.id.clone(),
    };
    let (a, b) = tokio::join!(message(&peer, ack.clone()), message(&owner, cancel));
    assert!(matches!(
        (a, b),
        (Ok(_), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(_))
    ));
    assert!(matches!(
        message(
            &owner,
            send(
                &task,
                &peer_id,
                "too-large",
                expires,
                json!("x".repeat(2049))
            )
        )
        .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        inbox(&peer, list(&task, None, 17)).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        inbox(&owner, AgentInboxRequest::SweepExpired { limit: 8 }).await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        inbox(&operator, AgentInboxRequest::SweepExpired { limit: 8 }).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        inbox(&operator, AgentInboxRequest::SweepExpired { limit: 1 })
            .await
            .unwrap(),
        AgentInboxResult::Swept { removed: 0 }
    ));
    db.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(
        expires.saturating_sub(now_ms()).max(0) as u64 + 20,
    ))
    .await;
    let db = Database::open(options).await.unwrap();
    let operator = db.authenticate(&operator_key).await.unwrap();
    let owner = db.authenticate(&owner_key.api_key).await.unwrap();
    let peer = db.authenticate(&peer_key.api_key).await.unwrap();
    assert!(page(&peer, list(&task, None, 16)).await.0.is_empty());
    assert!(matches!(
        message(&peer, ack.clone()).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        inbox(&operator, AgentInboxRequest::SweepExpired { limit: 1 })
            .await
            .unwrap(),
        AgentInboxResult::Swept { removed: 1 }
    ));
    assert!(matches!(
        inbox(&operator, AgentInboxRequest::SweepExpired { limit: 1 })
            .await
            .unwrap(),
        AgentInboxResult::Swept { removed: 0 }
    ));
    assert!(matches!(
        message(&owner, request).await,
        Err(Error::Invalid(_))
    ));
    let replacement = message(
        &owner,
        send(&task, &peer_id, "short-lived", now_ms() + 20_000, json!(2)),
    )
    .await
    .unwrap();
    assert_ne!(replacement.id, first.id);
    assert!(matches!(message(&peer, ack).await, Err(Error::NotFound)));
    assert_eq!(
        page(&peer, list(&task, Some(first.cursor), 16)).await.0,
        [replacement]
    );
    db.close().await.unwrap();
}
