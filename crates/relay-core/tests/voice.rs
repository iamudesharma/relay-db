use std::time::Duration;

use relay_core::{Database, Error, Options, VoiceTurn};
use tempfile::tempdir;
use tokio::time::timeout;

fn turn() -> VoiceTurn {
    VoiceTurn {
        transcript: "Get my balance".into(),
        generated: "Your balance is available.".into(),
    }
}

#[tokio::test]
async fn interruption_is_idempotent_and_late_work_cannot_commit() {
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    let session = calls
        .open_voice_session("s".into(), "c".into(), 60)
        .await
        .unwrap();
    let fence = session.fence;
    let mut cancellation = calls.voice_cancellation(fence.clone()).await.unwrap();
    assert!(matches!(
        other.commit_voice_turn(fence.clone(), turn()).await,
        Err(Error::StaleFence)
    ));

    let (left, right) = tokio::join!(
        calls.interrupt_voice_turn(fence.clone(), "barge-in".into()),
        calls.interrupt_voice_turn(fence.clone(), "barge-in".into())
    );
    let next = left.unwrap();
    assert_eq!(next, right.unwrap());
    assert_eq!(next.turn_epoch, 1);
    timeout(Duration::from_secs(1), cancellation.cancelled())
        .await
        .unwrap();
    assert!(matches!(
        calls.commit_voice_turn(fence.clone(), turn()).await,
        Err(Error::StaleFence)
    ));
    assert!(calls.voice_turn(fence).await.unwrap().is_none());

    let active = calls.voice_cancellation(next.clone()).await.unwrap();
    assert!(matches!(
        calls
            .interrupt_voice_turn(next.clone(), "barge-in".into())
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(!active.is_cancelled());
    calls.commit_voice_turn(next.clone(), turn()).await.unwrap();
    calls.commit_voice_turn(next.clone(), turn()).await.unwrap();
    assert!(matches!(
        calls
            .commit_voice_turn(
                next.clone(),
                VoiceTurn {
                    transcript: "keep first".into(),
                    generated: "conflict".into()
                },
            )
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(calls.voice_turn(next).await.unwrap(), Some(turn()));
    db.close().await.unwrap();
    assert!(active.is_cancelled());
}

#[tokio::test]
async fn restart_reissues_the_generation_and_preserves_completed_turns() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let original = calls
        .open_voice_session("s".into(), "c".into(), 120)
        .await
        .unwrap()
        .fence;
    calls
        .commit_voice_turn(original.clone(), turn())
        .await
        .unwrap();
    let waiting = calls
        .advance_voice_turn(original.clone(), "done".into())
        .await
        .unwrap();
    db.close().await.unwrap();

    let db = Database::open(options.clone()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let recovered = calls
        .open_voice_session("s".into(), "c".into(), 120)
        .await
        .unwrap()
        .fence;
    assert_ne!(recovered.generation, waiting.generation);
    assert_eq!(recovered.turn_epoch, waiting.turn_epoch);
    assert!(matches!(
        calls.commit_voice_turn(waiting, turn()).await,
        Err(Error::StaleFence)
    ));
    assert_eq!(calls.voice_turn(original).await.unwrap(), Some(turn()));
    calls
        .commit_voice_turn(recovered.clone(), turn())
        .await
        .unwrap();
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let next = calls.voice_session("s".into()).await.unwrap().fence;
    assert_eq!(next.turn_epoch, recovered.turn_epoch + 1);
    assert_eq!(calls.voice_turn(recovered).await.unwrap(), Some(turn()));
    db.close().await.unwrap();
}

fn lease(result: relay_core::VoiceResult) -> relay_core::VoiceLease {
    let relay_core::VoiceResult::Lease(lease) = result else {
        panic!("expected lease")
    };
    lease
}

async fn acquire(
    calls: &relay_core::Tenant<'_>,
    fence: relay_core::SessionFence,
) -> relay_core::VoiceLease {
    lease(
        calls
            .voice_action(relay_core::VoiceAction::Acquire {
                fence,
                previous: None,
                ttl_seconds: 30,
            })
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn exclusive_voice_lease_fences_media_and_cancels_provider_on_release() {
    use relay_core::{VoiceAction, VoiceFrame, VoiceFrameData};

    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let original = calls
        .open_voice_session("s".into(), "c".into(), 120)
        .await
        .unwrap()
        .fence;
    let owner = acquire(&calls, original.clone()).await;
    assert_eq!(owner.fence.turn_epoch, original.turn_epoch + 1);
    assert!(matches!(
        calls
            .voice_action(VoiceAction::Acquire {
                fence: owner.fence.clone(),
                previous: None,
                ttl_seconds: 30,
            })
            .await,
        Err(Error::VoiceLease)
    ));
    let renewed = lease(
        calls
            .voice_action(VoiceAction::Acquire {
                fence: owner.fence.clone(),
                previous: Some(owner.token.clone()),
                ttl_seconds: 30,
            })
            .await
            .unwrap(),
    );
    assert_eq!(
        (renewed.token, renewed.fence),
        (owner.token.clone(), owner.fence.clone())
    );
    assert!(matches!(
        calls.commit_voice_turn(owner.fence.clone(), turn()).await,
        Err(Error::VoiceLease)
    ));
    let mut frames = calls
        .subscribe_voice_frames(owner.fence.clone())
        .await
        .unwrap();
    let mut provider = calls
        .provider_cancellation(owner.fence.clone(), &owner.token)
        .await
        .unwrap();
    let packet = VoiceFrame {
        fence: owner.fence.clone(),
        sequence: 0,
        data: VoiceFrameData::Token {
            text: "first".into(),
        },
    };
    assert!(matches!(
        calls
            .publish_voice_frame("wrong".into(), packet.clone())
            .await,
        Err(Error::VoiceLease)
    ));
    calls
        .publish_voice_frame(owner.token.clone(), packet.clone())
        .await
        .unwrap();
    assert_eq!(*frames.recv().await.unwrap(), packet);
    assert!(matches!(
        calls
            .publish_voice_frame(owner.token.clone(), packet.clone())
            .await,
        Err(Error::VoiceFrameOrder)
    ));
    calls
        .voice_action(VoiceAction::Release {
            fence: owner.fence.clone(),
            lease: owner.token.clone(),
        })
        .await
        .unwrap();
    assert!(
        timeout(
            Duration::from_secs(1),
            provider.run(std::future::pending::<()>())
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(matches!(frames.recv().await, Err(Error::StaleFence)));
    let next = acquire(&calls, owner.fence).await;
    assert_ne!(next.token, owner.token);
    assert!(matches!(
        calls.publish_voice_frame(owner.token, packet).await,
        Err(Error::StaleFence)
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn context_uses_aligned_heard_text_and_caller_supplied_embeddings_under_a_budget() {
    use relay_core::{AlignmentPoint, VoiceAction, VoiceResult};
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let session = calls
        .open_voice_session("s".into(), "c".into(), 120)
        .await
        .unwrap();
    let owner = acquire(&calls, session.fence).await;
    let text = VoiceTurn {
        transcript: "say something".into(),
        generated: "héllo world".into(),
    };
    assert!(matches!(
        calls
            .finalize_voice_turn(
                owner.fence.clone(),
                text.clone(),
                Some(owner.token.clone()),
                Some(vec![AlignmentPoint {
                    end_ms: 10,
                    text_end: 2
                }])
            )
            .await,
        Err(Error::Invalid(_))
    ));
    let alignment = vec![
        AlignmentPoint {
            end_ms: 500,
            text_end: "héllo".len(),
        },
        AlignmentPoint {
            end_ms: 1200,
            text_end: text.generated.len(),
        },
    ];
    calls
        .finalize_voice_turn(
            owner.fence.clone(),
            text.clone(),
            Some(owner.token.clone()),
            Some(alignment),
        )
        .await
        .unwrap();
    let get_context = |budget_bytes| VoiceAction::Context {
        session_id: "s".into(),
        query_embedding: Some(vec![10.0, 0.0]),
        budget_bytes,
    };
    let VoiceResult::Context(before) = calls.voice_action(get_context(128)).await.unwrap() else {
        panic!("expected context")
    };
    assert_eq!(before.turns[0].heard_text, "");
    let VoiceResult::Playback(played) = calls
        .voice_action(VoiceAction::PlaybackAck {
            fence: owner.fence.clone(),
            lease: Some(owner.token.clone()),
            played_ms: 650,
        })
        .await
        .unwrap()
    else {
        panic!("expected playback")
    };
    assert_eq!(played.heard_text, "héllo");
    assert_eq!(played.original, text);
    let VoiceResult::Playback(retry) = calls
        .voice_action(VoiceAction::PlaybackAck {
            fence: owner.fence.clone(),
            lease: Some(owner.token.clone()),
            played_ms: 300,
        })
        .await
        .unwrap()
    else {
        panic!("expected playback")
    };
    assert_eq!(retry.played_ms, 650);
    assert!(matches!(
        calls
            .voice_action(VoiceAction::PlaybackAck {
                fence: owner.fence.clone(),
                lease: Some(owner.token.clone()),
                played_ms: 1300,
            })
            .await,
        Err(Error::Invalid(_))
    ));

    for (id, embedding) in [("closest", vec![1.0, 0.0]), ("other", vec![0.0, 1.0])] {
        calls
            .voice_action(VoiceAction::MemoryPut {
                fence: owner.fence.clone(),
                lease: Some(owner.token.clone()),
                id: id.into(),
                text: id.into(),
                embedding,
            })
            .await
            .unwrap();
    }
    let next = calls
        .interrupt_voice_playback(owner.fence.clone(), "interrupt".into(), 750)
        .await
        .unwrap();
    assert_eq!(
        calls
            .interrupt_voice_playback(owner.fence.clone(), "interrupt".into(), 750)
            .await
            .unwrap(),
        next
    );
    assert!(matches!(
        calls
            .interrupt_voice_playback(owner.fence.clone(), "interrupt".into(), 751)
            .await,
        Err(Error::IdempotencyConflict)
    ));
    let VoiceResult::Playback(sealed) = calls
        .voice_action(VoiceAction::PlaybackRead {
            fence: owner.fence.clone(),
        })
        .await
        .unwrap()
    else {
        panic!("expected sealed playback")
    };
    assert_eq!(
        (sealed.played_ms, sealed.heard_text.as_str()),
        (750, "héllo")
    );
    assert!(matches!(
        calls
            .voice_action(VoiceAction::PlaybackAck {
                fence: owner.fence.clone(),
                lease: Some(owner.token),
                played_ms: 1200
            })
            .await,
        Err(Error::StaleFence)
    ));
    let VoiceResult::Context(after) = calls.voice_action(get_context(128)).await.unwrap() else {
        panic!("expected context")
    };
    assert_eq!(after.fence, next);
    assert!(after.version > before.version);
    assert_eq!(after.turns[0].heard_text, "héllo");
    assert_eq!(after.memories[0].id, "closest");
    assert!(!serde_json::to_string(&after).unwrap().contains("world"));
    let VoiceResult::Context(bounded) = calls.voice_action(get_context(5)).await.unwrap() else {
        panic!("expected context")
    };
    assert!(bounded.included_text_bytes <= 5 && bounded.truncated);
    db.close().await.unwrap();
}

#[tokio::test]
async fn tool_claims_are_not_reissued_and_pending_calls_can_be_reconciled_after_restart() {
    use relay_core::{VoiceAction, VoiceResult};
    use serde_json::json;
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let session = calls
        .open_voice_session("s".into(), "c".into(), 120)
        .await
        .unwrap();
    let owner = acquire(&calls, session.fence).await;
    calls
        .voice_action(VoiceAction::SnapshotPut {
            fence: owner.fence.clone(),
            lease: Some(owner.token.clone()),
            expected_version: Some(0),
            value: json!({"mode":"clarify"}),
        })
        .await
        .unwrap();
    assert!(matches!(
        calls
            .voice_action(VoiceAction::SnapshotPut {
                fence: owner.fence.clone(),
                lease: Some(owner.token.clone()),
                expected_version: Some(0),
                value: json!({})
            })
            .await,
        Err(Error::VersionConflict)
    ));
    let begin = |owner: &relay_core::VoiceLease, id: &str, arguments| VoiceAction::ToolBegin {
        fence: owner.fence.clone(),
        lease: Some(owner.token.clone()),
        id: id.into(),
        tool: "calendar".into(),
        arguments,
    };
    let VoiceResult::Tool(claim) = calls
        .voice_action(begin(&owner, "scheduled", json!({"item":1})))
        .await
        .unwrap()
    else {
        panic!("expected tool")
    };
    let secret = claim.claim.unwrap();
    let VoiceResult::Tool(retry) = calls
        .voice_action(begin(&owner, "scheduled", json!({"item":1})))
        .await
        .unwrap()
    else {
        panic!("expected tool")
    };
    assert!(retry.claim.is_none() && retry.success.is_none());
    assert!(matches!(
        calls
            .voice_action(begin(&owner, "scheduled", json!({"item":2})))
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        calls
            .voice_action(VoiceAction::ToolFinish {
                session_id: "s".into(),
                id: "scheduled".into(),
                claim: "wrong".into(),
                success: true,
                result: json!({"confirmed":true}),
            })
            .await,
        Err(Error::Forbidden)
    ));
    for _ in 0..2 {
        calls
            .voice_action(VoiceAction::ToolFinish {
                session_id: "s".into(),
                id: "scheduled".into(),
                claim: secret.clone(),
                success: true,
                result: json!({"confirmed":true}),
            })
            .await
            .unwrap();
    }
    let VoiceResult::Tool(pending) = calls
        .voice_action(begin(&owner, "lost-response", json!({"item":3})))
        .await
        .unwrap()
    else {
        panic!("expected tool")
    };
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let recovered = calls.voice_session("s".into()).await.unwrap().fence;
    let owner = acquire(&calls, recovered).await;
    let VoiceResult::Snapshot(Some(snapshot)) = calls
        .voice_action(VoiceAction::SnapshotRead {
            session_id: "s".into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected snapshot")
    };
    assert_eq!(snapshot.value, json!({"mode":"clarify"}));
    assert_eq!(snapshot.version, 1);
    let VoiceResult::Tool(retry) = calls
        .voice_action(begin(&owner, "lost-response", json!({"item":3})))
        .await
        .unwrap()
    else {
        panic!("expected tool")
    };
    assert!(retry.claim.is_none());
    assert_eq!(retry.external_id, pending.external_id);
    let VoiceResult::Tool(result) = calls
        .voice_action(VoiceAction::ToolReconcile {
            fence: owner.fence,
            lease: owner.token,
            id: "lost-response".into(),
            external_id: retry.external_id,
            success: true,
            result: json!({"provider":"confirmed"}),
        })
        .await
        .unwrap()
    else {
        panic!("expected tool")
    };
    assert_eq!(result.success, Some(true));
    assert_eq!(result.result, Some(json!({"provider":"confirmed"})));
    db.close().await.unwrap();
}

#[tokio::test]
async fn lease_expiration_cancels_provider_and_requires_handoff() {
    use relay_core::{VoiceAction, VoiceFrame, VoiceFrameData};
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let session = calls
        .open_voice_session("s".into(), "c".into(), 60)
        .await
        .unwrap();
    let owner = lease(
        calls
            .voice_action(VoiceAction::Acquire {
                fence: session.fence,
                previous: None,
                ttl_seconds: 5,
            })
            .await
            .unwrap(),
    );
    let mut provider = calls
        .provider_cancellation(owner.fence.clone(), &owner.token)
        .await
        .unwrap();
    timeout(Duration::from_secs(7), provider.cancelled())
        .await
        .unwrap();
    assert!(provider.is_cancelled());
    assert!(matches!(
        calls
            .publish_voice_frame(
                owner.token,
                VoiceFrame {
                    fence: owner.fence.clone(),
                    sequence: 0,
                    data: VoiceFrameData::Audio { bytes: vec![1] },
                }
            )
            .await,
        Err(Error::VoiceLease)
    ));
    let successor = acquire(&calls, owner.fence.clone()).await;
    assert_eq!(successor.fence.turn_epoch, owner.fence.turn_epoch + 1);
    db.close().await.unwrap();
}

#[tokio::test]
async fn v5_voice_history_remains_available_after_the_playback_schema_upgrade() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("calls".into()).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let original = calls
        .open_voice_session("s".into(), "c".into(), 60)
        .await
        .unwrap()
        .fence;
    calls
        .commit_voice_turn(original.clone(), turn())
        .await
        .unwrap();
    db.close().await.unwrap();

    let shard = rusqlite::Connection::open(dir.path().join("shards/shard-000001/data.db")).unwrap();
    shard
        .execute_batch(
            "
        DROP TABLE online_migrations;
        DROP TABLE partition_retention;
        DROP TABLE partition_streams;
        DROP TABLE memory_terms;
        DROP TABLE memory_entries;
        DROP INDEX voice_turn_context;
        ALTER TABLE voice_sessions DROP COLUMN lease_token;
        ALTER TABLE voice_sessions DROP COLUMN lease_expires_at;
        ALTER TABLE voice_transitions DROP COLUMN played_ms;
        ALTER TABLE voice_turns DROP COLUMN alignment;
        ALTER TABLE voice_turns DROP COLUMN played_ms;
        ALTER TABLE voice_turns DROP COLUMN context_order;
        ALTER TABLE voice_turns DROP COLUMN conversation_id;
        DROP TABLE voice_context_versions;
        DROP TABLE voice_snapshots;
        DROP TABLE voice_memories;
        DROP TABLE voice_tool_calls;
        PRAGMA user_version=5;
    ",
        )
        .unwrap();
    drop(shard);
    let db = Database::open(options).await.unwrap();
    let calls = db.authenticate(&key).await.unwrap();
    let relay_core::VoiceResult::Context(context) = calls
        .voice_action(relay_core::VoiceAction::Context {
            session_id: "s".into(),
            query_embedding: None,
            budget_bytes: 128,
        })
        .await
        .unwrap()
    else {
        panic!("expected context")
    };
    assert_eq!(context.turns[0].fence, original);
    assert_eq!(context.turns[0].heard_text, turn().generated);
    assert_ne!(context.fence.generation, original.generation);
    db.close().await.unwrap();
}
