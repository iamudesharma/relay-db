#![cfg(feature = "native-shared-wal")]

use relay_core::{
    Database, Document, Error, EventFilter, Mutation, NativeDurability, Options, VoiceTurn,
};
use serde_json::json;

#[tokio::test]
async fn compact_document_and_voice_events_replay_after_shared_backup_restore() {
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("live");
    let mut options = Options::new(&live);
    options.native_storage = true;
    options.native_durability = NativeDurability::Global;
    options.native_compact_events = true;
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("alice".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("bob".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    let doc = Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: "row".into(),
            body: json!({"topic":"original"}),
        },
    };
    tenant.transact(vec![doc.clone()]).await.unwrap();
    let fence = tenant
        .open_voice_session("session".into(), "conversation".into(), 3600)
        .await
        .unwrap()
        .fence;
    let turn = VoiceTurn {
        transcript: "Remember the note".into(),
        generated: "Saved".into(),
    };
    tenant
        .commit_voice_turn(fence.clone(), turn.clone())
        .await
        .unwrap();
    tenant.commit_voice_turn(fence, turn).await.unwrap();
    let before = tenant
        .read_events(None, EventFilter::default(), 8)
        .await
        .unwrap();
    assert_eq!(before.events.len(), 2);
    assert_eq!(before.events[0].topic.as_deref(), Some("original"));
    assert_eq!(before.events[1].operation, "finalize_turn");
    assert_eq!(
        before.events[1].conversation_id.as_deref(),
        Some("conversation")
    );
    assert!(
        other
            .read_events(None, EventFilter::default(), 8)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    assert!(matches!(
        other
            .read_events(Some(before.cursor.clone()), EventFilter::default(), 8)
            .await,
        Err(Error::ResyncRequired)
    ));
    let sizes = db
        .native_shard_diagnostics(tenant.shard_id())
        .await
        .unwrap();
    assert!(sizes.document_bytes.event_outbox < 180);

    let archive = temp.path().join("archive");
    let restored = temp.path().join("restored");
    db.backup(archive.clone()).await.unwrap();
    Database::restore_backup(archive, restored.clone())
        .await
        .unwrap();
    options.data_dir = restored;
    options.native_compact_events = false;
    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let after = tenant
        .read_events(None, EventFilter::default(), 8)
        .await
        .unwrap();
    assert_eq!(before.events, after.events);
    assert_ne!(before.cursor.generation, after.cursor.generation);
    db.close().await.unwrap();
}
