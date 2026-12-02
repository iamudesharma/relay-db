use relay_core::{Database, Document, Error, EventFilter, Mutation, Options};
use serde_json::json;
use tempfile::tempdir;

fn insert(id: &str) -> Mutation {
    Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: id.into(),
            body: json!({}),
        },
    }
}

#[tokio::test]
async fn event_order_filtering_atomicity_and_restore_generation() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("source");
    let db = Database::open(Options::new(&path)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let beginning = tenant.event_head().await.unwrap();
    assert_eq!(beginning.sequence, 0);
    tenant
        .transact_idempotent("batch".into(), vec![insert("first"), insert("second")])
        .await
        .unwrap();
    assert!(matches!(
        tenant
            .transact(vec![insert("rolled-back"), insert("first")])
            .await,
        Err(Error::Conflict)
    ));
    tenant
        .transact_idempotent("batch".into(), vec![insert("first"), insert("second")])
        .await
        .unwrap();

    let first = tenant
        .read_events(Some(beginning.clone()), EventFilter::default(), 1)
        .await
        .unwrap();
    assert!(first.has_more);
    let second = tenant
        .read_events(Some(first.cursor.clone()), EventFilter::default(), 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_eq!(
        first.events[0].transaction_id,
        second.events[0].transaction_id
    );
    assert_ne!(first.events[0].event_id, second.events[0].event_id);
    assert!(first.events[0].sequence < second.events[0].sequence);
    let filtered = tenant
        .read_events(
            Some(beginning.clone()),
            EventFilter {
                collection: Some("messages".into()),
                record_id: Some("second".into()),
                ..Default::default()
            },
            1,
        )
        .await
        .unwrap();
    assert_eq!(filtered.events, second.events);

    let backup = temp.path().join("backup");
    let restored = temp.path().join("restored");
    db.backup(backup.clone()).await.unwrap();
    Database::restore_backup(backup, restored.clone())
        .await
        .unwrap();
    let db = Database::open(Options::new(restored)).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert!(matches!(
        tenant
            .read_events(Some(beginning), EventFilter::default(), 10)
            .await,
        Err(Error::ResyncRequired)
    ));
    let events = tenant
        .read_events(None, EventFilter::default(), 10)
        .await
        .unwrap();
    assert_eq!(
        events.events,
        [first.events[0].clone(), second.events[0].clone()]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn durable_retention_rejects_missing_history() {
    let temp = tempdir().unwrap();
    let db = Database::open(Options::new(temp.path())).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let beginning = tenant.event_head().await.unwrap();
    tenant.transact(vec![insert("first")]).await.unwrap();
    let first = tenant.event_head().await.unwrap();
    for batch in 0..128 {
        tenant
            .transact(
                (0..32)
                    .map(|row| insert(&format!("{batch}-{row}")))
                    .collect(),
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        tenant
            .read_events(Some(beginning), EventFilter::default(), 1)
            .await,
        Err(Error::ResyncRequired)
    ));
    assert_eq!(
        tenant
            .read_events(Some(first), EventFilter::default(), 1)
            .await
            .unwrap()
            .events[0]
            .record_id,
        "0-0"
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn upgrading_a_v3_shard_keeps_old_cursors_and_unlabeled_history() {
    let temp = tempdir().unwrap();
    let options = Options::new(temp.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let origin = tenant.event_head().await.unwrap();
    tenant.transact(vec![insert("legacy")]).await.unwrap();
    db.close().await.unwrap();

    // Recreate the v3 outbox layout while preserving its committed data.
    let shard =
        rusqlite::Connection::open(temp.path().join("shards/shard-000001/data.db")).unwrap();
    shard
        .execute_batch(
            "
        DROP TABLE online_migrations;
        DROP TABLE IF EXISTS graph_keys;
        DROP TABLE partition_retention;
        DROP TABLE partition_streams;
        DROP TABLE memory_terms;
        DROP TABLE memory_entries;
        DROP TABLE voice_context_versions;
        DROP TABLE voice_snapshots;
        DROP TABLE voice_memories;
        DROP TABLE voice_tool_calls;
        DROP TABLE voice_turns;
        DROP TABLE voice_transitions;
        DROP TABLE voice_sessions;
        ALTER TABLE change_events DROP COLUMN conversation_id;
        ALTER TABLE change_events DROP COLUMN topic;
        ALTER TABLE change_events DROP COLUMN schema_version;
        PRAGMA user_version = 3;
    ",
        )
        .unwrap();
    drop(shard);
    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let old = tenant
        .read_events(Some(origin.clone()), EventFilter::default(), 8)
        .await
        .unwrap();
    assert_eq!(old.events[0].schema_version, 1);
    assert_eq!(old.events[0].record_id, "legacy");
    assert_eq!(old.events[0].topic, None);
    tenant
        .transact(vec![Mutation::Insert {
            collection: "messages".into(),
            document: Document {
                id: "new".into(),
                body: json!({"conversation_id":"room","topic":"voice"}),
            },
        }])
        .await
        .unwrap();
    let filtered = tenant
        .read_events(
            Some(origin),
            EventFilter {
                conversation_id: Some("room".into()),
                topic: Some("voice".into()),
                ..Default::default()
            },
            8,
        )
        .await
        .unwrap();
    assert_eq!(filtered.events.len(), 1);
    assert_eq!(filtered.events[0].record_id, "new");
    assert_eq!(filtered.events[0].schema_version, 2);
    db.close().await.unwrap();
}
