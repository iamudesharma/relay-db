use std::{fs, io::Write};

use relay_core::{Database, Document, Error, Mutation, Options};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn restores_routes_data_versions_and_idempotency_from_multiple_shards() {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");

    let mut options = Options::new(&data);
    options.initial_shards = 2;
    let db = Database::open(options).await.unwrap();
    let (shared_shard, shared_key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (user_shard, user_key) = db
        .provision_partition("tenant".into(), "user".into(), "user".into())
        .await
        .unwrap();
    assert_ne!(shared_shard, user_shard);
    let shared = db.authenticate(&shared_key).await.unwrap();
    let user = db.authenticate(&user_key).await.unwrap();

    let create = |text| Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: "m".into(),
            body: json!({"text": text}),
        },
    };
    shared
        .transact_idempotent("req".into(), vec![create("shared")])
        .await
        .unwrap();
    user.transact(vec![create("private")]).await.unwrap();
    let shared_record = shared
        .get_versioned("messages".into(), "m".into())
        .await
        .unwrap();
    let user_record = user
        .get_versioned("messages".into(), "m".into())
        .await
        .unwrap();
    let original_signing_key = db.token_signing_key().await.unwrap();
    db.backup(backup.clone()).await.unwrap();

    assert!(matches!(
        Database::open(Options::new(&backup)).await,
        Err(Error::Layout(_))
    ));
    assert!(
        Database::restore_backup(backup.clone(), data.clone())
            .await
            .is_err()
    );

    Database::restore_backup(backup, restored.clone())
        .await
        .unwrap();
    let db = Database::open(Options::new(&restored)).await.unwrap();
    assert!(db.token_signing_key().await.unwrap() != original_signing_key);
    let shared = db.authenticate(&shared_key).await.unwrap();
    let user = db.authenticate(&user_key).await.unwrap();
    assert_eq!(
        (shared.shard_id(), user.shard_id()),
        (shared_shard, user_shard)
    );
    assert_eq!(
        shared
            .get_versioned("messages".into(), "m".into())
            .await
            .unwrap(),
        shared_record
    );
    assert_eq!(
        user.get_versioned("messages".into(), "m".into())
            .await
            .unwrap(),
        user_record
    );
    assert!(
        shared
            .transact_idempotent("req".into(), vec![create("shared")])
            .await
            .unwrap()
            .committed
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn corrupt_backups_are_rejected_and_partial_restores_cannot_open() {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    let db = Database::open(Options::new(&data)).await.unwrap();
    db.backup(backup.clone()).await.unwrap();

    let path = backup.join("shards/shard-000001/data.db");
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"tampered")
        .unwrap();
    let error = Database::restore_backup(backup, restored.clone())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Layout(message) if message.contains("checksum mismatch")));
    assert!(matches!(
        Database::open(Options::new(&restored)).await,
        Err(Error::Layout(_))
    ));
}
