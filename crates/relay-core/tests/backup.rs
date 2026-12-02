use std::{fs, io::Write};

use relay_core::{Database, Document, Error, Mutation, Options};
use serde_json::json;
use tempfile::tempdir;

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn restores_routes_data_versions_and_idempotency_from_multiple_shards() {
    round_trip(false).await;
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_catalog_restores_routes_overflow_receipts_events_and_rotates_generation() {
    round_trip(true).await;
}

async fn round_trip(native: bool) {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");

    let mut options = Options::new(&data);
    options.native_storage = native;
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

    let create = |text: &str| Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: "m".into(),
            body: json!({"text": text}),
        },
    };
    let payload = "shared".repeat(2400);
    shared
        .transact_idempotent("req".into(), vec![create(&payload)])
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
    let event = shared
        .read_events(None, Default::default(), 5)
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
    let mut options = Options::new(&restored);
    options.native_storage = native;
    let db = Database::open(options).await.unwrap();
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
            .transact_idempotent("req".into(), vec![create(&payload)])
            .await
            .unwrap()
            .committed
    );
    let replay = shared
        .read_events(None, Default::default(), 5)
        .await
        .unwrap();
    assert_eq!(event.events, replay.events);
    assert_ne!(event.cursor.generation, replay.cursor.generation);
    assert!(matches!(
        shared
            .read_events(Some(event.cursor), Default::default(), 5)
            .await,
        Err(Error::ResyncRequired)
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn corrupt_backups_are_rejected_and_partial_restores_cannot_open() {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    corrupt_round_trip(dir.path(), &data, &backup, &restored, false).await;
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn interrupted_native_restore_can_be_quarantined_and_retried() {
    let dir = tempdir().unwrap();
    corrupt_round_trip(
        dir.path(),
        &dir.path().join("data"),
        &dir.path().join("backup"),
        &dir.path().join("restored"),
        true,
    )
    .await;
}

async fn corrupt_round_trip(
    root: &std::path::Path,
    data: &std::path::Path,
    backup: &std::path::Path,
    restored: &std::path::Path,
    native: bool,
) {
    let mut options = Options::new(data);
    options.native_storage = native;
    let db = Database::open(options).await.unwrap();
    db.backup_coordinated(root.join("good")).await.unwrap();
    db.backup(backup.to_owned()).await.unwrap();

    let path =
        backup
            .join("shards/shard-000001")
            .join(if native { "shard.archive" } else { "data.db" });
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"tampered")
        .unwrap();
    let error = Database::restore_backup(backup.to_owned(), restored.to_owned())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Layout(message) if message.contains("checksum mismatch")));
    assert!(matches!(
        Database::open(Options::new(restored)).await,
        Err(Error::Layout(_))
    ));
    let preserved = Database::quarantine_interrupted_backup(restored.to_owned())
        .await
        .unwrap();
    assert!(preserved.join(".relaydb-incomplete").is_file());
    Database::restore_backup(root.join("good"), restored.to_owned())
        .await
        .unwrap();
    let mut options = Options::new(restored);
    options.native_storage = native;
    Database::open(options)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn valid_native_archives_cannot_be_swapped_between_catalog_shards() {
    let dir = tempdir().unwrap();
    let mut opts = Options::new(dir.path().join("live"));
    opts.native_storage = true;
    opts.initial_shards = 2;
    let archive = dir.path().join("backup");
    let db = Database::open(opts).await.unwrap();
    db.backup(archive.clone()).await.unwrap();
    let manifest_path = archive.join("backup-manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let entries = manifest["shards"].as_array_mut().unwrap();
    entries.swap(0, 1);
    entries[0]["id"] = json!(1);
    entries[1]["id"] = json!(2);
    fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let one = archive.join("shards/shard-000001/shard.archive");
    let two = archive.join("shards/shard-000002/shard.archive");
    let tmp = archive.join("swapping.archive");
    fs::rename(&one, &tmp).unwrap();
    fs::rename(&two, &one).unwrap();
    fs::rename(&tmp, &two).unwrap();
    let result = Database::restore_backup(archive, dir.path().join("restored")).await;
    assert!(matches!(result,Err(Error::Layout(m)) if m.contains("identity")));
}
