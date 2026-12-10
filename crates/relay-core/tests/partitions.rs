use std::fs;

use relay_core::{DEFAULT_PARTITION, Database, Document, Error, Mutation, Options};
use rusqlite::{Connection, params};
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::tempdir;

fn insert(id: &str, value: i64) -> Mutation {
    Mutation::Insert {
        collection: "messages".into(),
        document: document(id, value),
    }
}

fn document(id: &str, value: i64) -> Document {
    Document {
        id: id.into(),
        body: json!({ "value": value }),
    }
}

async fn body(tenant: &relay_core::Tenant<'_>, id: &str) -> Option<Document> {
    tenant.get("messages".into(), id.into()).await.unwrap()
}

#[tokio::test]
async fn partition_keys_are_isolated_on_shared_shards_and_routes_survive_expansion() {
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options.clone()).await.unwrap();
    let (default_shard, default_key) = db.provision_tenant("acme".into()).await.unwrap();
    let (alice_shard, alice_key) = db
        .provision_partition("acme".into(), "alice-p".into(), "alice".into())
        .await
        .unwrap();
    let (bob_shard, bob_key) = db
        .provision_partition("acme".into(), "bob-p".into(), "bob".into())
        .await
        .unwrap();
    assert_eq!((default_shard, alice_shard, bob_shard), (1, 2, 1));
    assert!(matches!(
        db.provision_partition("acme".into(), "alice-p".into(), "bob".into())
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        db.provision_partition("unknown".into(), "p".into(), "bob".into())
            .await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        db.provision_partition("acme".into(), DEFAULT_PARTITION.into(), "alice".into())
            .await,
        Err(Error::Invalid(_))
    ));

    let default = db.authenticate(&default_key).await.unwrap();
    let alice = db.authenticate(&alice_key).await.unwrap();
    let bob = db.authenticate(&bob_key).await.unwrap();
    assert_eq!(
        (alice.id(), alice.partition_id(), alice.user_id()),
        ("acme", "alice-p", Some("alice"))
    );
    assert_eq!(
        (default.partition_id(), default.user_id()),
        (DEFAULT_PARTITION, None)
    );

    let (shared, other, same_shard) = tokio::join!(
        default.transact(vec![insert("same", 1), insert("default-only", 8)]),
        alice.transact(vec![insert("same", 2)]),
        bob.transact(vec![insert("same", 3)]),
    );
    shared.unwrap();
    other.unwrap();
    same_shard.unwrap();
    assert_eq!(body(&default, "same").await, Some(document("same", 1)));
    assert_eq!(body(&bob, "default-only").await, None);
    assert_eq!(body(&bob, "same").await, Some(document("same", 3)));
    assert_eq!(body(&alice, "same").await, Some(document("same", 2)));
    db.close().await.unwrap();

    options.initial_shards = 3;
    let db = Database::open(options).await.unwrap();
    let alice = db.authenticate(&alice_key).await.unwrap();
    assert_eq!(alice.shard_id(), alice_shard);
    assert_eq!(body(&alice, "same").await, Some(document("same", 2)));
    let (new_shard, _) = db
        .provision_partition("acme".into(), "new".into(), "new".into())
        .await
        .unwrap();
    assert_eq!(new_shard, 3);
    db.close().await.unwrap();
}

#[tokio::test]
async fn compare_and_swap_has_one_winner_and_rejects_stale_versions_after_recreation() {
    assert_compare_and_swap_revision_model(false).await;
    #[cfg(feature = "native-shared-wal")]
    assert_compare_and_swap_revision_model(true).await;
}

async fn assert_compare_and_swap_revision_model(native: bool) {
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options).await.unwrap();
    let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.transact(vec![insert("r", 0)]).await.unwrap();
    let read = || tenant.get_versioned("messages".into(), "r".into());
    let cas = |value, expected_version| Mutation::CompareAndSwap {
        collection: "messages".into(),
        document: document("r", value),
        expected_version,
    };

    let mut stale_versions = Vec::new();
    for round in 0..4 {
        let initial = read().await.unwrap().unwrap();
        let (one, two, three) = tokio::join!(
            tenant.transact(vec![cas(1, initial.version)]),
            tenant.transact(vec![cas(2, initial.version)]),
            tenant.transact(vec![cas(3, initial.version)]),
        );
        let mut winners = Vec::new();
        for (i, outcome) in [one, two, three].into_iter().enumerate() {
            match outcome {
                Ok(()) => winners.push(i as i64 + 1),
                Err(Error::VersionConflict) => (),
                Err(error) => panic!("unexpected compare-and-swap failure: {error}"),
            }
        }
        assert_eq!(winners.len(), 1);
        let winning = read().await.unwrap().unwrap();
        assert_eq!(winning.document, document("r", winners[0]));
        assert!(winning.version > initial.version);
        stale_versions.extend([initial.version, winning.version]);
        tenant
            .transact(vec![
                Mutation::Delete {
                    collection: "messages".into(),
                    id: "r".into(),
                },
                insert("r", round),
            ])
            .await
            .unwrap();
        let recreated = read().await.unwrap().unwrap();
        assert!(recreated.version > winning.version);
        for &stale in &stale_versions {
            assert!(matches!(
                tenant
                    .transact(vec![insert("rolled-back", 9), cas(4, stale)])
                    .await,
                Err(Error::VersionConflict)
            ));
            assert_eq!(body(&tenant, "rolled-back").await, None);
            assert_eq!(read().await.unwrap(), Some(recreated.clone()));
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn idempotency_is_atomic_partition_scoped_and_persists_across_restart() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
    let (_, other_key) = db
        .provision_partition("acme".into(), "other".into(), "alice".into())
        .await
        .unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let (one, two) = tokio::join!(
        tenant.transact_idempotent("req".into(), vec![insert("r", 1)]),
        tenant.transact_idempotent("req".into(), vec![insert("r", 1)]),
    );
    assert_eq!(one.unwrap(), two.unwrap());
    assert!(matches!(
        tenant
            .transact_idempotent("req".into(), vec![insert("r", 2)])
            .await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        tenant
            .transact_idempotent("failed".into(), vec![insert("rollback", 3), insert("r", 1)])
            .await,
        Err(Error::Conflict)
    ));
    tenant
        .transact_idempotent("failed".into(), vec![insert("rollback", 4)])
        .await
        .unwrap();
    db.authenticate(&other_key)
        .await
        .unwrap()
        .transact_idempotent("req".into(), vec![insert("r", 5)])
        .await
        .unwrap();
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert!(
        tenant
            .transact_idempotent("req".into(), vec![insert("r", 1)])
            .await
            .unwrap()
            .committed
    );
    assert_eq!(body(&tenant, "r").await, Some(document("r", 1)));
    assert_eq!(
        body(&tenant, "rollback").await,
        Some(document("rollback", 4))
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn version_one_catalog_and_shard_keep_their_data_and_keys() {
    let dir = tempdir().unwrap();
    let catalog = Connection::open(dir.path().join("catalog.db")).unwrap();
    catalog
        .execute_batch(
            "
        PRAGMA application_id = 0x52444341;
        PRAGMA user_version = 1;
        CREATE TABLE shards (id INTEGER PRIMARY KEY);
        CREATE TABLE tenants (
            id TEXT PRIMARY KEY, shard_id INTEGER NOT NULL REFERENCES shards(id),
            key_hash BLOB NOT NULL UNIQUE
        ) STRICT, WITHOUT ROWID;
        CREATE INDEX tenants_by_shard ON tenants(shard_id);
        INSERT INTO shards VALUES (1);
    ",
        )
        .unwrap();
    let key = "a".repeat(64);
    let hash = Sha256::digest(key.as_bytes());
    catalog
        .execute(
            "INSERT INTO tenants VALUES ('legacy', 1, ?1)",
            params![hash.as_slice()],
        )
        .unwrap();
    let path = dir.path().join("shards/shard-000001");
    fs::create_dir_all(&path).unwrap();
    let shard = Connection::open(path.join("data.db")).unwrap();
    shard
        .execute_batch(
            r#"
        PRAGMA application_id = 0x52445348;
        PRAGMA user_version = 1;
        CREATE TABLE shard_identity (id INTEGER PRIMARY KEY) STRICT;
        INSERT INTO shard_identity VALUES (1);
        CREATE TABLE documents (
            tenant_id TEXT NOT NULL, collection TEXT NOT NULL, id TEXT NOT NULL, body TEXT NOT NULL,
            PRIMARY KEY (tenant_id, collection, id)
        ) STRICT, WITHOUT ROWID;
        INSERT INTO documents VALUES ('legacy', 'messages', 'r', '{"value":7}');
    "#,
        )
        .unwrap();
    drop((catalog, shard));

    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options).await.unwrap();
    let legacy = db.authenticate(&key).await.unwrap();
    assert_eq!(
        (legacy.shard_id(), legacy.partition_id()),
        (1, DEFAULT_PARTITION)
    );
    let record = legacy
        .get_versioned("messages".into(), "r".into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.version, 1);
    assert_eq!(record.document, document("r", 7));
    let (new_shard, _) = db
        .provision_partition("legacy".into(), "new".into(), "alice".into())
        .await
        .unwrap();
    assert_eq!(new_shard, 2);
    db.close().await.unwrap();
}
