use std::{process::Command, time::Duration};

use relay_core::{Database, Document, Error, Mutation, Options, SqlValue};
use rusqlite::{Connection, TransactionBehavior, params};
use serde_json::json;
use tempfile::tempdir;

fn document(id: &str, value: i64) -> Document {
    Document {
        id: id.into(),
        body: json!({ "value": value }),
    }
}

fn insert(id: &str, value: i64) -> Mutation {
    Mutation::Insert {
        collection: "messages".into(),
        document: document(id, value),
    }
}

#[tokio::test]
async fn shared_shard_crud_is_isolated_and_transactions_roll_back() {
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, alice_key) = db.provision_tenant("alice".into()).await.unwrap();
    let (_, bob_key) = db.provision_tenant("bob".into()).await.unwrap();
    assert!(matches!(
        db.provision_tenant("alice".into()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        db.authenticate(&"0".repeat(64)).await,
        Err(Error::Unauthorized)
    ));
    let alice = db.authenticate(&alice_key).await.unwrap();
    let bob = db.authenticate(&bob_key).await.unwrap();
    assert_eq!(alice.shard_id(), bob.shard_id());

    let (left, right) = tokio::join!(
        alice.transact(vec![insert("same", 1)]),
        bob.transact(vec![insert("same", 2), insert("bob-only", 3)])
    );
    left.unwrap();
    right.unwrap();
    assert!(matches!(
        alice
            .transact(vec![insert("rollback", 5), insert("same", 99)])
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        alice
            .transact(vec![Mutation::Delete {
                collection: "messages".into(),
                id: "bob-only".into()
            }])
            .await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        alice.list("messages".into(), None, 100).await.unwrap(),
        vec![document("same", 1)]
    );
    let first = bob.list("messages".into(), None, 1).await.unwrap();
    assert_eq!(first, vec![document("bob-only", 3)]);
    assert_eq!(
        bob.list("messages".into(), Some(first[0].id.clone()), 100)
            .await
            .unwrap(),
        vec![document("same", 2)]
    );

    alice
        .transact(vec![
            Mutation::Update {
                collection: "messages".into(),
                document: document("same", 4),
            },
            Mutation::Upsert {
                collection: "messages".into(),
                document: document("new", 6),
            },
        ])
        .await
        .unwrap();
    assert_eq!(
        alice.get("messages".into(), "same".into()).await.unwrap(),
        Some(document("same", 4))
    );
    alice
        .transact(vec![Mutation::Delete {
            collection: "messages".into(),
            id: "same".into(),
        }])
        .await
        .unwrap();
    assert_eq!(
        alice.get("messages".into(), "same".into()).await.unwrap(),
        None
    );
    assert_eq!(
        bob.get("messages".into(), "same".into()).await.unwrap(),
        Some(document("same", 2))
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn physical_shards_can_write_at_the_same_time() {
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options).await.unwrap();
    let (_, first_key) = db.provision_tenant("first".into()).await.unwrap();
    let (_, second_key) = db.provision_tenant("second".into()).await.unwrap();
    let first = db.authenticate(&first_key).await.unwrap();
    let second = db.authenticate(&second_key).await.unwrap();
    assert_eq!((first.shard_id(), second.shard_id()), (1, 2));

    // Hold a real, uncommitted write on shard 1 through shard 2's commit.
    let mut physical = Connection::open(dir.path().join("shards/shard-000001/data.db")).unwrap();
    let open_write = physical
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    open_write
        .execute(
            "INSERT INTO documents VALUES (?1, 'default', ?2, ?3, ?4, 1)",
            params!["first", "messages", "held", r#"{"value":1}"#],
        )
        .unwrap();

    let overlapping = async {
        let (read, write) = tokio::join!(
            first.get("messages".into(), "held".into()),
            second.transact(vec![insert("held", 2)]),
        );
        assert_eq!(read.unwrap(), None);
        write.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(2), overlapping)
        .await
        .unwrap();
    open_write.commit().unwrap();
    assert_eq!(
        first.get("messages".into(), "held".into()).await.unwrap(),
        Some(document("held", 1))
    );
    assert_eq!(
        second.get("messages".into(), "held".into()).await.unwrap(),
        Some(document("held", 2))
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn restart_preserves_routes_and_adding_shards_does_not_move_tenants() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (shard, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant
        .transact(vec![insert("before-restart", 7)])
        .await
        .unwrap();
    assert!(matches!(
        Database::open(options.clone()).await,
        Err(Error::DataDirInUse)
    ));
    db.close().await.unwrap();

    let mut expanded = options.clone();
    expanded.initial_shards = 2;
    let db = Database::open(expanded).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert_eq!(tenant.shard_id(), shard);
    assert_eq!(
        tenant
            .get("messages".into(), "before-restart".into())
            .await
            .unwrap(),
        Some(document("before-restart", 7))
    );
    assert_eq!(db.provision_tenant("next".into()).await.unwrap().0, 2);
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    assert_eq!(db.shard_ids().collect::<Vec<_>>(), vec![1, 2]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn administrative_sql_binds_values_and_rejects_side_effects() {
    let dir = tempdir().unwrap();
    let opts = Options::new(dir.path());
    let db = Database::open(opts).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let id = "x' OR 1=1 --";
    tenant
        .transact(vec![insert(id, 9), insert("other", 8)])
        .await
        .unwrap();
    let sql = "SELECT id, json_extract(body, '$.value') AS value FROM documents WHERE id = ?1";
    let rows = db
        .admin_query(1, sql.into(), vec![SqlValue::Text(id.into())], 10)
        .await
        .unwrap();
    assert_eq!(rows.columns, ["id", "value"]);
    assert_eq!(
        rows.rows,
        vec![vec![SqlValue::Text(id.into()), SqlValue::Integer(9)]]
    );
    for sql in [
        "DELETE FROM documents",
        "ATTACH DATABASE ':memory:' AS other",
        "PRAGMA user_version",
        "SELECT id FROM documents; SELECT 1",
        "SELECT load_extension('example')",
        "SELECT id FROM shard_identity",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT sum(n) FROM r",
    ] {
        assert!(
            db.admin_query(1, sql.into(), vec![], 10).await.is_err(),
            "{sql}"
        );
    }
    assert!(matches!(
        db.admin_query(1, "SELECT id FROM documents".into(), vec![], 1)
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        tenant
            .list("messages".into(), None, 10)
            .await
            .unwrap()
            .len(),
        2
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn missing_cataloged_shard_fails_startup_without_recreating_it() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    db.close().await.unwrap();
    let path = dir.path().join("shards/shard-000001/data.db");
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(
        Database::open(options).await,
        Err(Error::Layout(_))
    ));
    assert!(!path.exists());
}

#[test]
fn wal_recovers_after_unclean_process_exit() {
    let dir = tempdir().unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "unclean_exit_child", "--ignored"])
        .env("RELAYDB_CRASH_TEST_DIR", dir.path())
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(42),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(dir.path().join("shards/shard-000001/data.db-wal").is_file());

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Database::open(Options::new(dir.path())).await.unwrap();
        let token = std::fs::read_to_string(dir.path().join("test-key")).unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        assert_eq!(
            tenant.list("messages".into(), None, 20).await.unwrap(),
            vec![document("committed", 10)]
        );
        let outbox = tenant
            .read_events(None, Default::default(), 10)
            .await
            .unwrap();
        assert_eq!(outbox.events.len(), 1);
        assert_eq!(outbox.events[0].record_id, "committed");
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "subprocess fixture invoked by wal_recovers_after_unclean_process_exit"]
fn unclean_exit_child() {
    let path = std::path::PathBuf::from(std::env::var_os("RELAYDB_CRASH_TEST_DIR").unwrap());
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let db = Database::open(Options::new(&path)).await.unwrap();
        let (_, token) = db.provision_tenant("tenant".into()).await.unwrap();
        std::fs::write(path.join("test-key"), &token).unwrap();
        db.authenticate(&token)
            .await
            .unwrap()
            .transact(vec![insert("committed", 10)])
            .await
            .unwrap();

        let mut connection = Connection::open(path.join("shards/shard-000001/data.db")).unwrap();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        transaction
            .execute(
                "INSERT INTO documents VALUES ('tenant', 'default', 'messages', 'uncommitted', '{}', 1)",
                [],
            )
            .unwrap();
        std::process::exit(42);
    });
}

#[tokio::test]
async fn empty_catalog_cannot_adopt_existing_shards() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    db.close().await.unwrap();
    std::fs::File::create(dir.path().join("catalog.db")).unwrap();
    assert!(matches!(
        Database::open(options).await,
        Err(Error::Layout(_))
    ));
}

#[tokio::test]
async fn unpublished_shard_can_be_recovered_only_when_empty() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    Database::open(options.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let catalog = Connection::open(dir.path().join("catalog.db")).unwrap();
    catalog
        .execute("DELETE FROM shards WHERE id=1", [])
        .unwrap();
    let db = Database::open(options.clone()).await.unwrap();
    assert_eq!(db.shard_ids().collect::<Vec<_>>(), vec![1]);
    db.close().await.unwrap();

    catalog
        .execute("DELETE FROM shards WHERE id=1", [])
        .unwrap();
    let shard = Connection::open(dir.path().join("shards/shard-000001/data.db")).unwrap();
    shard
        .execute(
            "INSERT INTO documents VALUES ('tenant', 'default', 'messages', 'orphaned', '{}', 1)",
            [],
        )
        .unwrap();
    assert!(matches!(
        Database::open(options).await,
        Err(Error::Layout(_))
    ));
}

#[tokio::test]
async fn cached_authentication_routes_honor_revocation() {
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
    let id = {
        let tenant = db.authenticate(&key).await.unwrap();
        tenant.transact(vec![insert("cached", 1)]).await.unwrap();
        tenant.credential_id().to_string()
    };
    // A second authentication is served from the route cache.
    let cached = db.authenticate(&key).await.unwrap();
    assert_eq!(cached.id(), "acme");
    assert_eq!(
        cached.list("messages".into(), None, 10).await.unwrap(),
        vec![document("cached", 1)]
    );
    drop(cached);
    db.revoke_credential(id).await.unwrap();
    assert!(matches!(
        db.authenticate(&key).await,
        Err(Error::Unauthorized)
    ));
}

#[tokio::test]
async fn coalesced_commits_isolate_a_failing_request() {
    let dir = tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.transact(vec![insert("taken", 0)]).await.unwrap();

    // Submitting these together lets the writer coalesce their commits. The
    // conflicting insert must roll back alone while the others remain durable.
    let (a, b, c, d, e, f) = tokio::join!(
        tenant.transact(vec![insert("a", 1)]),
        tenant.transact(vec![insert("b", 2)]),
        tenant.transact(vec![insert("taken", 3)]),
        tenant.transact(vec![insert("d", 4), insert("d2", 5)]),
        tenant.transact(vec![insert("e", 6)]),
        tenant.transact(vec![insert("f", 7)]),
    );
    assert!(matches!(c, Err(Error::Conflict)));
    for result in [a, b, d, e, f] {
        result.unwrap();
    }
    assert_eq!(
        tenant.get("messages".into(), "taken".into()).await.unwrap(),
        Some(document("taken", 0))
    );
    for (id, value) in [("a", 1), ("b", 2), ("d", 4), ("e", 6), ("f", 7)] {
        assert_eq!(
            tenant.get("messages".into(), id.into()).await.unwrap(),
            Some(document(id, value))
        );
    }
    assert_eq!(
        tenant.get("messages".into(), "d2".into()).await.unwrap(),
        Some(document("d2", 5))
    );
    let ids = tenant
        .list("messages".into(), None, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|document| document.id)
        .collect::<Vec<_>>();
    assert_eq!(ids, ["a", "b", "d", "d2", "e", "f", "taken"]);
}
