#![cfg(feature = "native-storage")]

use std::sync::{Arc, Barrier};

use relay_core::{Document, Error, EventFilter, Mutation, NativeShard, VersionedDocument};
use serde_json::json;
use tempfile::tempdir;

fn document(id: &str, value: i64) -> Document {
    Document {
        id: id.into(),
        body: json!({"value": value}),
    }
}

fn insert(id: &str, value: i64) -> Mutation {
    Mutation::Insert {
        collection: "messages".into(),
        document: document(id, value),
    }
}

#[test]
fn native_adapter_crud_listing_and_reopen() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("shard.native");
    let version = {
        let shard = NativeShard::open(&path, 1).unwrap();
        shard
            .transact("acme", "default", vec![insert("a", 1)], None)
            .unwrap();
        shard
            .transact(
                "acme",
                "default",
                vec![Mutation::Insert {
                    collection: "messages".into(),
                    document: document("b", 2),
                }],
                None,
            )
            .unwrap();
        let record = shard
            .get_versioned("acme", "default", "messages", "a")
            .unwrap()
            .unwrap();
        assert_eq!(record.document, document("a", 1));
        assert!(record.version > 0);
        let listed = shard.list("acme", "default", "messages", None, 10).unwrap();
        assert_eq!(listed, vec![document("a", 1), document("b", 2)]);
        let second = shard
            .list("acme", "default", "messages", Some("a"), 10)
            .unwrap();
        assert_eq!(second, vec![document("b", 2)]);
        shard
            .transact(
                "acme",
                "default",
                vec![Mutation::Update {
                    collection: "messages".into(),
                    document: document("a", 9),
                }],
                None,
            )
            .unwrap();
        let updated = shard
            .get_versioned("acme", "default", "messages", "a")
            .unwrap()
            .unwrap();
        assert!(updated.version > record.version);
        updated.version
    };
    let shard = NativeShard::open(&path, 1).unwrap();
    let reopened = shard
        .get_versioned("acme", "default", "messages", "a")
        .unwrap()
        .unwrap();
    assert_eq!(reopened.document, document("a", 9));
    assert!(reopened.version >= version);
    assert_eq!(
        shard.list("acme", "default", "messages", None, 10).unwrap(),
        vec![document("a", 9), document("b", 2)]
    );
}

#[test]
fn native_adapter_isolation_and_idempotency() {
    let directory = tempdir().unwrap();
    let shard = NativeShard::open(&directory.path().join("shard.native"), 2).unwrap();
    shard
        .transact("acme", "default", vec![insert("only", 1)], None)
        .unwrap();
    assert_eq!(
        shard
            .list("acme", "default", "messages", None, 10)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        shard
            .list("other", "default", "messages", None, 10)
            .unwrap()
            .len(),
        0
    );
    let mutation = insert("idem", 5);
    let first = shard
        .transact("acme", "default", vec![mutation.clone()], Some("request-1"))
        .unwrap();
    let retry = shard
        .transact("acme", "default", vec![mutation], Some("request-1"))
        .unwrap();
    assert_eq!(first, retry);
    assert_eq!(
        shard
            .list("acme", "default", "messages", None, 10)
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        shard.transact(
            "acme",
            "default",
            vec![insert("idem", 6)],
            Some("request-1")
        ),
        Err(Error::IdempotencyConflict)
    ));
}

#[test]
fn native_adapter_cas_has_one_winner_under_concurrency() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("shard.native");
    let shard = Arc::new(NativeShard::open(&path, 3).unwrap());
    shard
        .transact("acme", "default", vec![insert("r", 0)], None)
        .unwrap();
    let version = shard
        .get_versioned("acme", "default", "messages", "r")
        .unwrap()
        .unwrap()
        .version;
    let barrier = Arc::new(Barrier::new(2));
    let cas = |value: i64| {
        let shard = shard.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            barrier.wait();
            shard.transact(
                "acme",
                "default",
                vec![Mutation::CompareAndSwap {
                    collection: "messages".into(),
                    document: document("r", value),
                    expected_version: version,
                }],
                None,
            )
        })
    };
    let (first, second) = (cas(1), cas(2));
    let (first, second) = (first.join().unwrap(), second.join().unwrap());
    assert!(matches!(
        (first, second),
        (Ok(_), Err(Error::VersionConflict)) | (Err(Error::VersionConflict), Ok(_))
    ));
    let final_record = shard
        .get_versioned("acme", "default", "messages", "r")
        .unwrap()
        .unwrap();
    assert!(final_record.version > version);
    assert!(
        shard
            .transact(
                "acme",
                "default",
                vec![Mutation::Delete {
                    collection: "messages".into(),
                    id: "r".into()
                }],
                None
            )
            .is_ok()
    );
    assert!(
        shard
            .get("acme", "default", "messages", "r")
            .unwrap()
            .is_none()
    );
}

#[test]
fn native_adapter_events_and_cursors() {
    let directory = tempdir().unwrap();
    let shard = NativeShard::open(&directory.path().join("shard.native"), 4).unwrap();
    let beginning = shard.event_head("acme", "default").unwrap();
    assert_eq!(beginning.sequence, 0);
    shard
        .transact("acme", "default", vec![insert("a", 1)], None)
        .unwrap();
    shard
        .transact(
            "acme",
            "default",
            vec![
                Mutation::Update {
                    collection: "messages".into(),
                    document: Document {
                        id: "a".into(),
                        body: json!({"value": 2, "topic": "updates"}),
                    },
                },
                Mutation::Delete {
                    collection: "messages".into(),
                    id: "a".into(),
                },
            ],
            None,
        )
        .unwrap();
    let page = shard
        .replay("acme", "default", None, EventFilter::default(), 8)
        .unwrap();
    assert_eq!(page.events.len(), 3);
    assert_eq!(page.events[0].operation, "insert");
    assert_eq!(page.events[1].operation, "update");
    assert_eq!(page.events[1].topic.as_deref(), Some("updates"));
    assert_eq!(page.events[2].operation, "delete");
    assert!(page.cursor.sequence >= 3);
    assert_eq!(page.cursor.generation.len(), 32);
    let after = shard
        .replay(
            "acme",
            "default",
            Some(page.cursor.clone()),
            EventFilter::default(),
            8,
        )
        .unwrap();
    assert!(after.events.is_empty());
    let filtered = shard
        .replay(
            "acme",
            "default",
            None,
            EventFilter {
                topic: Some("updates".into()),
                ..EventFilter::default()
            },
            8,
        )
        .unwrap();
    assert_eq!(filtered.events.len(), 2);
    assert_eq!(filtered.events[1].operation, "delete");
    assert_eq!(filtered.events[1].topic.as_deref(), Some("updates"));
    assert!(shard.event_head("acme", "default").unwrap().sequence >= 3);
}

#[test]
fn native_adapter_unsupported_surfaces_are_explicit() {
    let directory = tempdir().unwrap();
    let shard = NativeShard::open(&directory.path().join("shard.native"), 5).unwrap();
    let row: Option<VersionedDocument> = shard
        .get_versioned("acme", "default", "messages", "missing")
        .unwrap();
    assert!(row.is_none());
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn native_and_sqlite_preserve_atomic_document_and_replay_semantics() {
    use relay_core::{Database, Options};
    let root = tempdir().unwrap();
    let db = Database::open(Options::new(root.path().join("sqlite")))
        .await
        .unwrap();
    let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
    let sqlite = db.authenticate(&key).await.unwrap();
    let native = NativeShard::open(&root.path().join("shard-native"), 1).unwrap();

    let inserts = vec![insert("a", 1), insert("b", 2)];
    for _ in 0..2 {
        sqlite
            .transact_idempotent("initial".into(), inserts.clone())
            .await
            .unwrap();
        native
            .transact("acme", "default", inserts.clone(), Some("initial"))
            .unwrap();
    }
    let rejected = vec![insert("partial", 3), insert("a", 99)];
    assert!(sqlite.transact(rejected.clone()).await.is_err());
    assert!(native.transact("acme", "default", rejected, None).is_err());
    let next = vec![
        Mutation::Update {
            collection: "messages".into(),
            document: document("b", 8),
        },
        Mutation::Delete {
            collection: "messages".into(),
            id: "a".into(),
        },
    ];
    sqlite.transact(next.clone()).await.unwrap();
    native.transact("acme", "default", next, None).unwrap();
    for id in ["a", "b", "partial"] {
        assert_eq!(
            sqlite.get("messages".into(), id.into()).await.unwrap(),
            native.get("acme", "default", "messages", id).unwrap(),
        );
    }
    let filter = EventFilter {
        collection: Some("messages".into()),
        ..Default::default()
    };
    let left = sqlite.read_events(None, filter.clone(), 8).await.unwrap();
    let right = native.replay("acme", "default", None, filter, 8).unwrap();
    let record_ids = |events: &[relay_core::ChangeEvent]| {
        events
            .iter()
            .map(|event| event.record_id.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(record_ids(&left.events), ["a", "b", "b", "a"]);
    assert_eq!(record_ids(&left.events), record_ids(&right.events));
    db.close().await.unwrap();
}

#[tokio::test]
async fn embedded_native_uses_catalog_routes_and_persists_large_documents_and_events() {
    use relay_core::{Database, Options};
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    options.native_storage = true;
    let db = Database::open(options.clone()).await.unwrap();
    let (shard, key) = db.provision_tenant("native".into()).await.unwrap();
    let (other_shard, other) = db.provision_tenant("other".into()).await.unwrap();
    assert_ne!(shard, other_shard);
    let large = Document {
        id: "large".into(),
        body: json!({"text":"x".repeat(16 * 1024)}),
    };
    let txn = vec![Mutation::Insert {
        collection: "notes".into(),
        document: large.clone(),
    }];
    let tenant = db.authenticate(&key).await.unwrap();
    tenant
        .transact_idempotent("receipt".into(), txn.clone())
        .await
        .unwrap();
    tenant
        .transact_idempotent("receipt".into(), txn)
        .await
        .unwrap();
    assert_eq!(
        tenant
            .read_events(None, EventFilter::default(), 8)
            .await
            .unwrap()
            .events
            .len(),
        1
    );
    assert!(
        db.authenticate(&other)
            .await
            .unwrap()
            .get("notes".into(), "large".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.doctor().await.is_err());
    db.close().await.unwrap();
    #[cfg(feature = "sqlite-backend")]
    assert!(Database::open(Options::new(dir.path())).await.is_err());
    let db = Database::open(options).await.unwrap();
    assert_eq!(
        db.authenticate(&key)
            .await
            .unwrap()
            .get("notes".into(), "large".into())
            .await
            .unwrap(),
        Some(large)
    );
    db.close().await.unwrap();
}

#[test]
fn repeated_mutations_follow_request_order_and_roll_back_together() {
    let dir = tempdir().unwrap();
    let shard = NativeShard::open(&dir.path().join("shard"), 1).unwrap();
    assert!(matches!(
        shard.transact(
            "t",
            "default",
            vec![insert("same", 1), insert("same", 2)],
            None
        ),
        Err(Error::Conflict)
    ));
    assert!(
        shard
            .get("t", "default", "messages", "same")
            .unwrap()
            .is_none()
    );
    let replace = Mutation::Update {
        collection: "messages".into(),
        document: document("same", 3),
    };
    let delete = Mutation::Delete {
        collection: "messages".into(),
        id: "same".into(),
    };
    shard
        .transact(
            "t",
            "default",
            vec![insert("same", 1), replace, delete],
            None,
        )
        .unwrap();
    assert!(
        shard
            .get("t", "default", "messages", "same")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        shard
            .replay("t", "default", None, EventFilter::default(), 8)
            .unwrap()
            .events
            .len(),
        3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_encoding_preserves_legacy_receipts_and_concurrent_cas() {
    use relay_core::{Database, Options};

    for &_global in &[
        false,
        #[cfg(feature = "native-shared-wal")]
        true,
    ] {
        let directory = tempdir().unwrap();
        let mut options = Options::new(directory.path());
        options.native_storage = true;
        #[cfg(feature = "native-shared-wal")]
        if _global {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        let initial = vec![insert("a", 1)];
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("acme".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant
            .transact_idempotent("legacy".into(), initial.clone())
            .await
            .unwrap();
        let baseline = tenant.event_head().await.unwrap();
        drop(tenant);
        db.close().await.unwrap();

        options.native_early_document_encoding = true;
        let db = Database::open(options.clone()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant
            .transact_idempotent("legacy".into(), initial)
            .await
            .unwrap();
        assert_eq!(tenant.event_head().await.unwrap(), baseline);

        let prior = tenant
            .get_versioned("messages".into(), "a".into())
            .await
            .unwrap()
            .unwrap();
        let compare = |value| Mutation::CompareAndSwap {
            collection: "messages".into(),
            document: document("a", value),
            expected_version: prior.version,
        };
        let begin = tokio::sync::Barrier::new(4);
        let submit = |value| {
            let begin = &begin;
            let tenant = &tenant;
            let mutation = compare(value);
            async move {
                begin.wait().await;
                (
                    value,
                    tenant
                        .transact_idempotent(format!("cas-{value}"), vec![mutation])
                        .await,
                )
            }
        };
        let (first, second, third, fourth) =
            tokio::join!(submit(2), submit(3), submit(4), submit(5));
        let mut winner = None;
        for (value, result) in [first, second, third, fourth] {
            match result {
                Ok(_) => assert!(winner.replace(value).is_none()),
                Err(error) => assert!(matches!(error, Error::VersionConflict), "{error}"),
            }
        }
        let winner = winner.unwrap();
        let committed = tenant
            .get_versioned("messages".into(), "a".into())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.document, document("a", winner));
        assert_eq!(committed.version, prior.version + 1);
        let cursor = tenant.event_head().await.unwrap();
        assert_eq!(cursor.sequence, baseline.sequence + 1);
        drop(tenant);
        db.close().await.unwrap();

        options.native_early_document_encoding = false;
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant
            .transact_idempotent(format!("cas-{winner}"), vec![compare(winner)])
            .await
            .unwrap();
        assert_eq!(tenant.event_head().await.unwrap(), cursor);
        assert_eq!(
            tenant
                .get_versioned("messages".into(), "a".into())
                .await
                .unwrap(),
            Some(committed),
        );
    }
}
