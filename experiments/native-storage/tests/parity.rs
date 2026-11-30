use anyhow::Result;
use relay_core::{Database, EventFilter, Options};
use relay_native_storage_research::{Document, Mutation, Rejection, Store};
use serde_json::json;

const A: (&str, &str) = ("team", "default");
const B: (&str, &str) = ("team", "private");
const C: (&str, &str) = ("other", "default");
const COLLECTION: &str = "notes";

fn insert(id: &str, value: u32) -> Mutation {
    Mutation::Insert {
        collection: COLLECTION.into(),
        document: Document {
            id: id.into(),
            body: json!({"value": value}),
        },
    }
}

async fn apply(
    native: &Store,
    sqlite: &relay_core::Tenant<'_>,
    scope: (&str, &str),
    key: &str,
    mutations: &[Mutation],
    expected: Option<Rejection>,
) -> Result<()> {
    let sqlite_batch = serde_json::from_value(serde_json::to_value(mutations)?)?;
    let sqlite_result = sqlite.transact_idempotent(key.into(), sqlite_batch).await;
    let native_result = native.transact(scope, Some(key), mutations);
    match expected {
        None => {
            assert!(sqlite_result?.committed);
            native_result?;
        }
        Some(expected) => {
            use relay_core::Error;
            let error = match sqlite_result.unwrap_err() {
                Error::Conflict => Rejection::Conflict,
                Error::NotFound => Rejection::NotFound,
                Error::VersionConflict => Rejection::VersionConflict,
                Error::IdempotencyConflict => Rejection::IdempotencyConflict,
                unexpected => panic!("unexpected SQLite result {unexpected:?}"),
            };
            assert_eq!(error, expected);
            assert_eq!(
                native_result.unwrap_err().downcast::<Rejection>()?,
                expected
            );
        }
    }
    Ok(())
}

async fn compare(
    store: &Store,
    tenant: &relay_core::Tenant<'_>,
    scope: (&str, &str),
) -> Result<()> {
    for id in ["a", "ab", "z", "é", "rolled-back", "missing"] {
        let baseline = tenant.get_versioned(COLLECTION.into(), id.into()).await?;
        let native = store.get(scope, COLLECTION, id)?;
        assert_eq!(
            baseline.map(|record| (record.document.id, record.document.body, record.version)),
            native.map(|record| (record.document.id, record.document.body, record.version)),
        );
    }
    for after in [None, Some("a"), Some("ab"), Some("é")] {
        let baseline = tenant
            .list_versioned(COLLECTION.into(), after.map(str::to_owned), 2)
            .await?;
        let native = store.list(scope, COLLECTION, after, 2)?;
        assert_eq!(
            baseline
                .into_iter()
                .map(|record| (record.document.id, record.version))
                .collect::<Vec<_>>(),
            native
                .into_iter()
                .map(|record| (record.document.id, record.version))
                .collect::<Vec<_>>(),
        );
    }

    let mut cursor = None;
    let mut since = 0;
    loop {
        let baseline = tenant
            .read_events(cursor, EventFilter::default(), 2)
            .await?;
        let native = store.replay(scope, since, 2)?;
        assert_eq!(baseline.events.len(), native.len());
        for (expected, actual) in baseline.events.iter().zip(native) {
            assert_eq!(expected.sequence as u64, actual.sequence);
            assert_eq!(expected.collection, actual.collection);
            assert_eq!(expected.record_id, actual.record_id);
            assert_eq!(json!(expected.operation), json!(actual.operation));
            since = actual.sequence;
        }
        if !baseline.has_more {
            assert!(store.replay(scope, since, 2)?.is_empty());
            break;
        }
        cursor = Some(baseline.cursor);
    }
    Ok(())
}

#[tokio::test]
async fn scoped_transactions_and_replay_match_sqlite_after_reopen_and_restore() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("sqlite");
    let file = directory.path().join("shard.redb");
    let restored = directory.path().join("restored.redb");
    let db = Database::open(Options::new(&root)).await?;
    let (_, key_a) = db.provision_tenant(A.0.into()).await?;
    let (_, key_b) = db
        .provision_partition(B.0.into(), B.1.into(), "owner".into())
        .await?;
    let (_, key_c) = db.provision_tenant(C.0.into()).await?;
    let a = db.authenticate(&key_a).await?;
    let b = db.authenticate(&key_b).await?;
    let c = db.authenticate(&key_c).await?;
    let native = Store::create(&file)?;
    assert!(Store::create(&file).is_err());
    assert!(Store::open(&file).is_err());

    let first = [insert("a", 1), insert("ab", 2), insert("é", 3)];
    apply(&native, &a, A, "key", &first, None).await?;
    apply(&native, &b, B, "key", &[insert("a", 4)], None).await?;
    apply(&native, &c, C, "key", &[insert("a", 5)], None).await?;
    apply(&native, &a, A, "key", &first, None).await?;
    apply(
        &native,
        &a,
        A,
        "key",
        &[insert("a", 0)],
        Some(Rejection::IdempotencyConflict),
    )
    .await?;
    apply(
        &native,
        &a,
        A,
        "retry",
        &[insert("rolled-back", 6), insert("a", 7)],
        Some(Rejection::Conflict),
    )
    .await?;
    apply(&native, &a, A, "retry", &[insert("z", 8)], None).await?;

    let version = a
        .get_versioned(COLLECTION.into(), "a".into())
        .await?
        .unwrap()
        .version;
    let replace = Mutation::CompareAndSwap {
        collection: COLLECTION.into(),
        document: Document {
            id: "a".into(),
            body: json!({"replacement": true}),
        },
        expected_version: version,
    };
    apply(&native, &a, A, "cas", std::slice::from_ref(&replace), None).await?;
    apply(
        &native,
        &a,
        A,
        "stale",
        std::slice::from_ref(&replace),
        Some(Rejection::VersionConflict),
    )
    .await?;
    apply(
        &native,
        &a,
        A,
        "delete",
        &[Mutation::Delete {
            collection: COLLECTION.into(),
            id: "a".into(),
        }],
        None,
    )
    .await?;
    apply(&native, &a, A, "recreate", &[insert("a", 9)], None).await?;
    apply(
        &native,
        &a,
        A,
        "pre-delete",
        &[replace],
        Some(Rejection::VersionConflict),
    )
    .await?;
    apply(
        &native,
        &a,
        A,
        "update",
        &[Mutation::Update {
            collection: COLLECTION.into(),
            document: Document {
                id: "z".into(),
                body: json!({"updated": true}),
            },
        }],
        None,
    )
    .await?;
    apply(
        &native,
        &a,
        A,
        "missing",
        &[Mutation::Delete {
            collection: COLLECTION.into(),
            id: "missing".into(),
        }],
        Some(Rejection::NotFound),
    )
    .await?;
    db.close().await?;

    drop(native);
    std::fs::copy(&file, &restored)?;
    let mut archive = Store::open(&restored)?;
    assert!(archive.check_integrity()?);
    let native = Store::open(&file)?;
    let db = Database::open(Options::new(root)).await?;
    for (scope, key) in [(A, key_a), (B, key_b), (C, key_c)] {
        let tenant = db.authenticate(&key).await?;
        compare(&native, &tenant, scope).await?;
        compare(&archive, &tenant, scope).await?;
    }
    db.close().await?;
    Ok(())
}
