#![cfg(feature = "native-storage")]
use relay_core::{Database, Document, Error, EventFilter, Mutation, Options, ShardState};
use relay_storage_native::{MemoryBudget, MemoryClass};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn a_budget_refused_shard_reloads_after_the_other_shard_unloads() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    opts.initial_shards = 2;
    opts.native_config.cache_pages = 1024;
    opts.native_config.dirty_cache_pages = 0;
    let budget = Arc::new(MemoryBudget::new(7 * 1024 * 1024));
    opts.native_config.memory_budget = Some(budget.clone());
    let db = Database::open(opts).await.unwrap();
    let (first, key1) = db.provision_tenant("a".into()).await.unwrap();
    let (second, key2) = db.provision_tenant("b".into()).await.unwrap();
    assert_ne!(first, second);
    let a = db.authenticate(&key1).await.unwrap();
    let b = db.authenticate(&key2).await.unwrap();
    assert!(a.get("notes".into(), "q".into()).await.unwrap().is_none());
    assert!(matches!(
        b.get("notes".into(), "q".into()).await,
        Err(Error::Overloaded)
    ));
    assert!(
        db.shard_status()
            .contains(&(second, ShardState::Unloaded, 0))
    );
    assert!(
        db.unload_shard(first, Duration::from_secs(5))
            .await
            .unwrap()
    );
    assert!(b.get("notes".into(), "q".into()).await.unwrap().is_none());
    assert!(budget.peak_reserved() <= budget.capacity());
    let measured = db.native_memory_breakdown().unwrap();
    assert!(measured.class(MemoryClass::PagerCache).reserved > 0);
    assert!(measured.class(MemoryClass::WorkerQueues).reserved > 0);
    assert_eq!(measured.capacity, budget.capacity());
}

#[tokio::test]
async fn request_spare_capacity_and_decoded_tree_are_charged_before_enqueue() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    let budget = Arc::new(MemoryBudget::new(7 * 1024 * 1024));
    opts.native_config.cache_pages = 32;
    opts.native_config.dirty_cache_pages = 0;
    opts.native_config.memory_budget = Some(budget.clone());
    let db = Database::open(opts).await.unwrap();
    let (_, key) = db.provision_tenant("a".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let write = |body| Mutation::Upsert {
        collection: "n".into(),
        document: Document {
            id: "a".into(),
            body,
        },
    };
    let mut padded = String::with_capacity(8 * 1024 * 1024);
    padded.push('x');
    let mut object = serde_json::Map::new();
    object.insert("value".into(), Value::String(padded));
    assert!(matches!(
        tenant.transact(vec![write(Value::Object(object))]).await,
        Err(Error::Overloaded)
    ));
    let mut oversized = Vec::with_capacity(300_000);
    oversized.push(write(json!({"value":1})));
    assert!(matches!(
        tenant.transact(oversized).await,
        Err(Error::Overloaded)
    ));
    let small_maps = (0..3800).map(|_| json!({"x":0})).collect::<Vec<_>>();
    assert!(matches!(
        tenant
            .transact_idempotent("maps".into(), vec![write(json!({"a":small_maps}))])
            .await,
        Err(Error::Overloaded)
    ));
    assert!(tenant.get("n".into(), "a".into()).await.unwrap().is_none());
    tenant
        .transact_idempotent("ok".into(), vec![write(json!({"value":"ok"}))])
        .await
        .unwrap();
    assert_eq!(
        tenant
            .get("n".into(), "a".into())
            .await
            .unwrap()
            .unwrap()
            .body["value"],
        "ok"
    );
    tenant
        .read_events(None, EventFilter::default(), 4)
        .await
        .unwrap();
    let sample = db.native_memory_breakdown().unwrap();
    for class in [
        MemoryClass::Request,
        MemoryClass::CommitPreparation,
        MemoryClass::TransactionPages,
        MemoryClass::WalStaging,
        MemoryClass::DocumentDecode,
        MemoryClass::Response,
        MemoryClass::Idempotency,
        MemoryClass::EventReplay,
    ] {
        assert!(sample.class(class).peak_reserved > 0, "missing {class:?}");
    }
}

#[tokio::test]
async fn decoded_pages_backpressure_and_resume_the_pinned_index_cursor() {
    use relay_core::{IndexDefinition, IndexField, IndexKind, IndexPredicate};
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    let budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
    opts.native_config.cache_pages = 32;
    opts.native_config.dirty_cache_pages = 0;
    opts.native_config.memory_budget = Some(budget.clone());
    let db = Database::open(opts).await.unwrap();
    let (_, key) = db.provision_tenant("a".into()).await.unwrap();
    let t = db.authenticate(&key).await.unwrap();
    t.define_index(
        "n".into(),
        IndexDefinition {
            name: "x".into(),
            fields: vec![IndexField {
                field: "x".into(),
                kind: IndexKind::Signed,
            }],
            unique: true,
        },
        false,
    )
    .await
    .unwrap();
    let rows = (0..400).map(|x| json!({"x":x})).collect::<Vec<_>>();
    t.transact(vec![Mutation::Insert {
        collection: "n".into(),
        document: Document {
            id: "doc".into(),
            body: json!({"x":1,"rows":rows}),
        },
    }])
    .await
    .unwrap();
    let mut scan = t
        .scan_index("n".into(), "x".into(), IndexPredicate::Prefix(vec![]))
        .await
        .unwrap();
    let pressure = budget
        .reserve(budget.capacity() - budget.reserved() - 120_000)
        .unwrap();
    assert!(matches!(
        t.get("n".into(), "doc".into()).await,
        Err(Error::Overloaded)
    ));
    assert!(matches!(
        t.list("n".into(), None, 5).await,
        Err(Error::Overloaded)
    ));
    assert!(matches!(scan.next_page(5).await, Err(Error::Overloaded)));
    drop(pressure);
    assert_eq!(scan.next_page(5).await.unwrap()[0].document.id, "doc");
    assert_eq!(t.list("n".into(), None, 5).await.unwrap().len(), 1);
    #[cfg(feature = "native-multimodel")]
    {
        let mut excessive = Vec::<f32>::with_capacity(5 * 1024 * 1024);
        excessive.resize(384, 1.);
        assert!(matches!(
            t.nearest(
                "n".into(),
                excessive,
                relay_core::Distance::Dot,
                Default::default(),
                1
            )
            .await,
            Err(Error::Overloaded)
        ));
    }
}
