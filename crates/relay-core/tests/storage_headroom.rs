use relay_core::{Database, Document, Error, Mutation, Options};
use serde_json::json;

fn write(id: &str, value: i64) -> Vec<Mutation> {
    vec![Mutation::Insert {
        collection: "docs".into(),
        document: Document {
            id: id.into(),
            body: json!({"value": value}),
        },
    }]
}

#[tokio::test]
async fn disk_floor_preserves_receipts_and_allows_retry_after_restart() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("live");
        let mut opts = Options::new(&root);
        opts.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            opts.native_durability = relay_core::NativeDurability::Global;
        }
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("one".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant
            .transact_idempotent("saved".into(), write("old", 1))
            .await
            .unwrap();
        let head = tenant.event_head().await.unwrap();
        db.close().await.unwrap();

        let mut low_space = opts.clone();
        low_space.disk_headroom_bytes = u64::MAX;
        let db = Database::open(low_space).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert!(
            tenant
                .transact_idempotent("saved".into(), write("old", 1))
                .await
                .unwrap()
                .committed
        );
        assert!(matches!(
            tenant
                .transact_idempotent("saved".into(), write("old", 2))
                .await,
            Err(Error::IdempotencyConflict)
        ));
        for result in [
            tenant
                .transact_idempotent("pending".into(), write("new", 2))
                .await
                .map(|_| ()),
            tenant.transact(write("unkeyed", 3)).await,
        ] {
            assert!(matches!(result, Err(Error::StorageFull)));
        }
        assert_eq!(tenant.event_head().await.unwrap(), head);
        let destination = dir.path().join("refused-backup");
        assert!(matches!(
            db.backup_coordinated(destination.clone()).await,
            Err(Error::StorageFull)
        ));
        assert!(!destination.exists());
        db.close().await.unwrap();

        let db = Database::open(opts).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert!(
            tenant
                .get("docs".into(), "new".into())
                .await
                .unwrap()
                .is_none()
        );
        tenant
            .transact_idempotent("pending".into(), write("new", 2))
            .await
            .unwrap();
        assert!(
            tenant
                .get("docs".into(), "new".into())
                .await
                .unwrap()
                .is_some()
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn disk_floor_preserves_previous_artifact_on_refused_replacement() {
    use relay_core::persistent_memory::{MemoryScope, PersistentMemoryRequest};
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path());
        opts.native_storage = native;
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("one".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let write = |id: &str| {
            serde_json::from_value::<PersistentMemoryRequest>(json!({
                "op":"remember", "id":id, "mutation_id":id,
                "input":{"category":"note","key":"probe","text":"Disk estimate test.",
                    "embedding":{"model":"probe","version":"1","values":[1.,0.]},
                    "source":{"kind":"application","reference":"fixture"}}
            }))
            .unwrap()
        };
        let build = || {
            serde_json::from_value::<PersistentMemoryRequest>(json!({
                "op":"reindex_embedding","embedding":{"model":"probe","version":"1","dimensions":2}
            }))
            .unwrap()
        };
        tenant
            .persistent_memory("memory".into(), MemoryScope::Private, write("old"))
            .await
            .unwrap();
        tenant
            .persistent_memory("memory".into(), MemoryScope::Private, build())
            .await
            .unwrap();
        let artifact_dir = dir.path().join("derived-vector-v1");
        let artifact = std::fs::read_dir(&artifact_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let before = std::fs::read(&artifact).unwrap();
        tenant
            .persistent_memory("memory".into(), MemoryScope::Private, write("new"))
            .await
            .unwrap();
        db.close().await.unwrap();
        opts.disk_headroom_bytes = u64::MAX;
        let db = Database::open(opts).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert!(matches!(
            tenant
                .persistent_memory("memory".into(), MemoryScope::Private, build())
                .await,
            Err(Error::StorageFull)
        ));
        assert_eq!(std::fs::read(&artifact).unwrap(), before);
        assert_eq!(std::fs::read_dir(&artifact_dir).unwrap().count(), 1);
        db.close().await.unwrap();
    }
}
