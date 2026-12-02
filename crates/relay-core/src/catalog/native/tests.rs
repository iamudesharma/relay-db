use super::*;
use crate::catalog::Catalog;
use relay_storage_native::{FaultVfs, FileVfs};

fn hash(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

fn scoped(tenant: &str, partition: &str) -> Scope {
    Scope {
        tenant: tenant.into(),
        partition: partition.into(),
    }
}

#[test]
fn empty_engine_resumes_bootstrap_only_without_existing_shards() {
    let root = tempfile::tempdir().unwrap();
    drop(Engine::open(root.path().join(CATALOG_NATIVE_FILE)).unwrap());
    let catalog = Catalog::open(root.path(), true).unwrap();
    let identity = catalog.root_identity().unwrap();
    assert!(catalog.shard_ids().unwrap().is_empty());
    drop(catalog);
    assert_eq!(
        Catalog::open(root.path(), true)
            .unwrap()
            .root_identity()
            .unwrap(),
        identity
    );

    let root_with_shards = tempfile::tempdir().unwrap();
    let catalog_path = root_with_shards.path().join(CATALOG_NATIVE_FILE);
    drop(Engine::open(&catalog_path).unwrap());
    std::fs::create_dir_all(root_with_shards.path().join("shards/shard-000001")).unwrap();
    assert!(matches!(
        Catalog::open(root_with_shards.path(), true),
        Err(Error::Layout(_))
    ));
    assert_eq!(Engine::open(catalog_path).unwrap().sequence(), 0);
}

#[test]
fn durable_routes_validate_full_keys_and_sort_paginated_results() {
    let root = tempfile::tempdir().unwrap();
    let mut catalog = Catalog::open(root.path(), true).unwrap();
    catalog.publish_shard(4).unwrap();
    catalog.publish_shard(9).unwrap();
    catalog.set_weight(4, 2).unwrap();
    assert!(matches!(catalog.publish_shard(4), Err(Error::Conflict)));
    let (shard, token) = catalog.provision("tenant").unwrap();
    assert_eq!(shard, 4);
    assert!(matches!(catalog.provision("tenant"), Err(Error::Conflict)));
    catalog
        .provision_partition("tenant", "a", "customer-a")
        .unwrap();
    catalog
        .provision_partition("tenant", "a!中文", "customer-b")
        .unwrap();
    catalog
        .provision_partition("tenant", "b", "customer-c")
        .unwrap();
    assert_eq!(
        catalog
            .partitions("tenant", "a")
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>(),
        vec!["a!中文", "b", DEFAULT_PARTITION]
    );
    let issued = catalog
        .issue("tenant", "a", Role::Reader, Some("records"), 1000)
        .unwrap();
    let writer = catalog.credential_page("tenant", "a", "", 1).unwrap();
    let after = writer.next_after.as_ref().unwrap();
    let tail = catalog.credential_page("tenant", "a", after, 1).unwrap();
    assert_eq!(tail.credentials.len(), 1);
    assert!(tail.next_after.is_none());
    assert!(writer.credentials[0].id < tail.credentials[0].id);

    let correct = hash(&token);
    let mut collision = correct;
    collision[31] ^= 1;
    assert!(matches!(
        catalog.authenticate(collision),
        Err(Error::Unauthorized)
    ));
    let id = catalog.root_identity().unwrap();
    let signer = catalog.signing_key().unwrap();
    catalog.validate_native().unwrap();
    drop(catalog);

    let mut catalog = Catalog::open(root.path(), true).unwrap();
    let route = catalog.authenticate(hash(&issued.api_key)).unwrap();
    assert_eq!(route.user.as_deref(), Some("customer-a"));
    assert_eq!(route.grant.role, Role::Reader);
    assert_eq!(route.grant.collection.as_deref(), Some("records"));
    assert_eq!(catalog.root_identity().unwrap(), id);
    assert_eq!(catalog.signing_key().unwrap(), signer);
    catalog.revoke(&issued.id).unwrap();
    assert!(matches!(
        catalog.authenticate(hash(&issued.api_key)),
        Err(Error::Unauthorized)
    ));
    assert_eq!(catalog.authenticate(correct).unwrap().tenant, "tenant");
}

#[test]
fn expired_and_disabled_agent_credentials_cannot_reappear() {
    let root = tempfile::tempdir().unwrap();
    let mut catalog = Catalog::open(root.path(), true).unwrap();
    catalog.publish_shard(1).unwrap();
    let (_, key) = catalog.provision("owner").unwrap();
    let (_, other_token) = catalog.provision("other").unwrap();
    let id = credential_id(&hash(&key));
    let scope = scoped("owner", DEFAULT_PARTITION);
    assert!(matches!(
        catalog.create_agent_identity(scope.clone(), Some(credential_id(&hash(&other_token)))),
        Err(Error::NotFound)
    ));
    assert_eq!(
        catalog
            .create_agent_identity(scope.clone(), Some(id.clone()))
            .unwrap()
            .id,
        id
    );
    assert!(matches!(
        catalog.create_agent_identity(scope.clone(), Some(id.clone())),
        Err(Error::Conflict)
    ));
    let (old, _) = catalog
        .issue_agent_identity_credential(scope.clone(), &id, Role::Reader, None, 0)
        .unwrap();
    let (issued, expired) = catalog
        .issue_agent_identity_credential(scope.clone(), &id, Role::Writer, None, 300)
        .unwrap();
    assert_eq!(expired, vec![old.id]);
    assert_eq!(
        catalog
            .authenticate(hash(&issued.api_key))
            .unwrap()
            .grant
            .agent_id
            .as_deref(),
        Some(id.as_str())
    );

    let invalidated = catalog
        .set_agent_identity_enabled(scope.clone(), &id, false)
        .unwrap();
    assert!(invalidated.contains(&id) && invalidated.contains(&issued.id));
    assert!(matches!(
        catalog.authenticate(hash(&issued.api_key)),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        catalog.issue_agent_identity_credential(scope.clone(), &id, Role::Writer, None, 300),
        Err(Error::Forbidden)
    ));
    catalog
        .set_agent_identity_enabled(scope.clone(), &id, true)
        .unwrap();
    assert!(matches!(
        catalog.authenticate(hash(&issued.api_key)),
        Err(Error::Unauthorized)
    ));
    assert_eq!(
        catalog
            .agent_identities(scope, "", 10)
            .unwrap()
            .identities
            .len(),
        1
    );
    let audit = catalog.audit_entries(0, 30).unwrap();
    assert!(audit.windows(2).all(|pair| pair[0].id < pair[1].id));
    assert_eq!(
        audit
            .iter()
            .filter(|entry| entry.action == "credential_issue")
            .count(),
        2
    );
    assert_eq!(
        audit
            .iter()
            .filter(|entry| entry.action == "agent_identity_credential")
            .count(),
        2
    );
    catalog.validate_native().unwrap();
}

#[test]
fn purge_recovers_fence_and_removes_catalog_rows_without_crossing_tenants() {
    let root = tempfile::tempdir().unwrap();
    let mut catalog = Catalog::open(root.path(), true).unwrap();
    catalog.publish_shard(1).unwrap();
    let (_, deleting_key) = catalog.provision("remove").unwrap();
    let (_, other_key) = catalog.provision("remove-not").unwrap();
    let grant_id = credential_id(&hash(&deleting_key));
    let other_id = credential_id(&hash(&other_key));
    let cursor = StreamCursor {
        shard_id: 1,
        generation: "generation".into(),
        stream_id: "stream".into(),
        sequence: 9,
    };
    let (_, resume) = catalog
        .save_checkpoint(&grant_id, "consumer", "filter", &cursor)
        .unwrap();
    assert_eq!(
        catalog.checkpoint(&grant_id, "consumer", "filter").unwrap(),
        Some(cursor.clone())
    );
    let lower = StreamCursor {
        sequence: 3,
        ..cursor.clone()
    };
    assert_eq!(
        catalog
            .save_checkpoint(&other_id, "consumer", "filter", &cursor)
            .unwrap()
            .0,
        cursor
    );
    let (held, other_nonce) = catalog
        .save_checkpoint(&other_id, "consumer", "filter", &lower)
        .unwrap();
    assert_eq!(held, cursor);
    catalog.record_admin("removed", "remove", "", "").unwrap();
    catalog
        .record_admin("retained", "remove-not", "", "")
        .unwrap();
    catalog.begin_purge("remove").unwrap();
    assert!(matches!(
        catalog.authenticate(hash(&deleting_key)),
        Err(Error::Unauthorized)
    ));
    drop(catalog);

    let mut catalog = Catalog::open(root.path(), true).unwrap();
    assert_eq!(
        catalog.next_pending_purge().unwrap().as_deref(),
        Some("remove")
    );
    catalog.finish_purge("remove").unwrap();
    assert!(matches!(
        catalog.partition_shard("remove", DEFAULT_PARTITION),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        catalog.consume_resume(&grant_id, "consumer", "filter", &resume),
        Err(Error::Unauthorized)
    ));
    assert!(catalog.authenticate(hash(&other_key)).is_ok());
    catalog
        .consume_resume(&other_id, "consumer", "filter", &other_nonce)
        .unwrap();
    assert!(matches!(
        catalog.consume_resume(&other_id, "consumer", "filter", &other_nonce),
        Err(Error::Unauthorized)
    ));
    assert!(
        catalog
            .audit_entries(0, 30)
            .unwrap()
            .iter()
            .all(|entry| entry.tenant != "remove")
    );
    assert_eq!(catalog.placement().unwrap()[0].partitions, 1);
    assert!(catalog.next_pending_purge().unwrap().is_none());
    catalog.validate_native().unwrap();
}

#[test]
fn catalog_wal_barrier_failure_fences_cached_routes_and_forces_recovery() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(CATALOG_NATIVE_FILE);
    let wal = root.path().join(format!("{CATALOG_NATIVE_FILE}-wal"));
    let mut catalog = NativeCatalog::open(root.path(), None).unwrap();
    catalog.publish_shard(1).unwrap();
    let (_, token) = catalog.provision("owner").unwrap();
    drop(catalog);
    let data = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(&path).unwrap())));
    let wal = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(&wal).unwrap())));
    let engine = Engine::open_with_vfs(
        data.clone(),
        wal.clone(),
        Config {
            dirty_cache_pages: 0,
            ..config(None)
        },
    )
    .unwrap();
    let mut catalog = Catalog(super::super::Backend::Native(NativeCatalog {
        engine,
        _serial: PhantomData,
        recovery_required: Arc::new(AtomicBool::new(false)),
    }));
    let fence = catalog.recovery_fence().unwrap();
    assert!(catalog.authenticate(hash(&token)).is_ok());
    assert!(matches!(catalog.provision("owner"), Err(Error::Conflict)));
    assert!(!fence.load(Ordering::Acquire));
    let credential = credential_id(&hash(&token));
    data.fail_writes_after(data.writes());
    assert!(matches!(
        catalog.revoke(&credential),
        Err(Error::StorageFull)
    ));
    assert!(!fence.load(Ordering::Acquire));
    assert!(catalog.authenticate(hash(&token)).is_ok());
    data.fail_writes_after(u64::MAX);

    wal.fail_syncs_after(wal.syncs());
    assert!(matches!(
        catalog.revoke(&credential),
        Err(Error::WriteOutcomeUnknown)
    ));
    assert!(fence.load(Ordering::Acquire));
    assert!(matches!(
        catalog.authenticate(hash(&token)),
        Err(Error::ShardUnavailable)
    ));
    assert!(matches!(
        catalog.next_pending_purge(),
        Err(Error::ShardUnavailable)
    ));
    drop(catalog);

    let catalog = Catalog::open(root.path(), true).unwrap();
    assert!(!catalog.recovery_fence().unwrap().load(Ordering::Acquire));
    catalog.validate_native().unwrap();
    // A syscall failure may leave a full valid commit, or the last durable root.
    let outcome = catalog.authenticate(hash(&token));
    assert!(outcome.is_ok() || matches!(outcome, Err(Error::Unauthorized)));
    assert_eq!(
        catalog
            .audit_entries(0, 3)
            .unwrap()
            .iter()
            .any(|entry| entry.action == "credential_revoke"),
        matches!(outcome, Err(Error::Unauthorized)),
    );
}
