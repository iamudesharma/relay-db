use std::time::Duration;

use relay_core::{
    CheckpointMode, Database, Distance, Document, Error, EventFilter, MemoryEntry, MemoryRequest,
    MemoryResult, Mutation, Options, ShardState,
};
use serde_json::json;
use tempfile::tempdir;

fn entry(id: &str, text: &str, tag: &str, embedding: Vec<f32>) -> MemoryEntry {
    MemoryEntry {
        id: id.into(),
        text: text.into(),
        tag: Some(tag.into()),
        embedding,
    }
}

fn upsert(entries: Vec<MemoryEntry>) -> MemoryRequest {
    MemoryRequest::Upsert {
        collection: "facts".into(),
        entries,
    }
}

fn search(text: Option<&str>, embedding: Option<Vec<f32>>, tag: Option<&str>) -> MemoryRequest {
    MemoryRequest::Search {
        collection: "facts".into(),
        text: text.map(str::to_owned),
        embedding,
        tag: tag.map(str::to_owned),
        distance: Distance::Cosine,
        limit: 16,
    }
}

fn ids(result: MemoryResult) -> Vec<String> {
    match result {
        MemoryResult::Matches { hits } => hits.into_iter().map(|hit| hit.id).collect(),
        _ => panic!("expected matches"),
    }
}

fn backend(path: &std::path::Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    options
}

#[tokio::test]
async fn memory_search_is_scoped_and_fts_tracks_atomic_batch_changes() {
    memory_search_is_scoped_and_fts_tracks_atomic_batch_changes_case(false).await;
    #[cfg(feature = "native-storage")]
    memory_search_is_scoped_and_fts_tracks_atomic_batch_changes_case(true).await;
}

async fn memory_search_is_scoped_and_fts_tracks_atomic_batch_changes_case(native: bool) {
    let dir = tempdir().unwrap();
    let db = Database::open(backend(dir.path(), native)).await.unwrap();
    let (_, key) = db.provision_tenant("one".into()).await.unwrap();
    let (_, partition_key) = db
        .provision_partition("one".into(), "other".into(), "actor".into())
        .await
        .unwrap();
    let (_, other_key) = db.provision_tenant("two".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let partition = db.authenticate(&partition_key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    tenant
        .memory(upsert(vec![
            entry("first", "orange cat", "home", vec![1., 0.]),
            entry("second", "orange cat", "work", vec![0., 1.]),
        ]))
        .await
        .unwrap();
    for client in [&partition, &other] {
        client
            .memory(upsert(vec![entry(
                "private",
                "orange cat",
                "home",
                vec![1., 0.],
            )]))
            .await
            .unwrap();
    }
    assert_eq!(
        ids(tenant
            .memory(search(
                Some("orange \"cat\""),
                Some(vec![1., 0.]),
                Some("home")
            ))
            .await
            .unwrap()),
        ["first"]
    );
    assert_eq!(
        ids(tenant
            .memory(search(None, Some(vec![0., 1.]), None))
            .await
            .unwrap()),
        ["second", "first"]
    );
    assert!(matches!(
        tenant
            .memory(upsert(vec![
                entry("first", "replaced", "home", vec![1., 0.]),
                entry("invalid", "wrong dimension", "home", vec![1., 0., 1.]),
            ]))
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        ids(tenant
            .memory(search(Some("orange cat"), None, None))
            .await
            .unwrap()),
        ["first", "second"]
    );
    tenant
        .memory(upsert(vec![entry(
            "first",
            "replaced",
            "home",
            vec![1., 0.],
        )]))
        .await
        .unwrap();
    tenant
        .memory(MemoryRequest::Delete {
            collection: "facts".into(),
            ids: vec!["second".into()],
        })
        .await
        .unwrap();
    assert!(
        ids(tenant
            .memory(search(Some("orange cat"), None, None))
            .await
            .unwrap())
        .is_empty()
    );
    db.close().await.unwrap();
    let db = Database::open(backend(dir.path(), native)).await.unwrap();
    assert_eq!(
        ids(db
            .authenticate(&key)
            .await
            .unwrap()
            .memory(search(Some("replaced"), None, None))
            .await
            .unwrap()),
        ["first"]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn lazy_reload_preserves_fences_and_live_backup_can_restore_search() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("data");
    let archive = dir.path().join("archive");
    let restored = dir.path().join("restored");
    let db = Database::open(Options::new(root)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let client = db.authenticate(&key).await.unwrap();
    assert_eq!(db.shard_status(), [(1, ShardState::Unloaded, 0)]);
    let session = client
        .open_voice_session("session".into(), "conversation".into(), 60)
        .await
        .unwrap();
    assert_eq!(db.shard_status(), [(1, ShardState::Active, 0)]);
    assert_eq!(db.reap_idle_shards(Duration::ZERO).await.unwrap(), 1);
    assert_eq!(db.shard_status(), [(1, ShardState::Unloaded, 0)]);
    assert_eq!(
        client.voice_session("session".into()).await.unwrap().fence,
        session.fence
    );
    client
        .memory(upsert(vec![entry(
            "id",
            "backup search",
            "test",
            vec![1., 0.],
        )]))
        .await
        .unwrap();
    assert!(
        db.checkpoint(CheckpointMode::Passive)
            .await
            .unwrap()
            .iter()
            .all(|report| !report.busy)
    );
    assert!(
        db.checkpoint(CheckpointMode::Truncate)
            .await
            .unwrap()
            .iter()
            .all(|report| !report.busy)
    );
    db.backup_coordinated(archive.clone()).await.unwrap();
    db.doctor().await.unwrap();
    assert_eq!(
        ids(client
            .memory(search(Some("backup search"), None, None))
            .await
            .unwrap()),
        ["id"]
    );
    Database::restore_backup(archive, restored.clone())
        .await
        .unwrap();
    let restored = Database::open(Options::new(restored)).await.unwrap();
    assert_eq!(
        ids(restored
            .authenticate(&key)
            .await
            .unwrap()
            .memory(search(Some("backup search"), None, None))
            .await
            .unwrap()),
        ["id"]
    );
    restored.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn relocating_a_partition_preserves_history_and_rejects_old_cursors_on_return() {
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options.clone()).await.unwrap();
    let (source, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (target, other_key) = db.provision_tenant("other".into()).await.unwrap();
    let original = db.authenticate(&key).await.unwrap();
    let mutation = Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: "id".into(),
            body: json!({"body": "durable"}),
        },
    };
    original
        .transact_idempotent("req".into(), vec![mutation.clone()])
        .await
        .unwrap();
    original
        .memory(upsert(vec![entry(
            "m",
            "search after moving",
            "test",
            vec![1., 0.],
        )]))
        .await
        .unwrap();
    let original_page = original
        .read_events(None, EventFilter::default(), 8)
        .await
        .unwrap();
    db.move_partition("tenant".into(), "default".into(), target)
        .await
        .unwrap();
    assert!(matches!(original.check_live(), Err(Error::Unauthorized)));
    assert!(
        db.authenticate(&other_key)
            .await
            .unwrap()
            .check_live()
            .is_ok()
    );
    let moved = db.authenticate(&key).await.unwrap();
    assert_eq!(moved.shard_id(), target);
    assert_eq!(
        ids(moved
            .memory(search(Some("search after moving"), None, None))
            .await
            .unwrap()),
        ["m"]
    );
    assert!(
        moved
            .transact_idempotent("req".into(), vec![mutation])
            .await
            .unwrap()
            .committed
    );
    let moved_page = moved
        .read_events(None, EventFilter::default(), 8)
        .await
        .unwrap();
    assert_eq!(moved_page.events.len(), 1);
    assert_eq!(
        moved_page.events[0].event_id,
        original_page.events[0].event_id
    );
    db.move_partition("tenant".into(), "default".into(), source)
        .await
        .unwrap();
    let returned = db.authenticate(&key).await.unwrap();
    assert!(matches!(
        returned
            .read_events(Some(original_page.cursor), EventFilter::default(), 8)
            .await,
        Err(Error::ResyncRequired)
    ));
    assert!(
        returned
            .get("notes".into(), "id".into())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(db.audit_entries(0, 16).await.unwrap().len(), 2);
    db.close().await.unwrap();
    Database::open(options)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn owner_can_enforce_retention_and_purge_cross_shard_data() {
    use relay_core::Role;

    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options.clone()).await.unwrap();
    db.set_shard_weight(2, 20).await.unwrap();
    let (shared_shard, shared_key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (private_shard, private_key) = db
        .provision_partition("tenant".into(), "private".into(), "user".into())
        .await
        .unwrap();
    let (other_shard, other_key) = db.provision_tenant("neighbor".into()).await.unwrap();
    assert_ne!(shared_shard, private_shard);
    assert_eq!(private_shard, other_shard);

    let shared = db.authenticate(&shared_key).await.unwrap();
    let private = db.authenticate(&private_key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    let read_key = db
        .issue_credential(
            "tenant".into(),
            "default".into(),
            Role::TenantReader,
            Some("notes".into()),
            60,
        )
        .await
        .unwrap();
    let reader = db.authenticate(&read_key.api_key).await.unwrap();
    let mutation = |body| Mutation::Upsert {
        collection: "notes".into(),
        document: Document {
            id: "doc".into(),
            body: json!({"body": body}),
        },
    };
    shared.transact(vec![mutation("old")]).await.unwrap();
    shared.transact(vec![mutation("shared")]).await.unwrap();
    private.transact(vec![mutation("private")]).await.unwrap();
    other.transact(vec![mutation("neighbor")]).await.unwrap();
    let scope = vec!["private".into(), "default".into()];
    let documents = reader
        .tenant_documents(scope.clone(), "notes".into(), "doc".into())
        .await
        .unwrap();
    assert_eq!(
        documents[0].document.as_ref().unwrap().document.body["body"],
        "private"
    );
    assert_eq!(
        documents[1].document.as_ref().unwrap().document.body["body"],
        "shared"
    );
    assert!(matches!(
        shared
            .tenant_documents(scope.clone(), "notes".into(), "doc".into())
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        reader
            .tenant_documents(scope, "secrets".into(), "doc".into())
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        reader
            .tenant_documents(vec!["neighbor".into()], "notes".into(), "doc".into())
            .await,
        Err(Error::NotFound)
    ));
    private
        .ephemeral_set("live".into(), json!({"private": true}), 5000, None)
        .unwrap();

    db.set_event_retention("tenant".into(), "default".into(), 1)
        .await
        .unwrap();
    assert!(matches!(
        shared.read_events(None, EventFilter::default(), 8).await,
        Err(Error::ResyncRequired)
    ));
    assert!(
        db.audit_entries(0, 16)
            .await
            .unwrap()
            .iter()
            .any(|e| e.action == "event_retention")
    );
    db.purge_tenant("tenant".into()).await.unwrap();
    for actor in [&shared, &private, &reader] {
        assert!(matches!(actor.check_live(), Err(Error::Unauthorized)));
    }
    assert!(matches!(
        db.authenticate(&private_key).await,
        Err(Error::Unauthorized)
    ));
    assert_eq!(
        other
            .get("notes".into(), "doc".into())
            .await
            .unwrap()
            .unwrap()
            .body["body"],
        "neighbor"
    );
    let entries = db.audit_entries(0, 16).await.unwrap();
    assert!(entries.iter().all(|entry| entry.tenant != "tenant"));
    assert!(entries.iter().any(|entry| entry.action == "tenant_purge"));
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let (_, new_key) = db.provision_tenant("tenant".into()).await.unwrap();
    let new_tenant = db.authenticate(&new_key).await.unwrap();
    assert!(
        new_tenant
            .get("notes".into(), "doc".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(new_tenant.ephemeral_get("live").unwrap().is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn incomplete_tenant_purge_is_replayed_on_startup() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .memory(upsert(vec![entry(
            "m",
            "pending tenant purge",
            "test",
            vec![1., 0.],
        )]))
        .await
        .unwrap();
    db.close().await.unwrap();
    let raw = rusqlite::Connection::open(dir.path().join("catalog.db")).unwrap();
    raw.execute("INSERT INTO tenant_purges VALUES ('tenant')", [])
        .unwrap();
    drop(raw);
    let derived = dir.path().join("derived-vector-v1");
    std::fs::create_dir(&derived).unwrap();
    let artifact = derived.join(derived_path("tenant"));
    let neighbor = derived.join(derived_path("neighbor"));
    std::fs::write(&artifact, b"tenant artifact").unwrap();
    std::fs::write(&neighbor, b"neighbor artifact").unwrap();

    let db = Database::open(options).await.unwrap();
    assert!(!artifact.exists());
    assert_eq!(std::fs::read(neighbor).unwrap(), b"neighbor artifact");
    assert!(matches!(
        db.authenticate(&key).await,
        Err(Error::Unauthorized)
    ));
    let (_, new_key) = db.provision_tenant("tenant".into()).await.unwrap();
    assert!(
        ids(db
            .authenticate(&new_key)
            .await
            .unwrap()
            .memory(search(Some("pending tenant purge"), None, None))
            .await
            .unwrap())
        .is_empty()
    );
    db.close().await.unwrap();
}

fn derived_path(tenant: &str) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{}-{}.vq",
        hex::encode(Sha256::digest(tenant)),
        "0".repeat(64)
    )
}

#[tokio::test]
async fn tenant_purge_failure_revokes_live_access_and_same_tenant_retry_resumes() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let cached = db.authenticate(&key).await.unwrap();
    let (_, neighbor_key) = db.provision_tenant("neighbor".into()).await.unwrap();
    // The grant table is present even when graph operations are feature-disabled.
    let raw = rusqlite::Connection::open(dir.path().join("catalog.db")).unwrap();
    raw.execute(
        "INSERT INTO graph_read_grants VALUES ('tenant',?1,'default','graph')",
        [cached.credential_id()],
    )
    .unwrap();
    drop(raw);

    let derived = dir.path().join("derived-vector-v1");
    let obstructed = derived.join(derived_path("tenant"));
    std::fs::create_dir_all(&obstructed).unwrap();
    assert!(matches!(
        db.purge_tenant("tenant".into()).await,
        Err(Error::Io(_))
    ));
    assert!(matches!(cached.check_live(), Err(Error::Unauthorized)));
    assert!(matches!(
        db.authenticate(&key).await,
        Err(Error::Unauthorized)
    ));
    assert!(db.authenticate(&neighbor_key).await.is_ok());

    std::fs::remove_dir(&obstructed).unwrap();
    std::fs::write(&obstructed, b"staged artifact").unwrap();
    db.purge_tenant("tenant".into()).await.unwrap();
    assert!(!obstructed.exists());
    assert!(matches!(
        db.authenticate(&key).await,
        Err(Error::Unauthorized)
    ));
    assert!(db.provision_tenant("tenant".into()).await.is_ok());
    db.close().await.unwrap();
}

#[tokio::test]
async fn compatible_schema_change_applies_to_live_shards_and_is_retryable() {
    use relay_core::OnlineMigration;

    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.initial_shards = 2;
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let before = tenant.event_head().await.unwrap();
    let migration = OnlineMigration::ConversationEventIndex;
    assert_eq!(db.migrate_online(migration).await.unwrap(), [1, 2]);
    assert!(db.migrate_online(migration).await.unwrap().is_empty());
    assert_eq!(tenant.event_head().await.unwrap(), before);
    db.close().await.unwrap();

    let raw = rusqlite::Connection::open(dir.path().join("shards/shard-000001/data.db")).unwrap();
    let plan: String = raw
        .query_row(
            "EXPLAIN QUERY PLAN SELECT sequence FROM change_events
         WHERE tenant_id='tenant' AND partition_id='default' AND sequence>0 AND conversation_id='x'
         ORDER BY sequence",
            [],
            |row| row.get(3),
        )
        .unwrap();
    assert!(plan.contains("change_events_conversation"));
    drop(raw);
    let db = Database::open(options).await.unwrap();
    assert!(db.migrate_online(migration).await.unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test]
async fn broken_startup_migration_reports_shard_and_step_without_advancing_version() {
    let dir = tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (shard, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .memory(upsert(vec![entry(
            "m",
            "durable memory",
            "test",
            vec![1., 0.],
        )]))
        .await
        .unwrap();
    db.close().await.unwrap();

    let path = dir.path().join(format!("shards/shard-{shard:06}/data.db"));
    let raw = rusqlite::Connection::open(&path).unwrap();
    // Leave the new column in place so the next startup's ALTER fails.
    raw.execute_batch("PRAGMA user_version=10").unwrap();
    drop(raw);
    let Err(Error::Layout(diagnostic)) = Database::open(options.clone()).await else {
        panic!("inconsistent migration must fail startup");
    };
    assert!(diagnostic.contains(&format!("shard-{shard:06}/data.db")));
    assert!(diagnostic.contains("from schema 10 to 11 failed at schema step 11"));

    let raw = rusqlite::Connection::open(&path).unwrap();
    let version: u32 = raw
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 10);
    raw.execute_batch(
        "DROP INDEX memory_agent_retention;
         ALTER TABLE memory_entries DROP COLUMN agent_retention_until_ms;",
    )
    .unwrap();
    drop(raw);

    let reopened = Database::open(options).await.unwrap();
    assert_eq!(
        ids(reopened
            .authenticate(&key)
            .await
            .unwrap()
            .memory(search(Some("durable memory"), None, None))
            .await
            .unwrap()),
        ["m"]
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn drain_timeout_reopens_admission_and_preserves_cumulative_metrics() {
    use std::sync::Arc;

    let dir = tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(dir.path())).await.unwrap());
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.event_head().await.unwrap();
    let writer =
        rusqlite::Connection::open(dir.path().join("shards/shard-000001/data.db")).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();

    let writer_db = db.clone();
    let write = tokio::spawn(async move {
        writer_db
            .authenticate(&key)
            .await
            .unwrap()
            .transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "id".into(),
                    body: json!({"ok":true}),
                },
            }])
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while db.shard_status()[0].2 == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let drain = db.unload_shard(1, Duration::from_millis(100));
    let during_drain = async {
        while db.shard_status()[0].1 != ShardState::Draining {
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            tenant.event_head().await,
            Err(Error::ShardUnavailable)
        ));
    };
    let (result, during_drain) = tokio::join!(
        drain,
        tokio::time::timeout(Duration::from_secs(1), during_drain)
    );
    during_drain.unwrap();
    assert!(matches!(result, Err(Error::DrainTimeout)));
    writer.execute_batch("COMMIT").unwrap();
    write.await.unwrap().unwrap();
    drop(writer);
    assert!(db.unload_shard(1, Duration::from_secs(1)).await.unwrap());
    assert_eq!(db.write_queue_metrics()[0].1.admitted, 1);
    assert_eq!(db.write_queue_metrics()[0].1.wait.samples(), 1);
    Arc::into_inner(db)
        .unwrap_or_else(|| panic!("all database users finished"))
        .close()
        .await
        .unwrap();
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_and_sqlite_match_unicode_phrase_filters_and_all_distance_rankings() {
    let root = tempdir().unwrap();
    let mut outputs = Vec::new();
    for native in [false, true] {
        let options = backend(
            &root.path().join(if native { "native" } else { "sqlite" }),
            native,
        );
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("search".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        tenant
            .memory(upsert(vec![
                entry("a", "Café-au lait", "food", vec![1., 1.]),
                entry("b", "CAFÉ AU LAIT", "food", vec![1., 1.]),
                entry("c", "café froid, au lait", "food", vec![2., 1.]),
                entry("d", "au café lait", "other", vec![1., 2.]),
            ]))
            .await
            .unwrap();
        let mut cases = vec![];
        for text in [
            None,
            Some("cafe AU"),
            Some("AU \"lait\""),
            Some("cafe lait"),
        ] {
            for distance in [Distance::Cosine, Distance::Dot, Distance::Euclidean] {
                let request = MemoryRequest::Search {
                    collection: "facts".into(),
                    text: text.map(str::to_owned),
                    embedding: Some(vec![0., 1.]),
                    tag: Some("food".into()),
                    distance,
                    limit: 16,
                };
                cases.push(serde_json::to_value(tenant.memory(request).await.unwrap()).unwrap());
            }
        }
        outputs.push(cases);
        db.close().await.unwrap();
    }
    assert_eq!(outputs[0], outputs[1]);
}
