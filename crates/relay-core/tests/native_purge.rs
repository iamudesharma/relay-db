#![cfg(feature = "native-storage")]

use relay_core::persistent_memory::{MemoryScope, PersistentMemoryRequest};
use relay_core::{
    Database, Document, Error, EventFilter, IndexDefinition, IndexField, IndexKind, MemoryEntry,
    MemoryRequest, MemoryResult, Mutation, Options, Role, Tenant, VoiceTurn,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

fn options(root: &Path, shared: bool) -> Options {
    let mut opts = Options::new(root);
    opts.native_storage = true;
    opts.initial_shards = 2;
    #[cfg(feature = "native-shared-wal")]
    if shared {
        opts.native_durability = relay_core::NativeDurability::Global;
    }
    #[cfg(not(feature = "native-shared-wal"))]
    assert!(!shared);
    opts
}

fn insert(id: &str, value: i64) -> Mutation {
    Mutation::Insert {
        collection: "docs".into(),
        document: Document {
            id: id.into(),
            body: json!({"value": value}),
        },
    }
}

fn derived_file(root: &Path, tenant: &str) -> std::path::PathBuf {
    root.join("derived-vector-v1").join(format!(
        "{}-fixture.vq",
        hex::encode(Sha256::digest(tenant))
    ))
}

async fn persistent(tenant: &Tenant<'_>, scope: MemoryScope, request: Value) -> Value {
    let request: PersistentMemoryRequest = serde_json::from_value(request).unwrap();
    serde_json::to_value(
        tenant
            .persistent_memory("preferences".into(), scope, request)
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn native_purge_removes_multi_partition_data_and_fences_only_deleted_tenant() {
    for shared in [false, true]
        .into_iter()
        .filter(|&shared| !shared || cfg!(feature = "native-shared-wal"))
    {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("live");
        let mut opts = options(&root, shared);
        // Keep reprovisioning on this exact physical shard so the cursor check
        // exercises the scope incarnation, rather than rejecting by shard ID.
        opts.initial_shards = 1;
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, owner_key) = db.provision_tenant("tenant".into()).await.unwrap();
        let (_, cross_key) = db
            .provision_partition("tenant".into(), "another".into(), "user".into())
            .await
            .unwrap();
        let (_, neighbor_key) = db.provision_tenant("tenant-other".into()).await.unwrap();
        let grant_key = db
            .issue_credential(
                "tenant".into(),
                "default".into(),
                Role::Reader,
                Some("docs".into()),
                300,
            )
            .await
            .unwrap()
            .api_key;
        let owner = db.authenticate(&owner_key).await.unwrap();
        let cross = db.authenticate(&cross_key).await.unwrap();
        let neighbor = db.authenticate(&neighbor_key).await.unwrap();
        let reader = db.authenticate(&grant_key).await.unwrap();
        let stale_cursor = owner.event_head().await.unwrap();
        let neighbor_cursor = neighbor.event_head().await.unwrap();

        owner
            .transact_idempotent("repeatable".into(), vec![insert("same", 1)])
            .await
            .unwrap();
        cross.transact(vec![insert("secondary", 2)]).await.unwrap();
        neighbor.transact(vec![insert("same", 3)]).await.unwrap();
        let index = IndexDefinition {
            name: "by-value".into(),
            fields: vec![IndexField {
                field: "value".into(),
                kind: IndexKind::Signed,
            }],
            unique: true,
        };
        owner
            .define_index("docs".into(), index.clone(), false)
            .await
            .unwrap();
        owner
            .define_index("docs".into(), index, true)
            .await
            .unwrap();
        owner
            .ephemeral_set("old".into(), json!(true), 60_000, None)
            .unwrap();
        let session = owner
            .open_voice_session("old-session".into(), "conversation".into(), 60)
            .await
            .unwrap();
        owner
            .commit_voice_turn(
                session.fence.clone(),
                VoiceTurn {
                    transcript: "old transcript".into(),
                    generated: "old response".into(),
                },
            )
            .await
            .unwrap();
        let cancellation = owner
            .voice_cancellation(session.fence.clone())
            .await
            .unwrap();
        owner
            .memory(MemoryRequest::Upsert {
                collection: "legacy".into(),
                entries: vec![MemoryEntry {
                    id: "old".into(),
                    tag: None,
                    text: "old entry".into(),
                    embedding: vec![1.0, 0.0],
                }],
            })
            .await
            .unwrap();
        for scope in [MemoryScope::Private, MemoryScope::Shared] {
            persistent(
                &owner,
                scope,
                json!({"op":"remember","id":"old","mutation_id":"save-old","input":{
                    "category":"preference","key":"old","text":"old persistent memory",
                    "source":{"kind":"user","reference":"fixture"}
                }}),
            )
            .await;
        }
        #[cfg(feature = "native-multimodel")]
        seed_multimodel(&owner).await;

        let old_artifact = derived_file(&root, "tenant");
        let neighbor_artifact = derived_file(&root, "tenant-other");
        fs::create_dir_all(old_artifact.parent().unwrap()).unwrap();
        fs::write(&old_artifact, "tenant payload").unwrap();
        fs::write(&neighbor_artifact, "another tenant").unwrap();
        db.purge_tenant("tenant".into()).await.unwrap();

        assert!(cancellation.is_cancelled());
        assert!(!old_artifact.exists());
        assert_eq!(
            fs::read_to_string(neighbor_artifact).unwrap(),
            "another tenant"
        );
        for actor in [&owner, &cross, &reader] {
            assert!(matches!(actor.check_live(), Err(Error::Unauthorized)));
        }
        for key in [&owner_key, &cross_key, &grant_key] {
            assert!(matches!(
                db.authenticate(key).await,
                Err(Error::Unauthorized)
            ));
        }
        assert_eq!(
            neighbor
                .read_events(Some(neighbor_cursor), EventFilter::default(), 10)
                .await
                .unwrap()
                .events
                .len(),
            1
        );
        assert_eq!(
            db.audit_entries(0, 100)
                .await
                .unwrap()
                .iter()
                .filter(|row| row.action == "tenant_purge" && row.tenant.is_empty())
                .count(),
            1
        );
        db.close().await.unwrap();

        let db = Database::open(opts).await.unwrap();
        let (_, new_key) = db.provision_tenant("tenant".into()).await.unwrap();
        let (_, new_cross_key) = db
            .provision_partition("tenant".into(), "another".into(), "user".into())
            .await
            .unwrap();
        let new = db.authenticate(&new_key).await.unwrap();
        let new_cross = db.authenticate(&new_cross_key).await.unwrap();
        assert!(
            new.get("docs".into(), "same".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            new_cross
                .get("docs".into(), "secondary".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            new.verify_index("docs".into(), "by-value".into()).await,
            Err(Error::NotFound)
        ));
        assert!(new.ephemeral_get("old").unwrap().is_none());
        assert!(matches!(
            new.voice_session("old-session".into()).await,
            Err(Error::NotFound)
        ));
        assert!(matches!(new.voice_turn(session.fence).await, Ok(None)));
        assert!(
            matches!(new.memory(MemoryRequest::Get { collection: "legacy".into(), ids: vec!["old".into()] }).await.unwrap(), MemoryResult::Records { entries } if entries.is_empty())
        );
        for scope in [MemoryScope::Private, MemoryScope::Shared] {
            assert_eq!(
                persistent(&new, scope, json!({"op":"recall","query":{"limit":5}})).await["records"],
                json!([])
            );
        }
        assert!(matches!(
            new.read_events(Some(stale_cursor), EventFilter::default(), 10)
                .await,
            Err(Error::ResyncRequired)
        ));
        assert!(
            new.read_events(None, EventFilter::default(), 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        // A different payload under the same idempotency key proves the old receipt is absent.
        assert!(
            new.transact_idempotent("repeatable".into(), vec![insert("same", 4)])
                .await
                .unwrap()
                .committed
        );
        #[cfg(feature = "native-multimodel")]
        assert_multimodel_absent(&new).await;
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn failed_native_purge_stays_closed_and_restarts_from_intent() {
    let directory = tempfile::tempdir().unwrap();
    for shared in [false, true]
        .into_iter()
        .filter(|&shared| !shared || cfg!(feature = "native-shared-wal"))
    {
        let root = directory
            .path()
            .join(if shared { "shared" } else { "independent" });
        let db = Database::open(options(&root, shared)).await.unwrap();
        let (_, token) = db.provision_tenant("tenant".into()).await.unwrap();
        let (_, cross_token) = db
            .provision_partition("tenant".into(), "another".into(), "user".into())
            .await
            .unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        owner.transact(vec![insert("old", 3)]).await.unwrap();
        db.authenticate(&cross_token)
            .await
            .unwrap()
            .transact(vec![insert("second", 4)])
            .await
            .unwrap();
        let prior_archive = root.with_extension("before-purge");
        db.backup_coordinated(prior_archive.clone()).await.unwrap();

        let blocked = derived_file(&root, "tenant");
        fs::create_dir_all(&blocked).unwrap();
        assert!(matches!(
            db.purge_tenant("tenant".into()).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(
            owner.get("docs".into(), "old".into()).await,
            Err(Error::Unauthorized)
        ));
        assert!(matches!(
            db.authenticate(&token).await,
            Err(Error::Unauthorized)
        ));
        assert!(
            db.backup_coordinated(root.with_extension("incomplete"))
                .await
                .is_err()
        );
        db.close().await.unwrap();

        fs::remove_dir(&blocked).unwrap();
        fs::write(&blocked, "retry artifact").unwrap();
        let db = Database::open(options(&root, shared)).await.unwrap();
        assert!(!blocked.exists());
        assert!(matches!(
            db.authenticate(&token).await,
            Err(Error::Unauthorized)
        ));
        assert!(matches!(
            db.authenticate(&cross_token).await,
            Err(Error::Unauthorized)
        ));
        let (_, new_token) = db.provision_tenant("tenant".into()).await.unwrap();
        assert!(
            db.authenticate(&new_token)
                .await
                .unwrap()
                .get("docs".into(), "old".into())
                .await
                .unwrap()
                .is_none()
        );
        let after_archive = root.with_extension("after-purge");
        db.backup(after_archive.clone()).await.unwrap();

        let before_restore = root.with_extension("before-restore");
        Database::restore_backup(prior_archive, before_restore.clone())
            .await
            .unwrap();
        let prior = Database::open(options(&before_restore, shared))
            .await
            .unwrap();
        assert!(
            prior
                .authenticate(&token)
                .await
                .unwrap()
                .get("docs".into(), "old".into())
                .await
                .unwrap()
                .is_some()
        );
        prior.close().await.unwrap();

        let after_restore = root.with_extension("after-restore");
        Database::restore_backup(after_archive, after_restore.clone())
            .await
            .unwrap();
        let later = Database::open(options(&after_restore, shared))
            .await
            .unwrap();
        assert!(matches!(
            later.authenticate(&token).await,
            Err(Error::Unauthorized)
        ));
        assert!(
            later
                .authenticate(&new_token)
                .await
                .unwrap()
                .get("docs".into(), "old".into())
                .await
                .unwrap()
                .is_none()
        );
        later.close().await.unwrap();
    }
}

#[tokio::test]
async fn pending_native_purge_survives_unclean_process_exit() {
    for shared in [false, true]
        .into_iter()
        .filter(|&shared| !shared || cfg!(feature = "native-shared-wal"))
    {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("live");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "pending_native_purge_child", "--ignored"])
            .env("RELAYDB_TEST_NATIVE_PURGE_ROOT", &root)
            .env(
                "RELAYDB_TEST_NATIVE_PURGE_SHARED",
                u8::from(shared).to_string(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        fs::remove_dir(derived_file(&root, "tenant")).unwrap();

        let db = Database::open(options(&root, shared)).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        assert!(
            db.authenticate(&key)
                .await
                .unwrap()
                .get("docs".into(), "old".into())
                .await
                .unwrap()
                .is_none()
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "subprocess fixture invoked by pending_native_purge_survives_unclean_process_exit"]
async fn pending_native_purge_child() {
    let root =
        std::path::PathBuf::from(std::env::var_os("RELAYDB_TEST_NATIVE_PURGE_ROOT").unwrap());
    let shared = std::env::var("RELAYDB_TEST_NATIVE_PURGE_SHARED").unwrap() == "1";
    let db = Database::open(options(&root, shared)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![insert("old", 9)])
        .await
        .unwrap();
    fs::create_dir_all(derived_file(&root, "tenant")).unwrap();
    assert!(matches!(
        db.purge_tenant("tenant".into()).await,
        Err(Error::Io(_))
    ));
    // Exit without running Database::close or dropping the live backend.
    std::process::exit(73);
}

#[cfg(feature = "native-multimodel")]
async fn seed_multimodel(actor: &Tenant<'_>) {
    use relay_core::{Fact, ModelMutation, Node};

    let mut vector = vec![0.0; 384];
    vector[0] = 1.0;
    let define: ModelMutation = serde_json::from_value(json!({"op":"define_search_index","value":{
        "source":"nodes","model":"sample","model_version":"1","dimensions":384,
        "max_records":16,"max_index_bytes":1_048_576
    }}))
    .unwrap();
    let node = ModelMutation::CreateNode(Node {
        id: "old-node".into(),
        fact: Fact {
            valid_from: 0,
            valid_until: None,
            inferred: false,
            evidence: "source".into(),
        },
        properties: json!({"text":"only the deleted tenant used these words"}),
    });
    let embedding: ModelMutation = serde_json::from_value(json!({"op":"put_vector","value":{
        "embedding":{"id":"old-node","values":vector,"metadata":{"model":"sample","model_version":"1"}},"properties":{}
    }})).unwrap();
    actor
        .model_transact(
            "graph".into(),
            vec![define, node, embedding],
            Some("graph-mutation".into()),
        )
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"op":"rebuild"})).unwrap();
    actor.search("graph".into(), request).await.unwrap();

    let configuration = serde_json::from_value(json!({"op":"configure","definition":{
        "model":"sample","model_version":"1","dimensions":384,"max_records":16,"max_index_bytes":1_048_576,"source":"nodes"
    }})).unwrap();
    actor
        .graphrag("knowledge".into(), configuration)
        .await
        .unwrap();
    for step in [
        json!({"op":"begin","source_id":"old","version":1,"job_id":"old-job","parts":1,"title":"old notes","locator":"memory","valid_from":0}),
        json!({"op":"stage","source_id":"old","job_id":"old-job","part":0,"data":{"text":"Old evidence for deletion"}}),
        json!({"op":"publish","source_id":"old","job_id":"old-job"}),
    ] {
        actor
            .graphrag("knowledge".into(), serde_json::from_value(step).unwrap())
            .await
            .unwrap();
    }
}

#[cfg(feature = "native-multimodel")]
async fn assert_multimodel_absent(actor: &Tenant<'_>) {
    assert!(
        actor
            .graph_node("graph".into(), "old-node".into())
            .await
            .unwrap()
            .is_none()
    );
    let state = serde_json::from_value(json!({"op":"status"})).unwrap();
    assert!(matches!(
        actor.search("graph".into(), state).await,
        Err(Error::NotFound)
    ));
    let evidence = serde_json::from_value(json!({"op":"status","source_id":"old"})).unwrap();
    let status =
        serde_json::to_value(actor.graphrag("knowledge".into(), evidence).await.unwrap()).unwrap();
    assert!(status["state"]["published"].is_null());
    assert!(status["state"]["job"].is_null());
}
