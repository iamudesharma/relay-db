//! Identity and retention against the production SQLite runtime.
use relay_core::{
    DEFAULT_PARTITION, Database, Error, MemoryEntry, MemoryRequest, MemoryResult, Options, Role,
};
use serde_json::{Value, json};

fn memory(id: &str, description: &str, expiry: Option<i64>) -> MemoryEntry {
    let mut value = json!({"text": description, "source": "test fixture"});
    if let Some(expiry) = expiry {
        value["retention_until_ms"] = json!(expiry);
    }
    MemoryEntry {
        id: id.into(),
        tag: None,
        text: value.to_string(),
        embedding: vec![],
    }
}

async fn stored(tenant: &relay_core::Tenant<'_>, id: &str) -> Vec<MemoryEntry> {
    let reply = tenant
        .agent_memory(
            false,
            MemoryRequest::Get {
                collection: "notes".into(),
                ids: vec![id.into()],
            },
        )
        .await
        .unwrap();
    let MemoryResult::Records { entries } = reply else {
        panic!("expected memory records");
    };
    entries
}

#[tokio::test]
async fn adoption_key_rotation_and_restart_keep_the_private_namespace() {
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("live");
    let options = Options::new(live);
    let db = Database::open(options.clone()).await.unwrap();
    let (_, legacy) = db.provision_tenant("alpha".into()).await.unwrap();
    db.provision_tenant("other".into()).await.unwrap();
    let initial = db.authenticate(&legacy).await.unwrap();
    let before = initial.credential_id().to_string();
    initial
        .agent_memory(
            false,
            MemoryRequest::Insert {
                collection: "notes".into(),
                entries: vec![memory("seed", "maintain privacy", None)],
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        db.create_agent_identity(
            "other".into(),
            DEFAULT_PARTITION.into(),
            Some(before.clone())
        )
        .await,
        Err(Error::NotFound)
    ));
    let record = db
        .create_agent_identity(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            Some(before.clone()),
        )
        .await
        .unwrap();
    assert_eq!(record.id, before);
    assert!(matches!(
        db.create_agent_identity(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            Some(before.clone())
        )
        .await,
        Err(Error::Conflict)
    ));
    let fresh = db
        .create_agent_identity("alpha".into(), DEFAULT_PARTITION.into(), None)
        .await
        .unwrap();
    assert_ne!(fresh.id, before);
    let listed = db
        .agent_identities("alpha".into(), DEFAULT_PARTITION.into(), None, 1)
        .await
        .unwrap();
    let mut expected = [before.clone(), fresh.id.clone()];
    expected.sort();
    assert_eq!(listed.identities[0].id, expected[0]);
    let listed = db
        .agent_identities(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            listed.next_after,
            1,
        )
        .await
        .unwrap();
    assert_eq!(listed.identities[0].id, expected[1]);
    assert!(listed.next_after.is_none());

    let separate = db
        .issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            fresh.id,
            Role::Reader,
            None,
            300,
        )
        .await
        .unwrap();
    let unrelated = db.authenticate(&separate.api_key).await.unwrap();
    assert!(stored(&unrelated, "seed").await.is_empty());

    let rotated = db
        .issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            record.id.clone(),
            Role::Reader,
            Some("notes".into()),
            300,
        )
        .await
        .unwrap();
    assert_ne!(rotated.id, record.id);
    db.revoke_credential(before.clone()).await.unwrap();
    assert!(matches!(initial.check_live(), Err(Error::Unauthorized)));
    let tenant = db.authenticate(&rotated.api_key).await.unwrap();
    assert_eq!(tenant.agent_identity_id(), record.id);
    assert_eq!(stored(&tenant, "seed").await.len(), 1);
    assert!(matches!(
        tenant
            .agent_memory(
                false,
                MemoryRequest::Insert {
                    collection: "notes".into(),
                    entries: vec![memory("write", "refused", None)]
                }
            )
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        tenant
            .agent_memory(
                false,
                MemoryRequest::Get {
                    collection: "other".into(),
                    ids: vec!["seed".into()]
                }
            )
            .await,
        Err(Error::Forbidden)
    ));
    db.set_agent_identity_enabled(
        "alpha".into(),
        DEFAULT_PARTITION.into(),
        record.id.clone(),
        false,
    )
    .await
    .unwrap();
    assert!(matches!(tenant.check_live(), Err(Error::Unauthorized)));
    assert!(matches!(
        db.issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            record.id.clone(),
            Role::Reader,
            None,
            300
        )
        .await,
        Err(Error::Forbidden)
    ));
    db.set_agent_identity_enabled(
        "alpha".into(),
        DEFAULT_PARTITION.into(),
        record.id.clone(),
        true,
    )
    .await
    .unwrap();
    assert!(matches!(
        db.authenticate(&rotated.api_key).await,
        Err(Error::Unauthorized)
    ));
    let successor = db
        .issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            record.id,
            Role::Reader,
            None,
            300,
        )
        .await
        .unwrap();
    db.close().await.unwrap();
    let reopened = Database::open(options).await.unwrap();
    let tenant = reopened.authenticate(&successor.api_key).await.unwrap();
    assert_eq!(stored(&tenant, "seed").await.len(), 1);
    let archive = temp.path().join("backup");
    reopened.backup_coordinated(archive.clone()).await.unwrap();
    reopened.purge_tenant("alpha".into()).await.unwrap();
    reopened.doctor().await.unwrap();
    reopened.close().await.unwrap();

    let restored = temp.path().join("restored");
    Database::restore_backup(archive, restored.clone())
        .await
        .unwrap();
    let restored = Database::open(Options::new(restored)).await.unwrap();
    let tenant = restored.authenticate(&successor.api_key).await.unwrap();
    assert_eq!(stored(&tenant, "seed").await.len(), 1);
    restored.close().await.unwrap();
}

#[tokio::test]
async fn retention_hides_expired_rows_preserves_correction_deadlines_and_cleans_fts() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(root.path())).await.unwrap();
    let (shard, key) = db.provision_tenant("alpha".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let horizon = 3_000_000_000_000;
    tenant
        .agent_memory(
            false,
            MemoryRequest::Insert {
                collection: "notes".into(),
                entries: vec![
                    memory("expired-one", "keyword expired", Some(1)),
                    memory("expired-two", "keyword expired", Some(2)),
                    memory("renewed", "keyword expired", Some(3)),
                    memory("kept", "keyword fresh", Some(horizon)),
                ],
            },
        )
        .await
        .unwrap();
    assert!(stored(&tenant, "expired-one").await.is_empty());
    let MemoryResult::Matches { hits } = tenant
        .agent_memory(
            false,
            MemoryRequest::Search {
                collection: "notes".into(),
                text: Some("keyword".into()),
                embedding: None,
                tag: None,
                distance: Default::default(),
                limit: 16,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected memory matches")
    };
    assert_eq!(
        hits.into_iter().map(|hit| hit.id).collect::<Vec<_>>(),
        ["kept"]
    );
    assert!(matches!(
        tenant
            .agent_memory(
                false,
                MemoryRequest::Replace {
                    collection: "notes".into(),
                    entries: vec![memory("expired-one", "cannot correct", None)],
                }
            )
            .await,
        Err(Error::NotFound)
    ));
    tenant
        .agent_memory(
            false,
            MemoryRequest::Replace {
                collection: "notes".into(),
                entries: vec![memory("kept", "updated keyword", None)],
            },
        )
        .await
        .unwrap();
    let updated: Value = serde_json::from_str(&stored(&tenant, "kept").await[0].text).unwrap();
    assert_eq!(updated["retention_until_ms"], horizon);
    tenant
        .agent_memory(
            false,
            MemoryRequest::Insert {
                collection: "notes".into(),
                entries: vec![memory("renewed", "kept replacement", None)],
            },
        )
        .await
        .unwrap();
    let mut ordinary = memory("ordinary", "ordinary JSON text", Some(1));
    ordinary.embedding = vec![1.0];
    tenant
        .memory(MemoryRequest::Insert {
            collection: "notes".into(),
            entries: vec![ordinary],
        })
        .await
        .unwrap();
    assert_eq!(db.sweep_expired_agent_memory(shard, 1).await.unwrap(), 1);
    assert_eq!(db.sweep_expired_agent_memory(shard, 1).await.unwrap(), 1);
    assert_eq!(db.sweep_expired_agent_memory(shard, 64).await.unwrap(), 0);
    assert_eq!(stored(&tenant, "renewed").await.len(), 1);
    let MemoryResult::Records { entries } = tenant
        .memory(MemoryRequest::Get {
            collection: "notes".into(),
            ids: vec!["ordinary".into()],
        })
        .await
        .unwrap()
    else {
        panic!("expected ordinary records")
    };
    assert_eq!(entries.len(), 1);
    db.close().await.unwrap();

    let shard = root.path().join("shards/shard-000001/data.db");
    let reader = rusqlite::Connection::open(shard).unwrap();
    let residue: i64 = reader.query_row(
        "SELECT count(*) FROM memory_terms t LEFT JOIN memory_entries e ON e.row_id=t.rowid WHERE e.row_id IS NULL",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(residue, 0);
}
