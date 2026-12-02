//! Matched local catalog and data-shard measurements for both runtime backends.

use std::{future::Future, path::Path, sync::Arc, time::Instant};

use relay_core::{
    DEFAULT_PARTITION, Database, Document, EventFilter, Mutation, NativeDurability, Options,
    Result, Role,
};
use serde_json::json;

async fn measure<T>(operation: &'static str, work: impl Future<Output = Result<T>>) -> Result<T> {
    let start = Instant::now();
    let result = work.await;
    println!(
        "{}",
        json!({"kind":"sample","operation":operation,"elapsed_ns":start.elapsed().as_nanos(),
               "ok":result.is_ok()})
    );
    result
}

fn catalog_files(root: &Path, position: &str) -> std::io::Result<()> {
    let mut sizes = std::collections::BTreeMap::new();
    for entry in root.read_dir()? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("catalog.") && entry.file_type()?.is_file() {
            sizes.insert(name.into_owned(), entry.metadata()?.len());
        }
    }
    println!(
        "{}",
        json!({"kind":"files","position":position,"sizes":sizes})
    );
    Ok(())
}

async fn documents(db: &Database, key: &str, lane: &'static str) -> Result<()> {
    let actor = db.authenticate(key).await?;
    for row in 0..64 {
        let mutation = Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: format!("{lane}-{row}"),
                body: json!({"row":row}),
            },
        };
        measure(lane, actor.transact(vec![mutation])).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let selector = std::env::args().nth(1);
    let native = match selector.as_deref() {
        Some("native") => true,
        Some("sqlite") => false,
        _ => return Err(relay_core::Error::Invalid("expected sqlite or native")),
    };
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("live");
    let mut options = Options::new(&root);
    options.native_storage = native;
    if native {
        options.native_durability = NativeDurability::Global;
    }
    options.initial_shards = 4;
    println!(
        "{}",
        json!({"kind":"configuration","native":native,"shards":4,"tenants":32,
                          "concurrent_catalog_writers":4,"sqlite_profile":"wal_full"})
    );
    let db = Arc::new(measure("fresh_startup", Database::open(options.clone())).await?);
    catalog_files(&root, "initialized")?;
    let mut keys = Vec::with_capacity(32);
    for index in 0..32 {
        let tenant = format!("tenant-{index:02}");
        let (shard, key) = measure("provision", db.provision_tenant(tenant.clone())).await?;
        keys.push((tenant, shard, key));
    }

    for (tenant, shard, key) in &keys {
        let actor = measure("uncached_authentication", db.authenticate(key)).await?;
        assert_eq!(actor.id(), tenant);
        measure(
            "route_and_grant_lookup",
            db.authenticate_transport_identity(actor.credential_id().into(), None),
        )
        .await?;
        assert!(db.shard_status().iter().any(|(id, _, _)| id == shard));
        for _ in 0..16 {
            assert_eq!(
                measure("cached_authentication", db.authenticate(key))
                    .await?
                    .id(),
                tenant
            );
        }
        let identity = db
            .create_agent_identity(tenant.clone(), DEFAULT_PARTITION.into(), None)
            .await?;
        let old = db
            .issue_agent_identity_credential(
                tenant.clone(),
                DEFAULT_PARTITION.into(),
                identity.id.clone(),
                Role::Reader,
                Some("notes".into()),
                300,
            )
            .await?;
        let active = db.authenticate(&old.api_key).await?;
        let start = Instant::now();
        let new = db
            .issue_agent_identity_credential(
                tenant.clone(),
                DEFAULT_PARTITION.into(),
                identity.id,
                Role::Reader,
                Some("notes".into()),
                300,
            )
            .await?;
        db.revoke_credential(old.id).await?;
        println!(
            "{}",
            json!({"kind":"sample","operation":"credential_rotation",
                             "elapsed_ns":start.elapsed().as_nanos(),"ok":true})
        );
        assert!(active.check_live().is_err());
        let delegated = db.authenticate(&new.api_key).await?;
        assert!(matches!(
            delegated.get("private".into(), "none".into()).await,
            Err(relay_core::Error::Forbidden)
        ));
    }

    let actor = db.authenticate(&keys[0].2).await?;
    let cursor = actor.event_head().await?;
    let filter = EventFilter::default();
    let fingerprint = filter.fingerprint()?;
    for index in 0..32 {
        let consumer = format!("subscriber-{index:02}");
        measure(
            "subscriber_checkpoint",
            actor.acknowledge(
                consumer,
                fingerprint.clone(),
                cursor.clone(),
                filter.clone(),
            ),
        )
        .await?;
    }
    documents(&db, &keys[0].2, "shard_write_alone").await?;
    let mut jobs = tokio::task::JoinSet::new();
    let writer = db.clone();
    let key = keys[0].2.clone();
    jobs.spawn(async move { documents(&writer, &key, "shard_write_with_catalog").await });
    for worker in 0..4 {
        let writer = db.clone();
        jobs.spawn(async move {
            for index in 0..8 {
                measure(
                    "concurrent_provision",
                    writer.provision_tenant(format!("concurrent-{worker}-{index}")),
                )
                .await?;
            }
            Ok(())
        });
    }
    while let Some(outcome) = jobs.join_next().await {
        outcome.map_err(|_| relay_core::Error::WorkerStopped)??;
    }
    catalog_files(&root, "before_backup")?;
    let archive = directory.path().join("archive");
    measure("coordinated_backup", db.backup_coordinated(archive.clone())).await?;
    drop(actor);
    let db = Arc::into_inner(db).expect("catalog jobs have returned");
    db.close().await?;
    let db = measure("clean_reopen", Database::open(options.clone())).await?;
    let actor = db.authenticate(&keys[0].2).await?;
    assert_eq!(
        actor
            .subscription_checkpoint("subscriber-00".into(), fingerprint)
            .await?,
        Some(cursor)
    );
    assert_eq!(actor.list("notes".into(), None, 8).await?.len(), 8);
    drop(actor);
    db.close().await?;
    let restored = directory.path().join("restored");
    measure(
        "archive_restore",
        Database::restore_backup(archive, restored.clone()),
    )
    .await?;
    options.data_dir = restored;
    let db = Database::open(options).await?;
    let actor = db.authenticate(&keys[0].2).await?;
    assert!(
        actor
            .get("notes".into(), "shard_write_alone-0".into())
            .await?
            .is_some()
    );
    println!(
        "{}",
        json!({"kind":"verified","reopen":true,"subscribers":32,"restore":true})
    );
    Ok(())
}
