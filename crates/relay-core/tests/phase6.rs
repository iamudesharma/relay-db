use std::{
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use relay_core::{CheckpointMode, Database, Document, Error, EventFilter, Mutation, Options};
use serde_json::json;

fn document(id: &str) -> Mutation {
    Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: id.into(),
            body: json!({"value": id}),
        },
    }
}

#[tokio::test]
async fn killed_writer_discards_an_uncommitted_transaction() {
    let workspace = tempfile::tempdir().unwrap();
    let db_path = workspace.path().join("db");
    let signal = workspace.path().join("writer-ready");
    let db = Database::open(Options::new(&db_path)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant
        .transact_idempotent("committed".into(), vec![document("prior")])
        .await
        .unwrap();
    db.close().await.unwrap();

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "uncommitted_writer_child"])
        .env("RELAYDB_FAULT_SHARD", shard(&db_path))
        .env("RELAYDB_FAULT_READY", &signal)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let ready = loop {
        if signal.is_file() {
            break true;
        }
        if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    if child.try_wait().unwrap().is_none() {
        child.kill().unwrap();
    }
    let exit = child.wait().unwrap();
    assert!(
        ready && !exit.success(),
        "writer fixture did not reach its uncommitted state"
    );

    let db = Database::open(Options::new(db_path)).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert!(
        tenant
            .get("notes".into(), "discard".into())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        tenant
            .get("notes".into(), "prior".into())
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        tenant
            .transact_idempotent("committed".into(), vec![document("prior")])
            .await
            .unwrap()
            .committed
    );
    assert_eq!(
        tenant
            .read_events(None, EventFilter::default(), 10)
            .await
            .unwrap()
            .events
            .len(),
        1
    );
    db.close().await.unwrap();
}

#[test]
#[ignore = "spawned and terminated by killed_writer_discards_an_uncommitted_transaction"]
fn uncommitted_writer_child() {
    let path = std::env::var_os("RELAYDB_FAULT_SHARD").unwrap();
    let signal = std::env::var_os("RELAYDB_FAULT_READY").unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch("PRAGMA cache_size=1;
        BEGIN IMMEDIATE;
        INSERT INTO documents VALUES ('tenant','default','notes','discard',json_object('data',hex(randomblob(100000))),2);").unwrap();
    std::fs::write(signal, b"ready").unwrap();
    std::thread::sleep(Duration::from_secs(15));
    panic!("parent did not terminate the child");
}

fn shard(root: &Path) -> std::path::PathBuf {
    root.join("shards/shard-000001/data.db")
}

#[tokio::test]
async fn pinned_wal_reader_reports_checkpoint_contention_and_allows_retry() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(directory.path()))
        .await
        .unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.transact(vec![document("first")]).await.unwrap();
    let reader = rusqlite::Connection::open(shard(directory.path())).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    assert_eq!(
        reader
            .query_row("SELECT count(*) FROM documents", [], |row| row
                .get::<_, u32>(0))
            .unwrap(),
        1
    );
    tenant.transact(vec![document("next")]).await.unwrap();
    let report = db.checkpoint(CheckpointMode::Passive).await.unwrap();
    let shard_report = report
        .iter()
        .find(|record| record.shard == Some(1))
        .unwrap();
    assert!(shard_report.wal_pages > shard_report.checkpointed_pages);
    assert!(
        db.checkpoint(CheckpointMode::Truncate)
            .await
            .unwrap()
            .iter()
            .any(|record| record.shard == Some(1) && record.busy)
    );
    reader.execute_batch("COMMIT").unwrap();
    drop(reader);
    assert!(
        db.checkpoint(CheckpointMode::Truncate)
            .await
            .unwrap()
            .iter()
            .all(|record| !record.busy)
    );
    assert!(
        tenant
            .get("notes".into(), "next".into())
            .await
            .unwrap()
            .is_some()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn failed_archive_and_incomplete_destination_leave_live_data_recoverable() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("live");
    let archive = directory.path().join("archive");
    let destination = directory.path().join("destination");
    let retry = directory.path().join("retry");
    let db = Database::open(Options::new(&root)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![document("before")])
        .await
        .unwrap();
    assert!(db.backup_coordinated(root.join("nested")).await.is_err());
    db.backup_coordinated(archive.clone()).await.unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(destination.join(".relaydb-incomplete"), b"").unwrap();
    assert!(matches!(
        Database::open(Options::new(&destination)).await,
        Err(Error::Layout(_))
    ));
    assert!(
        Database::restore_backup(archive.clone(), destination)
            .await
            .is_err()
    );
    Database::restore_backup(archive, retry.clone())
        .await
        .unwrap();
    let restored = Database::open(Options::new(retry)).await.unwrap();
    assert!(
        restored
            .authenticate(&key)
            .await
            .unwrap()
            .get("notes".into(), "before".into())
            .await
            .unwrap()
            .is_some()
    );
    restored.close().await.unwrap();
    db.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn new_data_and_archive_roots_are_owner_private() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("live");
    let archive = directory.path().join("archive");
    let db = Database::open(Options::new(&root)).await.unwrap();
    db.backup_coordinated(archive.clone()).await.unwrap();
    for path in [root, archive] {
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o077, 0);
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn bounded_writer_queue_recovers_after_pressure() {
    use std::sync::Arc;
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.queue_capacity = 1;
    let db = Arc::new(Database::open(options).await.unwrap());
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.event_head().await.unwrap();
    let blocker = rusqlite::Connection::open(shard(directory.path())).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut writes = tokio::task::JoinSet::new();
    for id in ["active", "queued"] {
        let (remote, token) = (db.clone(), key.clone());
        writes.spawn(async move {
            remote
                .authenticate(&token)
                .await
                .unwrap()
                .transact(vec![document(id)])
                .await
        });
        let expected = writes.len() as u64;
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let metrics = db.write_queue_metrics().remove(0).1;
                if metrics.admitted == expected && metrics.realtime_depth == expected as usize - 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
    }
    let denied = Instant::now();
    assert!(matches!(
        tenant.transact(vec![document("retry")]).await,
        Err(Error::Overloaded)
    ));
    let denial_micros = denied.elapsed().as_micros();
    let recovery = Instant::now();
    blocker.execute_batch("COMMIT").unwrap();
    drop(blocker);
    while let Some(result) = writes.join_next().await {
        result.unwrap().unwrap();
    }
    tenant.transact(vec![document("retry")]).await.unwrap();
    let metrics = db.write_queue_metrics().remove(0).1;
    assert_eq!(
        (metrics.admitted, metrics.rejected, metrics.realtime_depth),
        (3, 1, 0)
    );
    assert_eq!(
        tenant
            .read_events(None, EventFilter::default(), 10)
            .await
            .unwrap()
            .events
            .len(),
        3
    );
    println!(
        "denial_us={denial_micros} recovery_us={}",
        recovery.elapsed().as_micros()
    );
    Arc::into_inner(db)
        .unwrap_or_else(|| panic!("all clients finished"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn corrupt_live_shard_requires_restoring_from_a_verified_archive() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("live");
    let archive = directory.path().join("archive");
    let recovered = directory.path().join("recovered");
    let db = Database::open(Options::new(&root)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![document("saved")])
        .await
        .unwrap();
    db.backup(archive.clone()).await.unwrap();

    std::fs::write(shard(&root), b"simulated damaged shard header").unwrap();
    assert!(Database::open(Options::new(&root)).await.is_err());
    Database::restore_backup(archive, recovered.clone())
        .await
        .unwrap();
    let db = Database::open(Options::new(recovered)).await.unwrap();
    assert!(
        db.authenticate(&key)
            .await
            .unwrap()
            .get("notes".into(), "saved".into())
            .await
            .unwrap()
            .is_some()
    );
    db.close().await.unwrap();
}
