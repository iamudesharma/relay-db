use std::{
    io::Write,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use relay_storage_native::{
    CommitOptions, Config, Engine, FaultVfs, FileVfs, PAGE_SIZE, Priority, Vfs, WriteBatch,
};

fn options() -> CommitOptions {
    CommitOptions::new(Priority::Realtime, "tenant")
}

fn put(engine: &Engine, key: &str, value: &str) -> u64 {
    let mut batch = WriteBatch::new();
    batch.put(key.as_bytes().to_vec(), value.as_bytes().to_vec());
    engine.commit(batch, options()).unwrap().sequence
}

fn value(engine: &Engine, key: &str) -> Option<String> {
    engine
        .get(key.as_bytes())
        .unwrap()
        .map(|bytes| String::from_utf8(bytes).unwrap())
}

fn controlled_engine(path: &std::path::Path) -> (Engine, Arc<FaultVfs>) {
    let mut wal_path = path.as_os_str().to_os_string();
    wal_path.push("-wal");
    let data = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(path).unwrap())));
    let wal = Arc::new(FileVfs::open(std::path::Path::new(&wal_path)).unwrap());
    (
        Engine::open_with_vfs(data.clone(), wal, Config::default()).unwrap(),
        data,
    )
}

#[test]
fn wal_replays_after_unclean_process_drop() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    {
        let (engine, data) = controlled_engine(&path);
        put(&engine, "stable", "one");
        for round in 0..40 {
            put(&engine, "mutating", &format!("value-{round}"));
        }
        data.fail_syncs_after(data.syncs());
        drop(engine);
    }
    let engine = Engine::open(&path).unwrap();
    assert_eq!(value(&engine, "stable").as_deref(), Some("one"));
    assert_eq!(value(&engine, "mutating").as_deref(), Some("value-39"));
    for index in 0..200 {
        put(&engine, &format!("new-{index}"), "x");
    }
    for index in 0..200 {
        assert_eq!(
            value(&engine, &format!("new-{index}")).as_deref(),
            Some("x")
        );
    }
}

#[test]
fn torn_wal_tail_is_truncated() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    {
        let (engine, data) = controlled_engine(&path);
        for index in 0..50 {
            put(&engine, &format!("key-{index}"), "value");
        }
        data.fail_syncs_after(data.syncs());
        drop(engine);
    }
    let wal = directory.path().join("data.relay-wal");
    let mut file = std::fs::OpenOptions::new().append(true).open(&wal).unwrap();
    file.write_all(&[0xFF; 19]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let engine = Engine::open(&path).unwrap();
    for index in 0..50 {
        assert_eq!(
            value(&engine, &format!("key-{index}")).as_deref(),
            Some("value")
        );
    }
    let length = std::fs::metadata(&wal).unwrap().len();
    assert_eq!(length, 0, "recovery should checkpoint and reset the WAL");
}

#[test]
fn complete_images_without_a_commit_do_not_consume_new_page_ids() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let config = Config {
        dirty_cache_pages: 64,
        ..Config::default()
    };
    let engine = Engine::open_with_config(&source, config).unwrap();
    put(&engine, "durable", "first");
    engine.checkpoint().unwrap();
    let next = engine.stats().next_page;
    let sequence = engine.sequence();
    let checkpoint = std::fs::read(&source).unwrap();
    let mut batch = WriteBatch::new();
    let overflow = vec![0x35; 64 * 1024];
    batch.put(b"overflow", overflow.clone());
    engine.commit(batch, options()).unwrap();
    let wal = std::fs::read(dir.path().join("source-wal")).unwrap();
    // For each frame cut inside its header, at the payload boundary and at
    // both sides of its end. The final frame is the only commit.
    const HEADER: usize = 32;
    let mut cuts = vec![0];
    let mut offset = 0;
    while offset < wal.len() {
        let payload = u32::from_le_bytes(wal[offset..offset + 4].try_into().unwrap());
        let end = offset + HEADER + payload as usize;
        assert_eq!(wal[offset + 8], if end == wal.len() { 2 } else { 1 });
        cuts.extend([offset + 1, offset + HEADER, end - 1, end]);
        offset = end;
    }
    assert_eq!(offset, wal.len());
    for cut in cuts {
        let copy = dir.path().join(format!("recovered-{cut}"));
        std::fs::write(&copy, &checkpoint).unwrap();
        std::fs::write(dir.path().join(format!("recovered-{cut}-wal")), &wal[..cut]).unwrap();
        let recovered = Engine::open(copy).unwrap_or_else(|error| panic!("cut {cut}: {error}"));
        assert_eq!(value(&recovered, "durable").as_deref(), Some("first"));
        let committed = cut == wal.len();
        assert_eq!(
            recovered.sequence(),
            sequence + u64::from(committed),
            "cut {cut}"
        );
        assert_eq!(
            recovered.get(b"overflow").unwrap().as_deref(),
            committed.then_some(overflow.as_slice()),
            "cut {cut}"
        );
        if !committed {
            assert_eq!(recovered.stats().next_page, next, "cut {cut}");
        }
    }
}

#[test]
fn torn_page_is_repaired_from_wal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let wal_path = directory.path().join("data.relay-wal");
    {
        let data: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
        let fault = Arc::new(FaultVfs::new(data));
        let wal: Arc<dyn Vfs> = Arc::new(FileVfs::open(&wal_path).unwrap());
        let engine = Engine::open_with_vfs(fault.clone(), wal, Config::default()).unwrap();
        put(&engine, "before", "value");
        fault.tear_next_write();
        put(&engine, "torn", "repaired");
        fault.fail_syncs_after(fault.syncs());
        drop(engine);
    }
    let engine = Engine::open(&path).unwrap();
    assert_eq!(value(&engine, "before").as_deref(), Some("value"));
    assert_eq!(value(&engine, "torn").as_deref(), Some("repaired"));
}

#[test]
fn failed_sync_poisons_the_engine() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let wal_path = directory.path().join("data.relay-wal");
    let data: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
    let wal_inner: Arc<dyn Vfs> = Arc::new(FileVfs::open(&wal_path).unwrap());
    let wal = Arc::new(FaultVfs::new(wal_inner));
    let engine = Engine::open_with_vfs(data, wal.clone(), Config::default()).unwrap();
    put(&engine, "before", "value");
    wal.fail_syncs_after(wal.syncs());
    let mut batch = WriteBatch::new();
    batch.put(b"after".to_vec(), b"value".to_vec());
    assert!(engine.commit(batch, options()).is_err());
    let mut batch = WriteBatch::new();
    batch.put(b"again".to_vec(), b"value".to_vec());
    assert!(matches!(
        engine.commit(batch, options()),
        Err(relay_storage_native::Error::Poisoned)
    ));
    drop(engine);
    let engine = Engine::open(&path).unwrap();
    assert_eq!(value(&engine, "before").as_deref(), Some("value"));
    assert_eq!(value(&engine, "after").as_deref(), Some("value"));
}

#[test]
fn disk_full_write_failure_does_not_corrupt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let wal_path = directory.path().join("data.relay-wal");
    let data_inner: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
    let data = Arc::new(FaultVfs::new(data_inner));
    let wal: Arc<dyn Vfs> = Arc::new(FileVfs::open(&wal_path).unwrap());
    let engine = Engine::open_with_vfs(data.clone(), wal, Config::default()).unwrap();
    put(&engine, "before", "value");
    data.fail_writes_after(data.writes());
    let mut batch = WriteBatch::new();
    batch.put(b"failed".to_vec(), b"value".to_vec());
    assert!(engine.commit(batch, options()).is_err());
    data.fail_writes_after(u64::MAX);
    put(&engine, "after", "value");
    assert_eq!(value(&engine, "after").as_deref(), Some("value"));
    drop(engine);
    let engine = Engine::open(&path).unwrap();
    assert_eq!(value(&engine, "before").as_deref(), Some("value"));
    assert!(value(&engine, "failed").is_none());
    assert_eq!(value(&engine, "after").as_deref(), Some("value"));
}

#[test]
fn interrupted_checkpoint_keeps_the_wal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let wal_path = directory.path().join("data.relay-wal");
    let data_inner: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
    let data = Arc::new(FaultVfs::new(data_inner));
    let wal: Arc<dyn Vfs> = Arc::new(FileVfs::open(&wal_path).unwrap());
    let engine = Engine::open_with_vfs(data.clone(), wal, Config::default()).unwrap();
    for index in 0..20 {
        put(&engine, &format!("key-{index}"), &format!("value-{index}"));
    }
    data.fail_syncs_after(data.syncs() + 1);
    assert!(engine.checkpoint().is_err());
    assert!(matches!(
        engine.checkpoint(),
        Err(relay_storage_native::Error::Poisoned)
    ));
    assert!(matches!(
        engine.commit(WriteBatch::new(), options()),
        Err(relay_storage_native::Error::Poisoned)
    ));
    assert_eq!(value(&engine, "key-19").as_deref(), Some("value-19"));
    drop(engine);
    let engine = Engine::open(&path).unwrap();
    for index in 0..20 {
        assert_eq!(
            value(&engine, &format!("key-{index}")).as_deref(),
            Some(format!("value-{index}").as_str())
        );
    }
}

#[test]
fn one_corrupt_metadata_copy_falls_back_to_the_other() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    {
        let engine = Engine::open(&path).unwrap();
        put(&engine, "key", "value");
    }
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[100] ^= 0xFF;
    std::fs::write(&path, bytes).unwrap();
    let engine = Engine::open(&path).unwrap();
    assert_eq!(value(&engine, "key").as_deref(), Some("value"));
}

#[test]
fn corrupt_data_page_is_detected() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let root = {
        let engine = Engine::open(&path).unwrap();
        put(&engine, "key", "value");
        let root = engine.stats().root.expect("root page");
        drop(engine);
        root
    };
    let mut bytes = std::fs::read(&path).unwrap();
    let offset = root as usize * PAGE_SIZE + 100;
    bytes[offset] ^= 0xFF;
    std::fs::write(&path, bytes).unwrap();
    let engine = Engine::open(&path).unwrap();
    assert!(matches!(
        engine.get(b"key"),
        Err(relay_storage_native::Error::Corrupt(_))
    ));
}

#[test]
fn free_pages_are_reused_after_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut batch = WriteBatch::new();
    for index in 0..2000u32 {
        batch.put(format!("key-{index}").into_bytes(), b"seed".to_vec());
    }
    engine.commit(batch, options()).unwrap();
    let mut baseline = 0;
    for round in 0..40u32 {
        let mut batch = WriteBatch::new();
        for index in 0..500u32 {
            batch.put(
                format!("key-{index}").into_bytes(),
                format!("round-{round}").into_bytes(),
            );
        }
        engine.commit(batch, options()).unwrap();
        if round % 5 == 0 {
            engine.checkpoint().unwrap();
        }
        if round == 0 {
            baseline = engine.stats().next_page;
        }
    }
    engine.checkpoint().unwrap();
    let stats = engine.stats();
    assert!(stats.free_pages > 0, "reclaimed pages should be reusable");
    assert!(
        stats.next_page < baseline + 200,
        "page growth should be bounded by reclamation: {} -> {}",
        baseline,
        stats.next_page
    );
    for index in 0..500u32 {
        assert_eq!(
            value(&engine, &format!("key-{index}")).as_deref(),
            Some("round-39")
        );
    }
}

#[test]
fn concurrent_readers_see_stable_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(directory.path().join("data.relay")).unwrap());
    put(&engine, "key", "value-0");
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let engine = engine.clone();
        let stop = stop.clone();
        readers.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let snapshot = engine.snapshot();
                let first = snapshot.get(b"key").unwrap().unwrap();
                std::thread::yield_now();
                let second = snapshot.get(b"key").unwrap().unwrap();
                assert_eq!(first, second);
                assert!(first.starts_with(b"value-"));
            }
        }));
    }
    for round in 1..200u32 {
        put(&engine, "key", &format!("value-{round}"));
        if round % 20 == 0 {
            engine.checkpoint().unwrap();
        }
        std::thread::sleep(Duration::from_micros(50));
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
    assert_eq!(value(&engine, "key").as_deref(), Some("value-199"));
}

#[test]
fn process_termination_keeps_acknowledged_commits() {
    const CHILD: &str = "RELAY_NATIVE_CRASH_CHILD";
    if let Ok(directory) = std::env::var(CHILD) {
        let path = std::path::PathBuf::from(directory).join("data.relay");
        let engine = Engine::open(path).unwrap();
        for index in 0..500 {
            put(&engine, &format!("key-{index}"), "durable");
        }
        std::process::exit(0);
    }
    let directory = tempfile::tempdir().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("process_termination_keeps_acknowledged_commits")
        .arg("--nocapture")
        .env(CHILD, directory.path())
        .status()
        .unwrap();
    assert!(status.success());
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    for index in 0..500 {
        assert_eq!(
            value(&engine, &format!("key-{index}")).as_deref(),
            Some("durable")
        );
    }
}

#[test]
fn complete_corrupt_wal_frame_is_preserved_on_failed_open() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let wal_path = directory.path().join("data.relay-wal");
    let data: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
    let wal = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(&wal_path).unwrap())));
    let engine = Engine::open_with_vfs(data, wal.clone(), Config::default()).unwrap();
    put(&engine, "first", "committed");
    put(&engine, "second", "committed");

    // Preserve the acknowledged WAL and force a sync failure to suppress the close checkpoint.
    let mut bytes = std::fs::read(&wal_path).unwrap();
    wal.fail_syncs_after(wal.syncs());
    let mut pending = WriteBatch::new();
    pending.put(b"third".to_vec(), b"ambiguous".to_vec());
    assert!(engine.commit(pending, options()).is_err());
    drop(engine);
    bytes[4] ^= 1;
    std::fs::write(&wal_path, &bytes).unwrap();

    assert!(matches!(
        Engine::open(&path),
        Err(relay_storage_native::Error::Corrupt(
            "WAL record checksum mismatch"
        ))
    ));
    assert_eq!(std::fs::read(wal_path).unwrap(), bytes);
}

#[test]
fn rejected_write_does_not_reclaim_pages_pinned_by_a_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let engine = Engine::open(&path).unwrap();
    put(&engine, "key", "original");
    let pinned = engine.snapshot();
    put(&engine, "key", "updated");

    let mut rejected = WriteBatch::new();
    rejected.expect(b"key".to_vec(), Some(b"original".to_vec()));
    assert!(matches!(
        engine.commit(rejected, options()),
        Err(relay_storage_native::Error::Conflict)
    ));
    put(&engine, "key", "latest");
    assert_eq!(
        pinned.get(b"key").unwrap().as_deref(),
        Some(b"original".as_slice())
    );
    assert_eq!(
        engine.get(b"key").unwrap().as_deref(),
        Some(b"latest".as_slice())
    );
}

#[test]
fn file_ownership_stays_with_a_surviving_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let engine = Engine::open(&path).unwrap();
    put(&engine, "key", "value");
    let snapshot = engine.snapshot();
    assert!(
        matches!(Engine::open(&path), Err(relay_storage_native::Error::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    drop(engine);
    assert!(
        matches!(Engine::open(&path), Err(relay_storage_native::Error::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    assert_eq!(
        snapshot.get(b"key").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
    drop(snapshot);
    assert_eq!(
        value(&Engine::open(path).unwrap(), "key").as_deref(),
        Some("value")
    );
}
