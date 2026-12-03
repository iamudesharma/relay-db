use std::{fs, sync::Arc};

use relay_storage_native::{
    CommitOptions, Config, Engine, Error, MAX_VALUE_BYTES, MemoryBudget, PAGE_SIZE, WriteBatch,
    verify_backup,
};

fn put(engine: &Engine, key: &[u8], value: &[u8]) {
    let mut batch = WriteBatch::new();
    batch.put(key, value);
    engine.commit(batch, CommitOptions::default()).unwrap();
}

#[test]
fn missing_deletes_do_not_write_or_retire_tree_pages() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path().join("data")).unwrap();
    for i in 0_u8..35 {
        put(&engine, &[i], &[i; 384]);
    }
    let (data, _) = engine.file_io_stats();
    let before = engine.stats();
    let mut batch = WriteBatch::new();
    batch.delete(b"missing");
    engine.commit(batch, CommitOptions::default()).unwrap();
    assert_eq!(engine.file_io_stats().0.write_bytes, data.write_bytes);
    assert_eq!(engine.stats().root, before.root);
    assert_eq!(engine.stats().free_pages, before.free_pages);
    assert_eq!(engine.range(None, None, 99).unwrap().len(), 35);
}

#[test]
fn overflow_values_survive_replace_range_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let engine = Engine::open(&path).unwrap();
    let value = (0..MAX_VALUE_BYTES)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    put(&engine, b"big", &value);
    let pinned = engine.snapshot();
    let mut batch = WriteBatch::new();
    batch.expect(b"big", Some(value.clone()));
    batch.put(b"big", vec![1; 8_000]);
    batch.put(b"big", vec![2; 32_768]);
    batch.put(b"next", b"small");
    engine.commit(batch, CommitOptions::default()).unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(pinned.get(b"big").unwrap(), Some(value));
    drop(pinned);
    assert_eq!(
        engine.range(Some(b"big"), None, 2).unwrap()[0].1,
        vec![2; 32_768]
    );
    drop(engine);
    let engine = Engine::open(path).unwrap();
    assert_eq!(engine.get(b"big").unwrap(), Some(vec![2; 32_768]));
    let mut batch = WriteBatch::new();
    batch.delete(b"big");
    engine.commit(batch, CommitOptions::default()).unwrap();
    assert!(engine.get(b"big").unwrap().is_none());
    assert_eq!(engine.get(b"next").unwrap(), Some(b"small".to_vec()));
}

#[test]
fn shared_cache_reservation_follows_snapshot_lifetime_and_denies_overcommit() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryBudget::new(23 * PAGE_SIZE));
    let config = Config {
        cache_pages: 16,
        memory_budget: Some(budget.clone()),
        ..Default::default()
    };
    let engine = Engine::open_with_config(dir.path().join("a"), config.clone()).unwrap();
    put(&engine, b"x", b"y");
    assert!(budget.reserved() >= 16 * PAGE_SIZE);
    let mut batch = WriteBatch::new();
    batch.put(b"too-wide", vec![0; 23 * PAGE_SIZE]);
    assert!(matches!(
        engine.commit(batch, CommitOptions::default()),
        Err(Error::Overloaded)
    ));
    let snapshot = engine.snapshot();
    drop(engine);
    assert!(matches!(
        Engine::open_with_config(dir.path().join("b"), config.clone()),
        Err(Error::Overloaded)
    ));
    drop(snapshot);
    assert_eq!(budget.reserved(), 0);
    assert!(Engine::open_with_config(dir.path().join("b"), config).is_ok());
}

#[test]
fn backup_restores_overflow_and_detects_truncated_archives() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path().join("live")).unwrap();
    put(&engine, b"a/receipt", b"ok");
    put(&engine, b"z/outbox", &vec![3; 10_000]);
    let archive = dir.path().join("archive");
    let info = engine.backup_to(&archive).unwrap();
    assert_eq!(info.records, 2);
    assert_eq!(verify_backup(&archive).unwrap(), info);
    put(&engine, b"a/receipt", b"newer");
    let target = dir.path().join("restored");
    assert_eq!(Engine::restore_new(&archive, &target).unwrap(), info);
    let restored = Engine::open(&target).unwrap();
    assert_eq!(restored.get(b"a/receipt").unwrap(), Some(b"ok".to_vec()));
    assert_eq!(restored.get(b"z/outbox").unwrap(), Some(vec![3; 10_000]));
    let broken = dir.path().join("broken");
    let mut bytes = fs::read(archive).unwrap();
    bytes.truncate(bytes.len() - 4);
    fs::write(&broken, bytes).unwrap();
    let absent = dir.path().join("absent");
    assert!(Engine::restore_new(broken, &absent).is_err());
    assert!(!absent.exists());
}

#[cfg(feature = "shared-wal-research")]
#[test]
fn shared_barrier_covers_tagged_frames_and_ambiguous_reopen() {
    use relay_storage_native::{
        FaultVfs, FileVfs,
        shared_wal::{ShardCommit, SharedWal},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared");
    let fault = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(&path).unwrap())));
    let (mut wal, recovered) = SharedWal::open_with_vfs(fault.clone()).unwrap();
    assert!(recovered.is_empty());
    let commit = |shard, sequence| ShardCommit {
        shard,
        sequence,
        payload: vec![shard as u8; 4096],
    };
    let tagged = [commit(1, 1), commit(2, 1)];
    assert_eq!(wal.append(&tagged).unwrap().len(), 2);
    assert_eq!(fault.syncs(), 1);
    fault.fail_syncs_after(1);
    assert!(wal.append(&[commit(1, 2), commit(2, 2)]).is_err());
    assert!(matches!(wal.append(&[commit(2, 2)]), Err(Error::Poisoned)));
    drop(wal);
    let (_, recovered) = SharedWal::open(&path).unwrap();
    assert_eq!(recovered.len(), 4);
    assert_eq!(recovered[0].commit, tagged[0]);
    assert_eq!(recovered[1].commit, tagged[1]);
    assert_eq!(recovered[3].commit, commit(2, 2));
}

#[test]
fn v1_inline_pages_reopen_and_checkpoint_as_v2() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let engine = Engine::open(&path).unwrap();
    put(&engine, b"legacy", b"inline");
    drop(engine);
    let mut image = fs::read(&path).unwrap();
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);
    for page in image[..PAGE_SIZE * 2].chunks_exact_mut(PAGE_SIZE) {
        let offset = u16::from_le_bytes(page[40..42].try_into().unwrap()) as usize;
        let format = offset + 12; // cell length, key/value lengths and the four-byte metadata key
        assert_eq!(&page[format..format + 4], &2_u32.to_le_bytes());
        page[format..format + 4].copy_from_slice(&1_u32.to_le_bytes());
        page[32..36].fill(0);
        let checksum = crc.checksum(page);
        page[32..36].copy_from_slice(&checksum.to_le_bytes());
    }
    fs::write(&path, image).unwrap();
    let engine = Engine::open(&path).unwrap();
    assert_eq!(engine.get(b"legacy").unwrap(), Some(b"inline".to_vec()));
    put(&engine, b"v2", &vec![5; 8192]);
    engine.checkpoint().unwrap();
    drop(engine);
    let engine = Engine::open(path).unwrap();
    assert_eq!(engine.get(b"legacy").unwrap(), Some(b"inline".to_vec()));
    assert_eq!(engine.get(b"v2").unwrap(), Some(vec![5; 8192]));
}

#[test]
fn oversized_capacity_and_read_results_cannot_escape_shared_admission() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
    let engine = Engine::open_with_config(
        dir.path().join("data"),
        Config {
            cache_pages: 16,
            dirty_cache_pages: 64,
            memory_budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let payload = vec![5; MAX_VALUE_BYTES];
    put(&engine, b"one", &payload);
    put(&engine, b"two", &payload);
    let pinned = engine.snapshot();
    let mut large = Vec::with_capacity(budget.capacity());
    large.push(7);
    let mut batch = WriteBatch::new();
    batch.put(b"spare-capacity", large);
    assert!(matches!(
        engine.commit(batch, CommitOptions::default()),
        Err(Error::Overloaded)
    ));
    let remaining = budget.capacity() - budget.reserved();
    let hold = budget.reserve(remaining - MAX_VALUE_BYTES - 512).unwrap();
    assert!(matches!(
        pinned.range(None, None, 2),
        Err(Error::Overloaded)
    ));
    assert_eq!(pinned.get(b"one").unwrap(), Some(payload.clone()));
    drop(hold);
    std::thread::scope(|scope| {
        let mut threads = Vec::new();
        for _ in 0..4 {
            threads.push(scope.spawn(|| {
                for _ in 0..10 {
                    assert_eq!(pinned.get(b"one").unwrap().unwrap(), payload);
                }
            }));
        }
        for value in 6..10 {
            put(&engine, b"one", &vec![value; MAX_VALUE_BYTES]);
        }
        for handle in threads.drain(..) {
            handle.join().unwrap();
        }
    });
    assert_eq!(pinned.get(b"one").unwrap(), Some(payload));
    assert!(budget.peak_reserved() <= budget.capacity());
}

#[test]
fn streaming_overflow_preserves_snapshot_and_propagates_sink_errors() {
    use std::io::{self, Write};
    struct Limited(usize);
    impl Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.0 == 0 {
                return Err(io::Error::other("injected sink failure"));
            }
            let n = self.0.min(bytes.len());
            self.0 -= n;
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path().join("stream")).unwrap();
    let value = (0..65_536).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    put(&engine, b"large", &value);
    let snap = engine.snapshot();
    put(&engine, b"large", b"new");
    let mut out = Vec::new();
    assert_eq!(
        snap.copy_value_to(b"large", &mut out).unwrap(),
        Some(value.len())
    );
    assert_eq!(out, value);
    assert!(snap.copy_value_to(b"large", &mut Limited(5000)).is_err());
    assert_eq!(snap.copy_value_to(b"missing", &mut out).unwrap(), None);
    out.clear();
    assert_eq!(
        engine.snapshot().copy_value_to(b"large", &mut out).unwrap(),
        Some(3)
    );
    assert_eq!(out, b"new");
}

#[test]
fn checkpoint_memory_pressure_is_retryable_with_a_pinned_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Arc::new(MemoryBudget::new(512 * 1024));
    let engine = Engine::open_with_config(
        dir.path().join("db"),
        Config {
            cache_pages: 16,
            memory_budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    put(&engine, b"row", b"v1");
    let pinned = engine.snapshot();
    put(&engine, b"row", b"v2");
    let pressure = budget
        .reserve(budget.capacity() - budget.reserved())
        .unwrap();
    assert!(matches!(engine.checkpoint(), Err(Error::Overloaded)));
    drop(pressure);
    engine.checkpoint().unwrap();
    assert_eq!(pinned.get(b"row").unwrap().unwrap(), b"v1");
    put(&engine, b"row", b"v3");
    assert_eq!(engine.get(b"row").unwrap().unwrap(), b"v3");
}
