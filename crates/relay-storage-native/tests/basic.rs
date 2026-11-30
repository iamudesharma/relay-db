use relay_storage_native::{CommitOptions, Config, Engine, Priority, WriteBatch};

fn options(tenant: &str) -> CommitOptions {
    CommitOptions::new(Priority::Realtime, tenant)
}

fn commit(engine: &Engine, batch: WriteBatch) -> u64 {
    engine.commit(batch, options("test")).unwrap().sequence
}

#[test]
fn put_get_delete_and_range() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut batch = WriteBatch::new();
    for index in 0..100u32 {
        batch.put(format!("k{index:03}").into_bytes(), vec![index as u8; 16]);
    }
    commit(&engine, batch);
    assert_eq!(engine.get(b"k000").unwrap().unwrap(), vec![0u8; 16]);
    assert_eq!(engine.get(b"k099").unwrap().unwrap(), vec![99u8; 16]);
    assert!(engine.get(b"missing").unwrap().is_none());

    let page = engine.range(Some(b"k010"), Some(b"k015"), 100).unwrap();
    assert_eq!(page.len(), 5);
    assert_eq!(page[0].0, b"k010");
    assert_eq!(page[4].0, b"k014");

    let limited = engine.range(None, None, 7).unwrap();
    assert_eq!(limited.len(), 7);
    assert_eq!(limited[0].0, b"k000");

    let mut batch = WriteBatch::new();
    batch.delete(b"k050".to_vec());
    batch.put(b"k050".to_vec(), b"replacement".to_vec());
    batch.delete(b"k001".to_vec());
    commit(&engine, batch);
    assert_eq!(engine.get(b"k050").unwrap().unwrap(), b"replacement");
    assert!(engine.get(b"k001").unwrap().is_none());
    let after = engine.range(Some(b"k000"), Some(b"k003"), 10).unwrap();
    assert_eq!(
        after
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect::<Vec<_>>(),
        [b"k000".as_slice(), b"k002".as_slice()]
    );
}

#[test]
fn snapshots_are_stable_across_commits() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"key".to_vec(), b"one".to_vec());
    commit(&engine, batch);
    let snapshot = engine.snapshot();
    let mut batch = WriteBatch::new();
    batch.put(b"key".to_vec(), b"two".to_vec());
    batch.put(b"new".to_vec(), b"value".to_vec());
    commit(&engine, batch);
    assert_eq!(snapshot.get(b"key").unwrap().unwrap(), b"one");
    assert!(snapshot.get(b"new").unwrap().is_none());
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"two");
    assert_eq!(engine.get(b"new").unwrap().unwrap(), b"value");
    drop(snapshot);
}

#[test]
fn reopen_preserves_data_and_sequence() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.relay");
    let sequence;
    {
        let engine = Engine::open(&path).unwrap();
        let mut batch = WriteBatch::new();
        for index in 0..1000u32 {
            batch.put(
                format!("key-{index}").into_bytes(),
                format!("value-{index}").into_bytes(),
            );
        }
        sequence = commit(&engine, batch);
    }
    let engine = Engine::open(&path).unwrap();
    assert_eq!(engine.sequence(), sequence);
    for index in [0u32, 1, 511, 999] {
        assert_eq!(
            engine
                .get(format!("key-{index}").as_bytes())
                .unwrap()
                .unwrap(),
            format!("value-{index}").into_bytes()
        );
    }
    assert_eq!(engine.range(None, None, 2000).unwrap().len(), 1000);
}

#[test]
fn group_commit_acknowledges_independent_transactions() {
    let directory = tempfile::tempdir().unwrap();
    let engine = std::sync::Arc::new(Engine::open(directory.path().join("data.relay")).unwrap());
    let mut handles = Vec::new();
    for thread in 0..8u32 {
        let engine = engine.clone();
        handles.push(std::thread::spawn(move || {
            let mut sequences = Vec::new();
            for index in 0..128u32 {
                let mut batch = WriteBatch::new();
                batch.put(
                    format!("t{thread}-{index:04}").into_bytes(),
                    format!("value-{index}").into_bytes(),
                );
                let request = if index % 8 == 0 {
                    CommitOptions::new(Priority::Voice, format!("tenant-{thread}"))
                } else if index % 2 == 0 {
                    CommitOptions::new(Priority::Realtime, format!("tenant-{thread}"))
                } else {
                    CommitOptions::new(Priority::Bulk, format!("tenant-{thread}"))
                };
                sequences.push(engine.commit(batch, request).unwrap().sequence);
            }
            sequences
        }));
    }
    let mut all = Vec::new();
    for handle in handles {
        all.extend(handle.join().unwrap());
    }
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), 8 * 128);
    assert!(all.windows(2).all(|pair| pair[0] < pair[1]));
    for thread in 0..8u32 {
        for index in 0..128u32 {
            assert_eq!(
                engine
                    .get(format!("t{thread}-{index:04}").as_bytes())
                    .unwrap()
                    .unwrap(),
                format!("value-{index}").into_bytes()
            );
        }
    }
}

#[test]
fn empty_and_large_keys_are_rejected_without_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    commit(&engine, WriteBatch::new());
    let mut batch = WriteBatch::new();
    batch.put(vec![7u8; 5000], b"value".to_vec());
    assert!(engine.commit(batch, options("test")).is_err());
    assert!(engine.get(b"anything").unwrap().is_none());
    let mut batch = WriteBatch::new();
    batch.put(b"ok".to_vec(), b"value".to_vec());
    commit(&engine, batch);
    assert_eq!(engine.get(b"ok").unwrap().unwrap(), b"value");
}

#[test]
fn cache_and_config_are_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config {
        cache_pages: 16,
        max_group_entries: 8,
        ..Config::default()
    };
    let engine = Engine::open_with_config(directory.path().join("data.relay"), config).unwrap();
    let mut batch = WriteBatch::new();
    for index in 0..5000u32 {
        batch.put(format!("key-{index}").into_bytes(), b"x".to_vec());
    }
    commit(&engine, batch);
    for index in 0..5000u32 {
        assert!(
            engine
                .get(format!("key-{index}").as_bytes())
                .unwrap()
                .is_some()
        );
    }
    // Replace a slice of the tree so copy-on-write retires old pages.
    let mut batch = WriteBatch::new();
    for index in 0..1000u32 {
        batch.put(format!("key-{index}").into_bytes(), b"updated".to_vec());
    }
    commit(&engine, batch);
    engine.checkpoint().unwrap();
    assert!(engine.stats().free_pages > 0);
}

#[test]
fn binary_prefix_scans_cover_empty_and_unbounded_prefixes() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut batch = WriteBatch::new();
    for key in [
        b"a".as_slice(),
        b"a\xff",
        b"a\xff\xff",
        b"b",
        b"\xff",
        b"\xff\xff",
    ] {
        batch.put(key, key);
    }
    engine.commit(batch, CommitOptions::default()).unwrap();
    let keys = |prefix: &[u8], limit| {
        engine
            .scan_prefix(prefix, limit)
            .unwrap()
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        keys(b"a\xff", 4),
        [b"a\xff".to_vec(), b"a\xff\xff".to_vec()]
    );
    assert_eq!(keys(b"\xff", 4), [b"\xff".to_vec(), b"\xff\xff".to_vec()]);
    assert_eq!(keys(b"", 1), [b"a".to_vec()]);
    assert!(keys(b"b", 0).is_empty());
}
