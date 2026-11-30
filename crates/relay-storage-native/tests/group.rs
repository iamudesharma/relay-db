use std::sync::{Arc, Barrier};

use relay_storage_native::{CommitOptions, Engine, Priority, WriteBatch};

fn options(tenant: &str) -> CommitOptions {
    CommitOptions::new(Priority::Realtime, tenant)
}

#[test]
fn one_conditional_writer_wins_and_failures_do_not_leak() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(directory.path().join("data.relay")).unwrap());
    let mut batch = WriteBatch::new();
    batch.put(b"guard".to_vec(), b"initial".to_vec());
    engine.commit(batch, options("seed")).unwrap();

    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for thread in 0..8u32 {
        let engine = engine.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let mut batch = WriteBatch::new();
            batch.expect(b"guard".to_vec(), Some(b"initial".to_vec()));
            batch.put(
                format!("winner-{thread}").into_bytes(),
                format!("value-{thread}").into_bytes(),
            );
            batch.put(b"guard".to_vec(), format!("changed-{thread}").into_bytes());
            barrier.wait();
            (
                thread,
                engine.commit(batch, options(&format!("tenant-{thread}"))),
            )
        }));
    }
    let mut winners = Vec::new();
    let mut conflicts = 0;
    for handle in handles {
        let (thread, result) = handle.join().unwrap();
        match result {
            Ok(_) => winners.push(thread),
            Err(relay_storage_native::Error::Conflict) => conflicts += 1,
            Err(error) => panic!("unexpected error: {error}"),
        }
    }
    assert_eq!(winners.len(), 1);
    assert_eq!(conflicts, 7);
    let guard = engine.get(b"guard").unwrap().unwrap();
    assert_eq!(guard, format!("changed-{}", winners[0]).into_bytes());
    for thread in 0..8u32 {
        let key = format!("winner-{thread}");
        assert_eq!(
            engine.get(key.as_bytes()).unwrap().is_some(),
            thread == winners[0]
        );
    }
}

#[test]
fn a_rejected_batch_does_not_abort_its_group() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(directory.path().join("data.relay")).unwrap());
    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for thread in 0..2u32 {
        let engine = engine.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let mut batch = WriteBatch::new();
            batch.put(format!("valid-{thread}").into_bytes(), b"value".to_vec());
            barrier.wait();
            engine.commit(batch, options("valid"))
        }));
    }
    let engine2 = engine.clone();
    let barrier2 = barrier.clone();
    let bad = std::thread::spawn(move || {
        let mut batch = WriteBatch::new();
        batch.put(vec![9u8; 6000], b"value".to_vec());
        barrier2.wait();
        engine2.commit(batch, options("bad"))
    });
    for handle in handles {
        handle.join().unwrap().unwrap();
    }
    assert!(matches!(
        bad.join().unwrap(),
        Err(relay_storage_native::Error::ValueTooLarge)
            | Err(relay_storage_native::Error::KeyTooLarge)
    ));
    for thread in 0..2u32 {
        assert!(
            engine
                .get(format!("valid-{thread}").as_bytes())
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn checkpoint_keeps_an_active_snapshot_readable() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"key".to_vec(), b"one".to_vec());
    engine.commit(batch, options("t")).unwrap();
    let snapshot = engine.snapshot();
    for round in 0..30 {
        let mut batch = WriteBatch::new();
        batch.put(b"key".to_vec(), format!("round-{round}").into_bytes());
        engine.commit(batch, options("t")).unwrap();
        if round % 5 == 0 {
            engine.checkpoint().unwrap();
        }
    }
    assert_eq!(snapshot.get(b"key").unwrap().unwrap(), b"one");
    drop(snapshot);
    engine.checkpoint().unwrap();
    assert_eq!(engine.get(b"key").unwrap().unwrap(), b"round-29".to_vec());
}

#[test]
fn tentative_receipt_is_not_acknowledged_on_an_ambiguous_group_barrier() {
    use relay_storage_native::{FaultVfs, FileVfs, PreparedTransaction, Vfs};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let path = dir.path().join("data-wal");
    let data_file: Arc<dyn Vfs> = Arc::new(FileVfs::open(&data).unwrap());
    let wal = Arc::new(FaultVfs::new(Arc::new(FileVfs::open(&path).unwrap())));
    let engine = Engine::open_with_vfs(data_file, wal.clone(), Default::default()).unwrap();
    wal.fail_syncs_after(wal.syncs());
    let first = PreparedTransaction::new(options("same"), 1024, |view| {
        assert!(view.get(b"receipt")?.is_none());
        let mut batch = WriteBatch::new();
        batch.put(b"receipt", b"committed");
        Ok(Some(batch))
    });
    let retry = PreparedTransaction::new(options("same"), 1024, |view| {
        assert_eq!(
            view.get(b"receipt")?.as_deref(),
            Some(b"committed".as_slice())
        );
        Ok(None)
    });
    let results = engine.commit_prepared_group(vec![first, retry]);
    assert!(results.iter().all(|result| result.is_err()));
    assert!(engine.get(b"receipt").unwrap().is_none());
    drop(engine);
    let restored = Engine::open(data).unwrap();
    assert_eq!(
        restored.get(b"receipt").unwrap().as_deref(),
        Some(b"committed".as_slice())
    );
}
