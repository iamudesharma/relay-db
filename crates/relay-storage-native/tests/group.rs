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
    let duplicate = PreparedTransaction::new(options("same"), 1024, |view| {
        assert!(view.get(b"receipt")?.is_some());
        Err(relay_storage_native::Error::Conflict)
    });
    let results = engine.commit_prepared_group(vec![first, retry, duplicate]);
    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(relay_storage_native::Error::Io(_))))
    );
    assert!(engine.get(b"receipt").unwrap().is_none());
    drop(engine);
    let restored = Engine::open(data).unwrap();
    assert_eq!(
        restored.get(b"receipt").unwrap().as_deref(),
        Some(b"committed".as_slice())
    );
}

#[test]
fn scheduler_group_can_span_multiple_kernel_barriers_in_request_order() {
    use relay_storage_native::{Config, PreparedTransaction};
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open_with_config(
        dir.path().join("db"),
        Config {
            max_group_entries: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let requests = (0..3)
        .map(|n| {
            PreparedTransaction::new(options("same"), 1024, move |view| {
                assert_eq!(
                    view.get(b"counter")?,
                    if n == 0 { None } else { Some(vec![n - 1]) }
                );
                let mut batch = WriteBatch::new();
                batch.put(b"counter", [n]);
                Ok(Some(batch))
            })
        })
        .collect();
    for (i, result) in engine
        .commit_prepared_group(requests)
        .into_iter()
        .enumerate()
    {
        assert_eq!(result.unwrap().unwrap().sequence, i as u64 + 1);
    }
    assert_eq!(engine.wal_commit_stats().groups, 3);
}

fn set_counter_after(
    options: CommitOptions,
    max_bytes: usize,
    value: u8,
) -> relay_storage_native::PreparedTransaction {
    relay_storage_native::PreparedTransaction::new(options, max_bytes, move |view| {
        let expected = value.checked_sub(1).map(|previous| vec![previous]);
        if view.get(b"approved-counter")? != expected {
            return Err(relay_storage_native::Error::Conflict);
        }
        let mut batch = WriteBatch::new();
        batch.put(b"approved-counter", [value]);
        Ok(Some(batch))
    })
}

#[test]
fn mixed_priority_members_observe_preceding_tenants_across_barriers() {
    use relay_storage_native::{Config, Error};
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open_with_config(
        dir.path().join("ordered"),
        Config {
            max_group_bytes: 2048,
            per_tenant_group: 1,
            max_pending_bytes: 8192,
            ..Default::default()
        },
    )
    .unwrap();
    let members = vec![
        set_counter_after(CommitOptions::new(Priority::Bulk, "a"), 1024, 0),
        // Admission rejection has no ordinal in the accepted sequence.
        set_counter_after(CommitOptions::new(Priority::Voice, "rejected"), 8193, 100),
        set_counter_after(CommitOptions::new(Priority::Voice, "a"), 1024, 1),
        set_counter_after(CommitOptions::new(Priority::Realtime, "b"), 1024, 2),
        set_counter_after(CommitOptions::new(Priority::Voice, "c"), 1024, 3),
    ];
    let mut outcomes = engine.commit_prepared_group(members).into_iter();
    assert_eq!(outcomes.next().unwrap().unwrap().unwrap().sequence, 1);
    assert!(matches!(outcomes.next().unwrap(), Err(Error::Overloaded)));
    for expected in 2..=4 {
        assert_eq!(
            outcomes.next().unwrap().unwrap().unwrap().sequence,
            expected
        );
    }
    assert_eq!(engine.get(b"approved-counter").unwrap(), Some(vec![3]));
    assert_eq!(engine.wal_commit_stats().groups, 3);
}

#[test]
fn same_lane_tenant_quota_never_reorders_an_approved_group() {
    use relay_storage_native::Config;
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open_with_config(
        dir.path().join("ordered"),
        Config {
            per_tenant_group: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let members = ["a", "a", "b"]
        .into_iter()
        .enumerate()
        .map(|(i, tenant)| set_counter_after(options(tenant), 1024, i as u8))
        .collect();
    let outcomes = engine.commit_prepared_group(members);
    let sequences = outcomes
        .into_iter()
        .map(|outcome| outcome.unwrap().unwrap().sequence)
        .collect::<Vec<_>>();
    assert_eq!(sequences, [1, 2, 3]);
    assert_eq!(engine.wal_commit_stats().groups, 2);
}

#[test]
fn ambiguous_split_barrier_keeps_prior_ack_and_stops_later_preparation() {
    use relay_storage_native::{Config, Error, FaultVfs, FileVfs, PreparedTransaction, Vfs};
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ordered");
    let data: Arc<dyn Vfs> = Arc::new(FileVfs::open(&path).unwrap());
    let wal = Arc::new(FaultVfs::new(Arc::new(
        FileVfs::open(&dir.path().join("ordered-wal")).unwrap(),
    )));
    let engine = Engine::open_with_vfs(
        data,
        wal.clone(),
        Config {
            max_group_entries: 1,
            ..Default::default()
        },
    )
    .unwrap();
    wal.fail_syncs_after(wal.syncs() + 1);
    let later_ran = Arc::new(AtomicBool::new(false));
    let observed = later_ran.clone();
    let requests = vec![
        set_counter_after(CommitOptions::new(Priority::Bulk, "first"), 1024, 0),
        set_counter_after(CommitOptions::new(Priority::Voice, "second"), 1024, 1),
        PreparedTransaction::new(options("third"), 1024, move |_| {
            observed.store(true, Ordering::Relaxed);
            Ok(None)
        }),
    ];
    let mut outcomes = engine.commit_prepared_group(requests).into_iter();
    assert_eq!(outcomes.next().unwrap().unwrap().unwrap().sequence, 1);
    assert!(matches!(outcomes.next().unwrap(), Err(Error::Io(_))));
    assert!(matches!(outcomes.next().unwrap(), Err(Error::Poisoned)));
    assert!(!later_ran.load(Ordering::Relaxed));
    assert_eq!(engine.get(b"approved-counter").unwrap(), Some(vec![0]));
    drop(engine);
    // FaultVfs kept the complete unacknowledged second frame on disk.
    let reopened = Engine::open(&path).unwrap();
    assert_eq!(reopened.get(b"approved-counter").unwrap(), Some(vec![1]));
}
