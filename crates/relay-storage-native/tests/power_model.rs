use std::{
    io,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use relay_storage_native::{
    CheckpointSchedule, CommitOptions, Config, Engine, Error, MemoryBudget, MemoryClass,
    PreparedTransaction, Vfs, WriteBatch,
};

#[test]
fn commit_without_page_images_reserves_wal_staging_through_the_append() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let budget = Arc::new(MemoryBudget::new(16 << 20));
    let engine = Engine::open_with_vfs(
        data,
        wal.clone(),
        Config {
            cache_pages: 32,
            memory_budget: Some(budget.clone()),
            ..Config::default()
        },
    )
    .unwrap();
    let (entered, release) = wal.pause_next_write();
    let sequence = engine.sequence();
    thread::scope(|threads| {
        let commit = threads.spawn(|| {
            let mut batch = WriteBatch::new();
            batch.delete(b"absent".as_slice());
            engine.commit(batch, CommitOptions::default()).unwrap();
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let staging = budget
            .breakdown()
            .classes
            .into_iter()
            .find(|usage| usage.class == MemoryClass::WalStaging)
            .unwrap();
        release.send(()).unwrap();
        commit.join().unwrap();
        assert!(staging.reserved >= 48);
    });
    assert_eq!(engine.working_set().tree_writes.page_images, 0);
    assert_eq!(engine.sequence(), sequence + 1);
}

#[test]
fn coalesced_dirty_images_keep_snapshot_and_replay_acknowledged_values() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let mut schedule = CheckpointSchedule::foreground_aware(1);
    schedule.coalesce_dirty = true;
    let config = Config {
        dirty_cache_pages: 8,
        checkpoint_bytes: u64::MAX,
        checkpoint_transactions: u64::MAX,
        checkpoint_schedule: schedule,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let mutate = |value| {
        let mut batch = WriteBatch::new();
        for key in 0u8..32 {
            batch.put([key], vec![value; 400]);
        }
        engine.commit(batch, CommitOptions::default()).unwrap();
    };
    mutate(1);
    let old = engine.snapshot();
    for value in 2..=10 {
        mutate(value);
    }
    assert_eq!(old.get(&[31]).unwrap(), Some(vec![1; 400]));
    assert_eq!(engine.checkpoint_stats().idle_writeback_pages, 0);
    assert!(engine.checkpoint_stats().pressure_writeback_pages > 0);
    assert!(engine.working_set().tree_writes.local_page_edits > 0);
    drop(old);
    drop(engine);
    data.crash();
    wal.crash();
    let reopened = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(reopened.get(&[31]).unwrap(), Some(vec![10; 400]));
}

#[derive(Default)]
struct Disk {
    state: Mutex<DiskState>,
    trace: Option<(FileKind, Arc<Mutex<Vec<Action>>>)>,
    next_write_gate: Mutex<Option<DiskGate>>,
    next_sync_gate: Mutex<Option<DiskGate>>,
}

type DiskGate = (mpsc::Sender<()>, mpsc::Receiver<()>);

#[derive(Clone, Copy)]
enum FileKind {
    Data,
    Wal,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Action {
    TreeWrite,
    FreeListWrite,
    MetadataWrite,
    DataSync,
    WalReset,
    WalSync,
}

#[derive(Default)]
struct DiskState {
    volatile: Vec<u8>,
    durable: Vec<u8>,
    fail_sync: Option<(usize, bool)>,
}

impl Disk {
    fn pause_next_write(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        Self::pause_next(&self.next_write_gate)
    }

    fn pause_next_sync(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        Self::pause_next(&self.next_sync_gate)
    }

    fn pause_next(slot: &Mutex<Option<DiskGate>>) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (notify, started) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        *slot.lock().unwrap() = Some((notify, resume));
        (started, release)
    }

    fn wait_for_release(slot: &Mutex<Option<DiskGate>>) {
        let gate = slot.lock().unwrap().take();
        if let Some((notify, resume)) = gate {
            notify.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5)).unwrap();
        }
    }

    fn crash(&self) {
        let mut state = self.state.lock().unwrap();
        state.volatile = state.durable.clone();
        state.fail_sync = None;
    }

    fn fail_next_sync(&self, persists: bool) {
        self.fail_sync_after(0, persists);
    }

    fn fail_sync_after(&self, successful_syncs: usize, persists: bool) {
        self.state.lock().unwrap().fail_sync = Some((successful_syncs, persists));
    }
}

impl Vfs for Disk {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let state = self.state.lock().unwrap();
        let bytes = state
            .volatile
            .get(start..start + buffer.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buffer.copy_from_slice(bytes);
        Ok(())
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        Self::wait_for_release(&self.next_write_gate);
        let mut state = self.state.lock().unwrap();
        let start = offset as usize;
        let end = start + buffer.len();
        if state.volatile.len() < end {
            state.volatile.resize(end, 0);
        }
        state.volatile[start..end].copy_from_slice(buffer);
        if let Some((FileKind::Data, trace)) = &self.trace {
            let mut events = trace.lock().unwrap();
            for page in buffer.chunks_exact(relay_storage_native::PAGE_SIZE) {
                events.push(match page[4] {
                    1 => Action::MetadataWrite,
                    2 => Action::FreeListWrite,
                    _ => Action::TreeWrite,
                });
            }
        }
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        Self::wait_for_release(&self.next_sync_gate);
        if let Some((kind, trace)) = &self.trace {
            trace.lock().unwrap().push(match kind {
                FileKind::Data => Action::DataSync,
                FileKind::Wal => Action::WalSync,
            });
        }
        let mut state = self.state.lock().unwrap();
        let fails = match state.fail_sync {
            Some((0, persists)) => {
                state.fail_sync = None;
                Some(persists)
            }
            Some((remaining, persists)) => {
                state.fail_sync = Some((remaining - 1, persists));
                None
            }
            None => None,
        };
        if fails != Some(false) {
            state.durable = state.volatile.clone();
        }
        if fails.is_some() {
            return Err(io::Error::other("simulated ambiguous barrier"));
        }
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.state.lock().unwrap().volatile.len() as u64)
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        if let Some((FileKind::Wal, trace)) = &self.trace
            && length == 0
        {
            trace.lock().unwrap().push(Action::WalReset);
        }
        self.state
            .lock()
            .unwrap()
            .volatile
            .resize(length as usize, 0);
        Ok(())
    }
}

#[test]
fn acknowledged_data_survives_when_unsynchronized_bytes_are_lost() {
    for ambiguous_commit_persists in [false, true] {
        let data = Arc::new(Disk::default());
        let wal = Arc::new(Disk::default());
        let engine = Engine::open_with_vfs(data.clone(), wal.clone(), Config::default()).unwrap();
        let mut first = WriteBatch::new();
        first.put(b"acknowledged", b"first");
        assert_eq!(
            engine
                .commit(first, CommitOptions::default())
                .unwrap()
                .sequence,
            1
        );

        wal.fail_next_sync(ambiguous_commit_persists);
        let mut uncertain = WriteBatch::new();
        uncertain.put(b"uncertain-a", b"both-or-neither");
        uncertain.put(b"uncertain-b", b"both-or-neither");
        assert!(matches!(
            engine.commit(uncertain, CommitOptions::default()),
            Err(Error::Io(_))
        ));
        assert!(engine.get(b"uncertain-a").unwrap().is_none());
        assert!(engine.get(b"uncertain-b").unwrap().is_none());
        drop(engine);

        data.crash();
        wal.crash();
        let recovered =
            Engine::open_with_vfs(data.clone(), wal.clone(), Config::default()).unwrap();
        assert_eq!(
            recovered.get(b"acknowledged").unwrap().as_deref(),
            Some(b"first".as_slice())
        );
        for key in [b"uncertain-a", b"uncertain-b"] {
            assert_eq!(
                recovered.get(key).unwrap().is_some(),
                ambiguous_commit_persists
            );
        }
        drop(recovered);
        data.crash();
        wal.crash();
        let reopened = Engine::open_with_vfs(data, wal, Config::default()).unwrap();
        assert_eq!(
            reopened.sequence(),
            if ambiguous_commit_persists { 2 } else { 1 }
        );
    }
}

#[test]
fn wal_barrier_orders_live_publication_snapshot_pins_and_recovery() {
    const KEYS: [&[u8]; 3] = [b"overwrite", b"delete", b"insert"];
    let before = [Some(vec![1; 24]), Some(vec![2; 5000]), None];
    let after = [Some(vec![3; 5000]), None, Some(vec![4; 24])];
    let verify = |snapshot: &relay_storage_native::Snapshot, sequence: u64, map: &[_; 3]| {
        assert_eq!(snapshot.sequence(), sequence);
        for (key, expected) in KEYS.into_iter().zip(map) {
            assert_eq!(&snapshot.get(key).unwrap(), expected, "key={key:?}");
        }
    };

    for pause_before_write in [true, false] {
        for drop_first_pin_before_publish in [true, false] {
            for ambiguous_sync in [None, Some(false), Some(true)] {
                let data = Arc::new(Disk::default());
                let wal = Arc::new(Disk::default());
                let config = Config {
                    checkpoint_transactions: u64::MAX,
                    checkpoint_bytes: u64::MAX,
                    ..Config::default()
                };
                let engine =
                    Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
                let mut first = WriteBatch::new();
                first.put(KEYS[0], before[0].clone().unwrap());
                first.put(KEYS[1], before[1].clone().unwrap());
                let sequence = engine
                    .commit(first, CommitOptions::default())
                    .unwrap()
                    .sequence;
                let mut first_pin = Some(engine.snapshot());
                if let Some(persists) = ambiguous_sync {
                    wal.fail_next_sync(persists);
                }
                let (entered, release) = if pause_before_write {
                    wal.pause_next_write()
                } else {
                    wal.pause_next_sync()
                };

                let (result, second_pin) = thread::scope(|threads| {
                    let writer = threads.spawn(|| {
                        let mut second = WriteBatch::new();
                        second.put(KEYS[0], after[0].clone().unwrap());
                        second.delete(KEYS[1]);
                        second.put(KEYS[2], after[2].clone().unwrap());
                        engine.commit(second, CommitOptions::default())
                    });
                    entered.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert!(!writer.is_finished());
                    let second_pin = engine.snapshot();
                    verify(&second_pin, sequence, &before);
                    if drop_first_pin_before_publish {
                        drop(first_pin.take());
                    }
                    release.send(()).unwrap();
                    (writer.join().unwrap(), second_pin)
                });

                match ambiguous_sync {
                    None => {
                        assert_eq!(result.unwrap().sequence, sequence + 1);
                        verify(&engine.snapshot(), sequence + 1, &after);
                        engine.checkpoint().unwrap();
                    }
                    Some(_) => {
                        assert!(matches!(result, Err(Error::Io(_))));
                        assert!(engine.requires_recovery());
                        verify(&engine.snapshot(), sequence, &before);
                    }
                }
                verify(&second_pin, sequence, &before);
                if let Some(first_pin) = &first_pin {
                    verify(first_pin, sequence, &before);
                }
                drop((first_pin, second_pin, engine));
                data.crash();
                wal.crash();
                let reopened = Engine::open_with_vfs(data, wal, config).unwrap();
                if ambiguous_sync == Some(false) {
                    verify(&reopened.snapshot(), sequence, &before);
                } else {
                    verify(&reopened.snapshot(), sequence + 1, &after);
                }
            }
        }
    }
}

#[test]
fn crash_at_each_checkpoint_barrier_preserves_acknowledged_state() {
    #[derive(Clone, Copy, Debug)]
    enum Barrier {
        ImagesAndFreeList,
        Metadata,
        TailTruncation,
        WalReset,
    }
    for barrier in [
        Barrier::ImagesAndFreeList,
        Barrier::Metadata,
        Barrier::TailTruncation,
        Barrier::WalReset,
    ] {
        for during_recovery in [false, true] {
            for persists in [false, true] {
                let case = format!("{barrier:?}, recovery={during_recovery}, persists={persists}");
                let data = Arc::new(Disk::default());
                let wal = Arc::new(Disk::default());
                let config = Config {
                    dirty_cache_pages: 64,
                    ..Config::default()
                };
                let open = || Engine::open_with_vfs(data.clone(), wal.clone(), config.clone());
                let engine = open().unwrap();
                for version in 1..=4u8 {
                    let mut batch = WriteBatch::new();
                    for key in 0..32u8 {
                        batch.put([key], vec![version; 400]);
                    }
                    engine.commit(batch, CommitOptions::default()).unwrap();
                    if version == 2 {
                        engine.checkpoint().unwrap(); // Publish a previous, nonempty freelist.
                    }
                }
                assert!(engine.stats().free_pages > 1);
                let arm_fault = || match barrier {
                    Barrier::ImagesAndFreeList => data.fail_next_sync(persists),
                    Barrier::Metadata => data.fail_sync_after(1, persists),
                    Barrier::TailTruncation => {
                        // Model an unreachable partial page beyond the allocator high-water mark.
                        data.write_at(256 * relay_storage_native::PAGE_SIZE as u64, &[0xaa])
                            .unwrap();
                        data.sync_all().unwrap();
                        data.fail_sync_after(2, persists);
                    }
                    Barrier::WalReset => wal.fail_next_sync(persists),
                };
                if during_recovery {
                    // Stop the writer with a complete, uncheckpointed WAL.
                    wal.fail_next_sync(false);
                    let mut unacknowledged = WriteBatch::new();
                    unacknowledged.put(b"uncertain", b"lost");
                    assert!(matches!(
                        engine.commit(unacknowledged, CommitOptions::default()),
                        Err(Error::Io(_))
                    ));
                    drop(engine);
                    data.crash();
                    wal.crash();
                    arm_fault();
                    assert!(matches!(open(), Err(Error::Io(_))), "{case}");
                } else {
                    arm_fault();
                    assert!(matches!(engine.checkpoint(), Err(Error::Io(_))), "{case}");
                    drop(engine);
                }
                data.crash();
                wal.crash();
                let reopened = open().unwrap();
                assert_eq!(
                    data.len().unwrap() % relay_storage_native::PAGE_SIZE as u64,
                    0,
                    "{case}"
                );
                assert_eq!(reopened.sequence(), 4, "{case}");
                assert_eq!(reopened.get(b"uncertain").unwrap(), None, "{case}");
                for key in 0..32u8 {
                    assert_eq!(reopened.get(&[key]).unwrap(), Some(vec![4; 400]), "{case}");
                }
            }
        }
    }
}

#[test]
fn wal_backed_pages_remain_pinned_and_recover_after_interrupted_flush() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let config = Config {
        dirty_cache_pages: 64,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let initialized = data.len().unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"key", vec![1; 8192]);
    engine.commit(batch, CommitOptions::default()).unwrap();
    assert_eq!(data.len().unwrap(), initialized);
    let pinned = engine.snapshot();
    for version in 2..=8 {
        let mut batch = WriteBatch::new();
        batch.put(b"key", vec![version; 8192]);
        engine.commit(batch, CommitOptions::default()).unwrap();
    }
    assert_eq!(pinned.get(b"key").unwrap(), Some(vec![1; 8192]));
    assert_eq!(engine.get(b"key").unwrap(), Some(vec![8; 8192]));
    drop(pinned);
    data.fail_next_sync(false);
    assert!(engine.checkpoint().is_err());
    drop(engine);
    data.crash();
    wal.crash();
    let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(recovered.sequence(), 8);
    assert_eq!(recovered.get(b"key").unwrap(), Some(vec![8; 8192]));
}

#[test]
fn recovery_under_original_budget_streams_a_log_larger_than_that_budget() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let budget = Arc::new(relay_storage_native::MemoryBudget::new(128 * 1024));
    let config = Config {
        memory_budget: Some(budget.clone()),
        cache_pages: 16,
        checkpoint_transactions: 8192,
        ..Default::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    for value in 0..128u8 {
        let mut batch = WriteBatch::new();
        batch.put(b"key", [value]);
        engine.commit(batch, CommitOptions::default()).unwrap();
    }
    assert!(wal.len().unwrap() > 3 * budget.capacity() as u64);
    wal.fail_next_sync(false);
    let mut uncertain = WriteBatch::new();
    uncertain.put(b"key", [255]);
    assert!(engine.commit(uncertain, CommitOptions::default()).is_err());
    drop(engine);
    data.crash();
    wal.crash();
    let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(recovered.sequence(), 128);
    assert_eq!(recovered.get(b"key").unwrap().unwrap(), [127]);
    assert!(budget.peak_reserved() <= budget.capacity());
}

#[test]
fn oversized_recovery_matches_accepted_batches_at_multiple_memory_limits() {
    use std::collections::BTreeMap;

    for (seed, capacity, width) in [
        (0x2a61_u64, 128 * 1024, 1),
        (0x571d, 160 * 1024, 3),
        (0xf0d9, 192 * 1024, 5),
    ] {
        let data = Arc::new(Disk::default());
        let wal = Arc::new(Disk::default());
        let budget = Arc::new(MemoryBudget::new(capacity));
        let config = Config {
            memory_budget: Some(budget.clone()),
            cache_pages: 16,
            checkpoint_bytes: u64::MAX,
            checkpoint_transactions: u64::MAX,
            ..Config::default()
        };
        let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
        let mut model = BTreeMap::new();
        let mut random = seed;
        for round in 0..128u8 {
            let mut batch = WriteBatch::new();
            for index in 0..width {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                let key = vec![(random >> 32) as u8 % 17];
                if index != 0 && random & 7 == 0 {
                    batch.delete(key.clone());
                    model.remove(&key);
                } else {
                    let value = vec![round, random as u8];
                    batch.put(key.clone(), value.clone());
                    model.insert(key, value);
                }
            }
            engine.commit(batch, CommitOptions::default()).unwrap();
        }
        assert!(wal.len().unwrap() > 2 * capacity as u64, "seed {seed}");
        let acknowledged = engine.sequence();
        wal.fail_next_sync(false);
        let mut uncertain = WriteBatch::new();
        uncertain.put(b"unacknowledged".as_slice(), [42]);
        assert!(engine.commit(uncertain, CommitOptions::default()).is_err());
        drop(engine);
        data.crash();
        wal.crash();
        let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
        assert_eq!(recovered.sequence(), acknowledged, "seed {seed}");
        assert_eq!(
            recovered.range(None, None, 32).unwrap(),
            model.into_iter().collect::<Vec<_>>(),
            "seed {seed}",
        );
        assert!(budget.peak_reserved() <= budget.capacity(), "seed {seed}");
    }
}

#[test]
fn checkpoint_covers_data_and_freelist_before_metadata_and_wal_reset() {
    use Action::*;
    for versions in [1, 21] {
        let trace = Arc::new(Mutex::new(Vec::new()));
        let disk = |kind| {
            Arc::new(Disk {
                trace: Some((kind, trace.clone())),
                ..Disk::default()
            })
        };
        let data = disk(FileKind::Data);
        let wal = disk(FileKind::Wal);
        let config = Config {
            dirty_cache_pages: 64,
            ..Default::default()
        };
        let db = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
        let write = |version: u8| {
            let mut batch = WriteBatch::new();
            batch.put(b"pinned", [version]);
            db.commit(batch, CommitOptions::default()).unwrap();
        };
        write(0);
        let pinned = db.snapshot();
        for version in 1..versions {
            write(version);
        }
        let retained = db.stats().snapshot_retained_pages;
        assert_eq!(retained, usize::from(versions - 1));
        let (before_data, before_wal) = db.file_io_stats();
        trace.lock().unwrap().clear();
        db.checkpoint().unwrap();
        let (after_data, after_wal) = db.file_io_stats();
        let mut events = trace.lock().unwrap().clone();
        assert_eq!(events.iter().filter(|&&e| e == MetadataWrite).count(), 2);
        events.dedup(); // Collapse adjacent page writes, preserving cross-file order.
        let mut expected = vec![TreeWrite];
        if retained != 0 {
            expected.push(FreeListWrite);
        }
        expected.extend([DataSync, MetadataWrite, DataSync, WalReset, WalSync]);
        let syncs = (
            after_data.syncs - before_data.syncs,
            after_wal.syncs - before_wal.syncs,
        );
        assert_eq!(
            events, expected,
            "{retained} pinned IDs; observed (data,WAL) syncs {syncs:?}"
        );
        assert_eq!(syncs, (2, 1));
        assert_eq!(db.stats().free_pages, 0);
        assert_eq!(pinned.get(b"pinned").unwrap(), Some(vec![0]));
        drop(pinned);
        assert_eq!(db.stats().free_pages, retained);
        drop(db);
        data.crash();
        wal.crash();
        let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
        assert_eq!(recovered.stats().free_pages, retained);
        assert_eq!(recovered.get(b"pinned").unwrap(), Some(vec![versions - 1]));
    }
}

fn await_checkpoint_work(mut occurred: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(2);
    while !occurred() {
        assert!(Instant::now() < until, "checkpoint work did not arrive");
        thread::yield_now();
    }
}

#[test]
fn pressure_writeback_respects_selected_policy_and_replays() {
    for (last_cached, bounded_count) in [(4_u8, 1_usize), (32, 4)] {
        let dirty_limit = usize::from(last_cached);
        let flushed = if cfg!(feature = "bounded-pressure-writeback") {
            bounded_count
        } else {
            dirty_limit
        };
        let data = Arc::new(Disk::default());
        let wal = Arc::new(Disk::default());
        let config = Config {
            dirty_cache_pages: dirty_limit,
            checkpoint_bytes: u64::MAX,
            checkpoint_transactions: u64::MAX,
            ..Config::default()
        };
        let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
        let write = |value| {
            let mut batch = WriteBatch::new();
            batch.put(b"key", [value]);
            engine.commit(batch, CommitOptions::default()).unwrap();
        };
        write(1);
        let pinned = engine.snapshot();
        for value in 2..=last_cached {
            write(value);
        }
        assert_eq!(engine.working_set().dirty_cache_pages, dirty_limit);
        assert_eq!(engine.checkpoint_stats().pressure_writeback_pages, 0);
        let before = engine.file_io_stats().0;

        let last = last_cached + 1;
        write(last);
        let metrics = engine.checkpoint_stats();
        assert_eq!(metrics.pressure_writeback_pages, flushed as u64);
        assert_eq!(metrics.completed, 0);
        let after = engine.file_io_stats().0;
        assert_eq!(after.syncs, before.syncs);
        assert_eq!(
            after.write_bytes - before.write_bytes,
            (flushed * relay_storage_native::PAGE_SIZE) as u64,
        );
        assert_eq!(
            engine.working_set().dirty_cache_pages,
            dirty_limit + 1 - flushed
        );
        assert_eq!(pinned.get(b"key").unwrap().unwrap(), [1]);
        assert_eq!(engine.get(b"key").unwrap().unwrap(), [last]);
        drop(pinned);

        data.fail_next_sync(false);
        assert!(engine.checkpoint().is_err());
        drop(engine);
        data.crash();
        wal.crash();
        let reopened = Engine::open_with_vfs(data, wal, config).unwrap();
        assert_eq!(reopened.sequence(), u64::from(last));
        assert_eq!(reopened.get(b"key").unwrap().unwrap(), [last]);
    }
}

#[test]
fn idle_writeback_is_bounded_and_acknowledged_values_replay_if_it_is_lost() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let config = Config {
        dirty_cache_pages: 8,
        checkpoint_schedule: CheckpointSchedule {
            idle_writeback_pages: 2,
            ..CheckpointSchedule::default()
        },
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let write = |value| {
        let mut batch = WriteBatch::new();
        batch.put(b"key", [value]);
        engine.commit(batch, CommitOptions::default()).unwrap();
    };
    write(1);
    let pinned = engine.snapshot();
    let initial_vfs = engine.file_io_stats().0;
    for value in 2..=5 {
        write(value);
    }
    await_checkpoint_work(|| engine.checkpoint_stats().idle_writeback_batches == 1);
    let metrics = engine.checkpoint_stats();
    assert_eq!(metrics.idle_writeback_pages, 2);
    assert_eq!(metrics.completed, 0);
    let working = engine.working_set();
    assert_eq!(working.retired_pages, 4);
    assert_eq!(working.dirty_cache_pages, 3);
    assert_eq!(working.checkpoint_frontier, 0);
    assert!(working.local_wal_bytes > 0);
    assert_eq!(engine.file_io_stats().0.syncs, initial_vfs.syncs);
    assert_eq!(
        engine.file_io_stats().0.write_bytes - initial_vfs.write_bytes,
        2 * relay_storage_native::PAGE_SIZE as u64,
    );
    assert_eq!(pinned.get(b"key").unwrap().unwrap(), [1]);
    assert_eq!(engine.get(b"key").unwrap().unwrap(), [5]);
    drop(pinned);

    // Keep WAL durable and discard the unsynchronized incremental data writes.
    data.fail_next_sync(false);
    assert!(engine.checkpoint().is_err());
    drop(engine);
    data.crash();
    wal.crash();
    let reopened = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(reopened.working_set().checkpoint_frontier, 5);
    assert_eq!(reopened.get(b"key").unwrap().unwrap(), [5]);
}

#[test]
fn local_wal_limit_backpressures_before_append_and_checkpoint_allows_retry() {
    let config = Config {
        dirty_cache_pages: 16,
        checkpoint_bytes: u64::MAX,
        checkpoint_transactions: u64::MAX,
        checkpoint_schedule: CheckpointSchedule {
            max_wal_bytes: Some(10_000),
            ..CheckpointSchedule::default()
        },
        ..Config::default()
    };
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let engine = Engine::open_with_vfs(data, wal.clone(), config).unwrap();
    let write = |value| {
        let mut batch = WriteBatch::new();
        batch.put(b"key", [value]);
        engine.commit(batch, CommitOptions::default())
    };
    write(1).unwrap();
    let pinned = engine.snapshot();
    write(2).unwrap();
    let bytes = engine.working_set().local_wal_bytes;
    assert!(bytes < 10_000);
    assert!(matches!(write(3), Err(Error::Overloaded)));
    await_checkpoint_work(|| engine.checkpoint_stats().completed == 1);
    let metrics = engine.checkpoint_stats();
    assert_eq!(metrics.forced, 1);
    assert_eq!(metrics.write_refusals, 1);
    assert_eq!(metrics.wal_reclaimed_bytes, bytes);
    assert_eq!(metrics.checkpoint_pinned_pages, 1);
    assert_eq!(engine.working_set().checkpoint_frontier, 2);
    assert_eq!(wal.len().unwrap(), 0);
    assert_eq!(engine.get(b"key").unwrap().unwrap(), [2]);
    assert_eq!(write(3).unwrap().sequence, 3);
    assert_eq!(pinned.get(b"key").unwrap().unwrap(), [1]);
}

#[test]
fn a_soft_checkpoint_yields_to_queued_work_then_serves_the_frontier() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let disk = |kind| {
        Arc::new(Disk {
            trace: Some((kind, trace.clone())),
            ..Disk::default()
        })
    };
    let data = disk(FileKind::Data);
    let wal = disk(FileKind::Wal);
    let config = Config {
        dirty_cache_pages: 8,
        max_group_entries: 1,
        checkpoint_transactions: 1,
        checkpoint_schedule: CheckpointSchedule {
            max_deferral: Duration::from_millis(5),
            ..CheckpointSchedule::default()
        },
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data, wal, config).unwrap();
    trace.lock().unwrap().clear();
    let requests = (1..=3)
        .map(|version| {
            PreparedTransaction::new(CommitOptions::default(), 2048, move |_| {
                if version == 2 {
                    thread::sleep(Duration::from_millis(10));
                }
                let mut batch = WriteBatch::new();
                batch.put(b"key", [version]);
                Ok(Some(batch))
            })
        })
        .collect();
    for (index, result) in engine
        .commit_prepared_group(requests)
        .into_iter()
        .enumerate()
    {
        assert_eq!(result.unwrap().unwrap().sequence, (index + 1) as u64);
    }
    let events = trace.lock().unwrap();
    assert_eq!(&events[..2], &[Action::WalSync, Action::WalSync]);
    let barrier = events
        .iter()
        .position(|event| *event == Action::DataSync)
        .unwrap();
    assert!(barrier >= 2);
    drop(events);
    let metrics = engine.checkpoint_stats();
    assert!(metrics.deferred_ns >= 5_000_000);
    assert_eq!(metrics.foreground_requests_at_start, 1);
    assert_eq!(engine.get(b"key").unwrap().unwrap(), [3]);
}

#[test]
fn snapshot_release_discards_dirty_images_during_checkpoint_writeback() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let config = Config {
        dirty_cache_pages: 16,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let write = |value| {
        let mut batch = WriteBatch::new();
        batch.put(b"key", [value]);
        engine.commit(batch, CommitOptions::default()).unwrap();
    };
    write(0);
    engine.checkpoint().unwrap();
    write(1);
    let old = engine.snapshot();
    write(2);
    write(3);
    assert_eq!(engine.working_set().dirty_cache_pages, 3);
    assert_eq!(old.get(b"key").unwrap().unwrap(), [1]);

    data.fail_next_sync(false);
    let (started, release) = data.pause_next_write();
    thread::scope(|scope| {
        let checkpoint = scope.spawn(|| engine.checkpoint());
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(old);
        let dirty = engine.working_set().dirty_cache_pages;
        release.send(()).unwrap();
        assert!(checkpoint.join().unwrap().is_err());
        assert_eq!(dirty, 1);
    });
    drop(engine);
    data.crash();
    wal.crash();
    let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(recovered.get(b"key").unwrap().unwrap(), [3]);
}

#[test]
fn rolling_key_windows_reuse_empty_leaf_and_branch_pages() {
    const KEEP: u32 = 128;
    const BATCH: u32 = 16;
    const ROUNDS: u32 = 128;
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let config = Config {
        dirty_cache_pages: 64,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let key = |scope, sequence| format!("{scope}-{sequence:06}").into_bytes();
    let payload = vec![0x12; 512];
    // The middle namespace keeps its own increasing keys below the last one.
    // This also exercises separators around the deleted and surviving leaves.
    let keep = ["a", "middle", "z"];
    let mut plateau = 0;
    for round in 0..ROUNDS {
        let first = round * BATCH;
        let mut batch = WriteBatch::new();
        for scope in keep {
            for sequence in first..first + BATCH {
                batch.put(key(scope, sequence), payload.clone());
                if sequence >= KEEP {
                    batch.delete(key(scope, sequence - KEEP));
                }
            }
        }
        engine.commit(batch, CommitOptions::default()).unwrap();
        if round == 31 {
            engine.checkpoint().unwrap();
            plateau = engine.stats().next_page;
        }
    }
    engine.checkpoint().unwrap();
    assert!(
        engine.stats().next_page <= plateau + 16,
        "retained page pool grew from {plateau} to {} with a constant live set",
        engine.stats().next_page
    );
    drop(engine);
    let reopened = Engine::open_with_vfs(data, wal, config).unwrap();
    let rows = reopened.snapshot().range(None, None, 1000).unwrap();
    let end = ROUNDS * BATCH;
    let expected = keep
        .into_iter()
        .flat_map(|scope| (end - KEEP..end).map(move |sequence| key(scope, sequence)))
        .collect::<Vec<_>>();
    assert_eq!(
        rows.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        expected.iter().collect::<Vec<_>>()
    );
    assert!(rows.into_iter().all(|(_, value)| value == payload));
}

#[test]
fn pruning_an_entire_tree_preserves_pinned_overflow_and_recovers() {
    let data = Arc::new(Disk::default());
    let wal = Arc::new(Disk::default());
    let config = Config {
        dirty_cache_pages: 256,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal.clone(), config.clone()).unwrap();
    let key = |sequence| format!("{sequence:04}-{}", "k".repeat(180)).into_bytes();
    let overflow = vec![0x23; 8192];
    let mut batch = WriteBatch::new();
    for sequence in 0..320 {
        batch.put(key(sequence), vec![0x34; 512]);
    }
    batch.put(key(320), overflow.clone());
    engine.commit(batch, CommitOptions::default()).unwrap();
    let old = engine.snapshot();

    for parity in [0, 1] {
        let mut batch = WriteBatch::new();
        for sequence in (parity..=320).step_by(2) {
            batch.delete(key(sequence));
        }
        engine.commit(batch, CommitOptions::default()).unwrap();
    }
    assert_eq!(engine.stats().root, None);
    engine.checkpoint().unwrap();
    assert_eq!(old.get(&key(320)).unwrap(), Some(overflow));
    assert_eq!(old.range(None, None, 400).unwrap().len(), 321);

    let mut batch = WriteBatch::new();
    batch.put(b"replacement", b"new root");
    engine.commit(batch, CommitOptions::default()).unwrap();
    assert_eq!(old.get(b"replacement").unwrap(), None);
    assert_eq!(engine.get(&key(0)).unwrap(), None);
    drop(old);
    data.fail_next_sync(false);
    drop(engine);
    data.crash();
    wal.crash();

    let recovered = Engine::open_with_vfs(data, wal, config).unwrap();
    assert_eq!(
        recovered.snapshot().range(None, None, 400).unwrap(),
        vec![(b"replacement".to_vec(), b"new root".to_vec())]
    );
}
