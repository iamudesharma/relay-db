use std::{
    io,
    sync::{Arc, Mutex},
};

use relay_storage_native::{CommitOptions, Config, Engine, Error, Vfs, WriteBatch};

#[derive(Default)]
struct Disk(Mutex<DiskState>);

#[derive(Default)]
struct DiskState {
    volatile: Vec<u8>,
    durable: Vec<u8>,
    fail_sync: Option<(usize, bool)>,
}

impl Disk {
    fn crash(&self) {
        let mut state = self.0.lock().unwrap();
        state.volatile = state.durable.clone();
        state.fail_sync = None;
    }

    fn fail_next_sync(&self, persists: bool) {
        self.fail_sync_after(0, persists);
    }

    fn fail_sync_after(&self, successful_syncs: usize, persists: bool) {
        self.0.lock().unwrap().fail_sync = Some((successful_syncs, persists));
    }
}

impl Vfs for Disk {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let state = self.0.lock().unwrap();
        let bytes = state
            .volatile
            .get(start..start + buffer.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buffer.copy_from_slice(bytes);
        Ok(())
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        let mut state = self.0.lock().unwrap();
        let start = offset as usize;
        let end = start + buffer.len();
        if state.volatile.len() < end {
            state.volatile.resize(end, 0);
        }
        state.volatile[start..end].copy_from_slice(buffer);
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        let mut state = self.0.lock().unwrap();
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
        Ok(self.0.lock().unwrap().volatile.len() as u64)
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.0.lock().unwrap().volatile.resize(length as usize, 0);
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
fn crash_at_each_checkpoint_barrier_preserves_acknowledged_state() {
    for stage in 0..4 {
        for persists in [false, true] {
            let data = Arc::new(Disk::default());
            let wal = Arc::new(Disk::default());
            let engine =
                Engine::open_with_vfs(data.clone(), wal.clone(), Config::default()).unwrap();
            for version in 1..=3 {
                let mut batch = WriteBatch::new();
                for key in 0..32u8 {
                    batch.put([key], vec![version; 400]);
                }
                engine.commit(batch, CommitOptions::default()).unwrap();
            }
            assert!(engine.stats().free_pages > 1);
            if stage < 3 {
                data.fail_sync_after(stage, persists);
            } else {
                wal.fail_next_sync(persists);
            }
            assert!(
                matches!(engine.checkpoint(), Err(Error::Io(_))),
                "stage {stage}"
            );
            drop(engine);
            data.crash();
            wal.crash();
            let reopened = Engine::open_with_vfs(data, wal, Config::default()).unwrap();
            assert_eq!(reopened.sequence(), 3, "stage {stage}");
            for key in 0..32u8 {
                assert_eq!(
                    reopened.get(&[key]).unwrap(),
                    Some(vec![3; 400]),
                    "stage {stage}"
                );
            }
        }
    }
}
