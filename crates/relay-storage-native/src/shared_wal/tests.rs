use super::*;
use crate::{CommitOptions, Config, FaultVfs, FileVfs, PAGE_SIZE, WriteBatch};

fn compact_commit(sequence: u64, fill: u8) -> (PreparedCommit, Vec<u8>) {
    let raw = vec![fill; 4 * PAGE_SIZE];
    let payload = PreparedPayload::new(raw.clone(), true, true, None);
    assert!(payload.is_compact());
    assert!(payload.len() < payload.logical_len() / 2);
    (
        PreparedCommit {
            shard: 1,
            sequence,
            payload,
        },
        raw,
    )
}

#[test]
fn mixed_formats_recover_original_bytes_and_use_physical_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let (mut wal, _) = SharedWal::open_with_vfs(file.clone()).unwrap();
    let full = ShardCommit {
        shard: 1,
        sequence: 1,
        payload: vec![7; 128],
    };
    assert_eq!(wal.append(std::slice::from_ref(&full)).unwrap(), [0]);
    let (compact, expected) = compact_commit(2, 42);
    let offset = HEADER + full.payload.len() as u64;
    let end = offset + HEADER + compact.payload.len() as u64;
    let group = wal
        .append_prepared(&[compact], &mut Vec::new(), GROUP_TARGET_BYTES)
        .unwrap();
    assert_eq!(group.offsets, [offset]);
    assert_eq!(file.len().unwrap(), end);
    let mut magic = [0; 4];
    file.read_at(0, &mut magic).unwrap();
    assert_eq!(&magic, b"RLS1");
    file.read_at(offset, &mut magic).unwrap();
    assert_eq!(&magic, b"RLS2");

    let (_, recovered) = SharedWal::open_with_vfs(file).unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].commit, full);
    assert_eq!(recovered[1].offset, offset);
    assert_eq!(recovered[1].commit.payload, expected);
}

#[test]
fn singleton_and_group_share_frontiers_and_reject_gaps_before_io() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let faults = Arc::new(FaultVfs::new(file.clone()));
    let (mut wal, _) = SharedWal::open_with_vfs(faults.clone()).unwrap();
    let frame = |shard, sequence| ShardCommit {
        shard,
        sequence,
        payload: vec![7; 128],
    };
    wal.append(&[frame(1, 1), frame(2, 1)]).unwrap();
    let before = (wal.offset, faults.writes(), faults.syncs());
    for rejected in [vec![frame(1, 3)], vec![frame(1, 2), frame(1, 4)]] {
        assert!(matches!(
            wal.append(&rejected),
            Err(Error::Corrupt("noncontiguous shared WAL shard sequence"))
        ));
        assert_eq!((wal.offset, faults.writes(), faults.syncs()), before);
    }
    wal.append(&[frame(1, 2)]).unwrap();
    wal.append(&[frame(1, 3), frame(1, 4), frame(2, 2)])
        .unwrap();
    let positions = wal.last.clone();
    drop(wal);
    let (reopened, recovered) = SharedWal::open_with_vfs(file).unwrap();
    assert_eq!(positions, BTreeMap::from([(1, 4), (2, 2)]));
    assert_eq!(reopened.last, positions);
    assert_eq!(recovered.len(), 6);
}

#[test]
fn compact_payload_keeps_actual_capacity_charged_through_append() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let (mut wal, _) = SharedWal::open_with_vfs(file).unwrap();
    let budget = Arc::new(MemoryBudget::new(1 << 20));
    let payload = PreparedPayload::new(vec![0; 4 * PAGE_SIZE], true, true, Some(&budget));
    assert!(payload.is_compact());
    let capacity = payload.capacity();
    assert!(capacity > payload.len());
    assert_eq!(budget.reserved(), capacity);
    let group = [PreparedCommit {
        shard: 1,
        sequence: 1,
        payload,
    }];
    wal.append_prepared(&group, &mut Vec::new(), GROUP_TARGET_BYTES)
        .unwrap();
    assert_eq!(budget.reserved(), capacity);
    drop(group);
    assert_eq!(budget.reserved(), 0);
}

#[test]
fn compact_payload_falls_back_to_full_with_its_original_checksum() {
    let raw = vec![0; 4 * PAGE_SIZE];
    let budget = Arc::new(MemoryBudget::new(4 * PAGE_SIZE));
    let fallback = PreparedPayload::new(raw.clone(), true, true, Some(&budget));
    assert!(!fallback.is_compact());
    assert_eq!(fallback.bytes, raw);
    assert_eq!(fallback.checksum, Some(CRC32C.checksum(&raw)));
    assert_eq!(budget.reserved(), 0);
}

#[test]
fn compact_envelope_torn_tail_is_repaired_only_in_the_active_segment() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let (mut wal, _) = SharedWal::open_with_vfs(file.clone()).unwrap();
    let (first, expected) = compact_commit(1, 23);
    let (second, _) = compact_commit(2, 42);
    let intact = HEADER + first.payload.len() as u64;
    wal.append_prepared(&[first], &mut Vec::new(), GROUP_TARGET_BYTES)
        .unwrap();
    wal.append_prepared(&[second], &mut Vec::new(), GROUP_TARGET_BYTES)
        .unwrap();
    let truncated = file.len().unwrap() - 1;
    file.truncate(truncated).unwrap();
    assert!(matches!(
        SharedWal::recover(file.clone(), 0, BTreeMap::new(), false, None, |_| Ok(())),
        Err(Error::Corrupt("incomplete sealed shared WAL"))
    ));
    assert_eq!(file.len().unwrap(), truncated);
    let (_, recovered) = SharedWal::open_with_vfs(file.clone()).unwrap();
    assert_eq!(file.len().unwrap(), intact);
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].commit.payload, expected);
}

#[test]
fn compact_envelope_failed_barrier_poisoning_and_corrupt_payload_are_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let faults = Arc::new(FaultVfs::new(file.clone()));
    let (mut wal, _) = SharedWal::open_with_vfs(faults.clone()).unwrap();
    wal.append_prepared(
        &[compact_commit(1, 7).0],
        &mut Vec::new(),
        GROUP_TARGET_BYTES,
    )
    .unwrap();
    let committed_offset = wal.offset;
    let (entry, expected) = compact_commit(2, 19);
    faults.fail_syncs_after(faults.syncs());
    assert!(
        wal.append_prepared(&[entry], &mut Vec::new(), GROUP_TARGET_BYTES)
            .is_err()
    );
    assert_eq!(wal.offset, committed_offset);
    assert_eq!(wal.last, BTreeMap::from([(1, 1)]));
    assert!(matches!(
        wal.append_prepared(
            &[compact_commit(3, 42).0],
            &mut Vec::new(),
            GROUP_TARGET_BYTES
        ),
        Err(Error::Poisoned)
    ));
    // A complete stream from the ambiguous barrier may survive and replay.
    let (_, recovered) = SharedWal::open_with_vfs(file.clone()).unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[1].commit.payload, expected);
    let mut byte = [0; 1];
    file.read_at(committed_offset + HEADER + 4, &mut byte)
        .unwrap();
    byte[0] ^= 1;
    file.write_at(committed_offset + HEADER + 4, &byte).unwrap();
    assert!(matches!(
        SharedWal::open_with_vfs(file),
        Err(Error::Corrupt("shared WAL payload checksum mismatch"))
    ));
}

#[test]
fn compact_segment_reclamation_waits_for_every_shard_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DomainConfig {
        shards: 2,
        segment_bytes: PAGE_SIZE as u64,
        compact_wal: true,
        ..DomainConfig::default()
    };
    let engine = Config {
        dirty_cache_pages: 64,
        ..Config::default()
    };
    let domain = SharedDomain::open(dir.path(), config, engine.clone()).unwrap();
    for round in 0..16u8 {
        for shard in [1, 2] {
            let mut batch = WriteBatch::new();
            batch.put([0], vec![round + shard as u8; 4 * PAGE_SIZE]);
            domain
                .shard(shard)
                .unwrap()
                .commit(batch, CommitOptions::default())
                .unwrap();
        }
    }
    let stats = domain.stats();
    assert_eq!(stats.compact_submissions, 32);
    assert!(stats.segment_rotations > 0);
    assert!(stats.appended_bytes < stats.logical_payload_bytes / 4);
    domain.shard(1).unwrap().checkpoint().unwrap();
    assert_eq!(domain.checkpoint_frontiers()[&2], 0);
    assert_eq!(domain.stats().reclaimed_segments, 0);
    domain.shard(2).unwrap().checkpoint().unwrap();
    assert!(domain.stats().reclaimed_segments > 0);
    drop(domain);

    config.compact_wal = false;
    let reopened = SharedDomain::open(dir.path(), config, engine).unwrap();
    for shard in [1, 2] {
        assert_eq!(
            reopened.shard(shard).unwrap().get(&[0]).unwrap(),
            Some(vec![15 + shard as u8; 4 * PAGE_SIZE])
        );
    }
}

#[test]
fn collecting_recovery_caps_total_decoded_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let file = Arc::new(FileVfs::open(&dir.path().join("wal")).unwrap());
    let (mut wal, _) = SharedWal::open_with_vfs(file.clone()).unwrap();
    let mut entry = PreparedCommit {
        shard: 1,
        sequence: 1,
        payload: PreparedPayload::new(vec![0; 13 << 20], true, true, None),
    };
    assert!(entry.payload.is_compact());
    for sequence in 1..=5 {
        entry.sequence = sequence;
        wal.append_prepared(
            std::slice::from_ref(&entry),
            &mut Vec::new(),
            GROUP_TARGET_BYTES,
        )
        .unwrap();
    }
    assert!(file.len().unwrap() < MAX_LOG);
    assert!(matches!(
        SharedWal::open_with_vfs(file),
        Err(Error::Unsupported(
            "decoded shared log exceeds the research size cap"
        ))
    ));
}
