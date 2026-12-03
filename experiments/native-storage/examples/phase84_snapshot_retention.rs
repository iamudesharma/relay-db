//! Compare the same overflow overwrite keyspace with and without a pinned snapshot.
use std::{
    path::Path,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use relay_storage_native::{
    CheckpointSchedule, CommitOptions, Config, Error, MemoryBudget, Snapshot, WriteBatch,
    shared_wal::{DomainConfig, SharedDomain},
};
use serde_json::{Value, json};

const KEYS: usize = 128;
const VALUE_BYTES: usize = 16 << 10;
const MAX_PINNED_WRITES: u64 = 1800;
const SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

fn key(id: usize) -> [u8; 4] {
    (id as u32).to_be_bytes()
}

fn value(id: usize, version: u64) -> Vec<u8> {
    let mut state =
        0xdac8_a078_e19a_2055u64 ^ (id as u64).rotate_left(13) ^ version.rotate_left(28);
    let mut output = vec![0; VALUE_BYTES];
    for bytes in output.chunks_exact_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        bytes.copy_from_slice(&state.to_le_bytes());
    }
    output
}

fn verify(
    read: impl Fn(&[u8]) -> relay_storage_native::Result<Option<Vec<u8>>>,
    versions: &[u64; KEYS],
) -> Result<()> {
    for (id, &version) in versions.iter().enumerate() {
        ensure!(
            read(&key(id))?.as_deref() == Some(value(id, version).as_slice()),
            "overflow record {id} did not match version {version}"
        );
    }
    Ok(())
}

#[derive(Default)]
struct Attempts {
    completed: u64,
    refused: u64,
}

struct Probe<'a> {
    root: &'a Path,
    domain: &'a SharedDomain,
    budget: &'a MemoryBudget,
    started: Instant,
    samples: Vec<Value>,
}

impl Probe<'_> {
    fn sample(&mut self, phase: &str, attempts: &Attempts) -> Result<()> {
        let shard = self.domain.shard(1)?;
        let work = shard.working_set();
        let wal = self.domain.stats();
        let budget = self.budget.breakdown();
        let classes: serde_json::Map<String, Value> = budget
            .classes
            .iter()
            .map(|usage| {
                (
                    usage.class.name().to_owned(),
                    json!({
                        "reserved_bytes": usage.reserved,
                        "peak_reserved_bytes": usage.peak_reserved,
                    }),
                )
            })
            .collect();
        self.samples.push(json!({
            "phase": phase,
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
            "completed": attempts.completed,
            "refused": attempts.refused,
            "sequence": work.published_sequence,
            "active_snapshots": work.active_snapshots,
            "page_id_high_water": work.page_id_high_water,
            "retired_pages": work.retired_pages,
            "free_pages": work.free_pages,
            "internal_cache_pages": work.internal_cache_pages,
            "leaf_cache_pages": work.leaf_cache_pages,
            "overflow_cache_pages": work.overflow_cache_pages,
            "dirty_cache_pages": work.dirty_cache_pages,
            "page_image_reuses": work.page_image_reuses,
            "page_payload_reuses": work.page_payload_reuses,
            "allocator_reserved_bytes": work.allocator_reserved_bytes,
            "checkpoint_scratch_bytes": work.checkpoint_scratch_bytes,
            "checkpoint_frontier": work.checkpoint_frontier,
            "checkpoints_completed": shard.checkpoint_stats().completed,
            "local_wal_bytes": work.local_wal_bytes,
            "shared_wal_retained_bytes": wal.retained_bytes,
            "shared_wal_appended_bytes": wal.appended_bytes,
            "shared_wal_segments_rotated": wal.segment_rotations,
            "shared_wal_segments_reclaimed": wal.reclaimed_segments,
            "data_file_bytes": self.root.join("shard-1.data").metadata()?.len(),
            "data_file_write_bytes": shard.file_io_stats().0.write_bytes,
            "native_reserved_bytes": budget.reserved,
            "peak_native_reserved_bytes": budget.peak_reserved,
            "native_reservations_by_class": classes,
        }));
        Ok(())
    }

    fn overwrite_window(
        &mut self,
        seconds: u64,
        rate: u64,
        snapshot: Option<&Snapshot>,
        versions: &mut [u64; KEYS],
    ) -> Result<Value> {
        let phase = if snapshot.is_some() {
            "pinned"
        } else {
            "released"
        };
        let engine = self.domain.shard(1)?;
        let initial_sequence = engine.sequence();
        let mut attempts = Attempts::default();
        self.sample(phase, &attempts)?;
        let start = Instant::now();
        let deadline = start + Duration::from_secs(seconds);
        let mut next_sample = start + SAMPLE_INTERVAL;
        for slot in 0..seconds * rate {
            let scheduled = start + Duration::from_nanos(slot * 1_000_000_000 / rate);
            thread::sleep(scheduled.saturating_duration_since(Instant::now()));
            if Instant::now() >= deadline {
                break;
            }
            let id = slot as usize % KEYS;
            let version = versions[id] + 1;
            let mut batch = WriteBatch::new();
            batch.put(key(id), value(id, version));
            match engine.commit(batch, CommitOptions::default()) {
                Ok(_) => {
                    versions[id] = version;
                    attempts.completed += 1;
                }
                Err(Error::Overloaded) => attempts.refused += 1,
                Err(error) => return Err(error).context("commit during overwrite window"),
            }
            if Instant::now() >= next_sample {
                if let Some(snapshot) = snapshot {
                    ensure!(
                        snapshot.get(&key(id))?.as_deref() == Some(value(id, 0).as_slice()),
                        "pinned overflow record {id} changed"
                    );
                }
                self.sample(phase, &attempts)?;
                next_sample += SAMPLE_INTERVAL;
            }
        }
        thread::sleep(deadline.saturating_duration_since(Instant::now()));
        self.sample(phase, &attempts)?;
        ensure!(
            engine.sequence() == initial_sequence + attempts.completed,
            "acknowledged overwrite count did not match shard sequence"
        );
        Ok(json!({
            "phase": phase,
            "planned": seconds * rate,
            "completed": attempts.completed,
            "refused": attempts.refused,
            "elapsed_ms": start.elapsed().as_millis() as u64,
        }))
    }
}

fn main() -> Result<()> {
    let args = std::env::args()
        .skip(1)
        .map(|arg| arg.parse())
        .collect::<Result<Vec<u64>, _>>()?;
    let (pinned_seconds, released_seconds, rate) = match args.as_slice() {
        [] => (60, 60, 24),
        [pinned, released, rate] => (*pinned, *released, *rate),
        _ => anyhow::bail!(
            "usage: phase84_snapshot_retention [PINNED_SECONDS RELEASED_SECONDS WRITES_PER_SECOND]"
        ),
    };
    ensure!(
        (1..=600).contains(&pinned_seconds)
            && (1..=600).contains(&released_seconds)
            && (1..=64).contains(&rate)
            && pinned_seconds * rate <= MAX_PINNED_WRITES,
        "invalid duration or rate for the pinned-page budget"
    );
    let root = tempfile::tempdir()?;
    let budget = Arc::new(MemoryBudget::new(64 << 20));
    let domain_config = DomainConfig {
        shards: 1,
        group_delay: Duration::ZERO,
        segment_bytes: 4 << 20,
        retained_bytes: 128 << 20,
        compact_wal: true,
        prepare_wal_envelopes: true,
        ..DomainConfig::default()
    };
    let engine_config = Config {
        cache_pages: 256,
        dirty_cache_pages: 256,
        checkpoint_bytes: 8 << 20,
        memory_budget: Some(Arc::clone(&budget)),
        checkpoint_schedule: CheckpointSchedule {
            max_wal_bytes: Some(16 << 20),
            background_sync: true,
            coalesce_dirty: true,
            ..CheckpointSchedule::foreground_aware(0)
        },
        ..Config::default()
    };
    let started = Instant::now();
    let domain = SharedDomain::open(root.path(), domain_config, engine_config.clone())?;
    let engine = domain.shard(1)?;
    for first in (0..KEYS).step_by(16) {
        let mut batch = WriteBatch::new();
        for id in first..(first + 16).min(KEYS) {
            batch.put(key(id), value(id, 0));
        }
        engine.commit(batch, CommitOptions::default())?;
    }
    engine.checkpoint()?;

    let mut versions = [0; KEYS];
    let mut probe = Probe {
        root: root.path(),
        domain: &domain,
        budget: &budget,
        started,
        samples: Vec::new(),
    };
    let snapshot = engine.snapshot();
    let pinned = probe.overwrite_window(pinned_seconds, rate, Some(&snapshot), &mut versions)?;
    verify(|key| snapshot.get(key), &[0; KEYS])?;
    drop(snapshot);
    probe.sample("after_snapshot_release", &Attempts::default())?;
    let released = probe.overwrite_window(released_seconds, rate, None, &mut versions)?;
    verify(|key| engine.get(key), &versions)?;
    let final_sequence = engine.sequence();
    engine.checkpoint()?;
    probe.sample("after_checkpoint", &Attempts::default())?;
    let samples = probe.samples;
    drop(domain);

    let domain = SharedDomain::open(root.path(), domain_config, engine_config)?;
    let engine = domain.shard(1)?;
    ensure!(
        engine.sequence() == final_sequence,
        "reopen sequence mismatch"
    );
    verify(|key| engine.get(key), &versions)?;
    println!(
        "{}",
        json!({
            "type": "snapshot_retention",
            "configuration": {
                "pinned_seconds": pinned_seconds,
                "released_seconds": released_seconds,
                "writes_per_second": rate,
                "keys": KEYS,
                "value_bytes": VALUE_BYTES,
                "data_pattern": "deterministic pseudorandom",
                "clean_pages": 256,
                "dirty_pages": 256,
                "budget_bytes": budget.capacity(),
                "segment_bytes": domain_config.segment_bytes,
                "retained_wal_limit_bytes": domain_config.retained_bytes,
                "checkpoint_bytes": 8 << 20,
                "local_wal_limit_bytes": 16 << 20,
                "compact_wal": domain_config.compact_wal,
            },
            "result": {
                "pinned": pinned,
                "released": released,
                "final_sequence": final_sequence,
                "verified_snapshot_keys": KEYS,
                "verified_reopened_keys": KEYS,
                "samples": samples,
            },
        }),
    );
    Ok(())
}
