use std::{
    io::{self, Write},
    path::Path,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use relay_core::{Database, NativeDurability, Options};
use relay_storage_native::shared_wal::{COMMIT_SYNC_BUCKETS_US, SINGLETON_ARRIVAL_BUCKETS_US};
use relay_storage_native::{CheckpointSchedule, FileIoStats, WalCommitStats, WorkingSet};
use serde_json::{Value, json};
use tokio::runtime::Runtime;

macro_rules! fields {
    ($value:ident; $($field:ident),+ $(,)?) => {
        Value::Object([$( (stringify!($field).to_string(), json!($value.$field)) ),+].into_iter().collect())
    };
}

pub fn is_scenario(name: &str) -> bool {
    matches!(
        name,
        "runtime83"
            | "runtime83-fullfsync"
            | "runtime83-grouped"
            | "runtime83-global"
            | "runtime83-checkpoint"
            | "runtime83-overflow"
    )
}

fn setting(name: &str, default: usize) -> Result<usize> {
    match std::env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("invalid {name}")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

pub fn submitters() -> Result<usize> {
    let count = setting("RELAY_BENCH_WRITERS_PER_SHARD", 4)?;
    ensure!((1..=64).contains(&count));
    Ok(count)
}

pub fn configure(opts: &mut Options, shards: usize, scenario: &str) -> Result<()> {
    opts.readers_per_shard = setting("RELAY_BENCH_READERS_PER_SHARD", 1)?;
    opts.sqlite_fullfsync = scenario == "runtime83-fullfsync";
    ensure!(
        opts.native_storage || !matches!(scenario, "runtime83-grouped" | "runtime83-global"),
        "shared durability applies to native shards"
    );
    if opts.native_storage {
        opts.native_compact_events = setting("RELAY_BENCH_COMPACT_EVENTS", 0)? != 0;
        opts.native_shared_wal.prepare_wal_envelopes = setting("PHASE84_PREPARE_WAL", 0)? != 0;
        opts.native_shared_wal.compact_wal = setting("PHASE84_COMPACT_WAL", 0)? != 0;
        opts.native_shared_wal.adaptive_groups = setting("PHASE84_ADAPTIVE_GROUPS", 0)? != 0;
        opts.native_config.cache_pages = setting("RELAY_BENCH_CACHE_PAGES", 4096)?;
        opts.native_config.dirty_cache_pages = setting("RELAY_BENCH_DIRTY_PAGES", 1024)?;
        let segment_mib = setting("RELAY_BENCH_SEGMENT_MIB", 16)?;
        let checkpoint_mib = setting("RELAY_BENCH_CHECKPOINT_MIB", 16)?;
        ensure!((1..=64).contains(&segment_mib) && (1..=96).contains(&checkpoint_mib));
        opts.native_shared_wal.segment_bytes = (segment_mib as u64) << 20;
        opts.native_config.checkpoint_bytes = (checkpoint_mib as u64) << 20;
        if setting("RELAY_BENCH_SCHEDULE", 1)? != 0 {
            opts.native_config.checkpoint_schedule = CheckpointSchedule::foreground_aware(0);
            opts.native_config.checkpoint_schedule.background_sync =
                setting("RELAY_BENCH_BACKGROUND_SYNC", 0)? != 0;
            opts.native_config.checkpoint_schedule.coalesce_dirty =
                setting("PHASE84_COALESCE_DIRTY", 0)? != 0;
            if checkpoint_mib > 48 {
                opts.native_config.checkpoint_schedule.max_wal_bytes =
                    Some(((checkpoint_mib + 16) as u64) << 20);
            }
        }
        if scenario == "runtime83-checkpoint" {
            opts.native_config.checkpoint_transactions = 8;
        }
        opts.native_shared_wal.group_delay =
            Duration::from_micros(setting("RELAY_BENCH_DWELL_US", 0)? as u64);
        if scenario == "runtime83-grouped" {
            let width = setting("RELAY_BENCH_GROUP_WIDTH", 2)?;
            ensure!(matches!(width, 2 | 4 | 8) && shards.is_multiple_of(width));
            opts.native_durability = NativeDurability::Grouped(
                (1..=shards as u32)
                    .collect::<Vec<_>>()
                    .chunks(width)
                    .map(<[u32]>::to_vec)
                    .collect(),
            );
        } else if scenario == "runtime83-global" {
            opts.native_durability = NativeDurability::Global;
        }
    }
    Ok(())
}

pub fn fixture_label(engine: &str, shards: usize, scenario: &str) -> Result<String> {
    let mut opts = Options::new(Path::new("."));
    opts.native_storage = engine == "native";
    configure(&mut opts, shards, scenario)?;
    Ok(format!(
        "phase83-{engine}-{shards}-{scenario}-{}-{}",
        setting("RELAY_BENCH_GROUP_WIDTH", 2)?,
        opts.native_config.cache_pages
    ))
}

fn allocator() -> Value {
    #[cfg(target_os = "macos")]
    {
        #[repr(C)]
        #[derive(Default)]
        struct Stats {
            blocks_in_use: std::ffi::c_uint,
            size_in_use: usize,
            max_size_in_use: usize,
            size_allocated: usize,
        }
        unsafe extern "C" {
            fn malloc_zone_statistics(zone: *mut std::ffi::c_void, statistics: *mut Stats);
        }
        let mut stats = Stats::default();
        // The SDK specifies NULL for aggregate zone statistics. The storage
        // remains live through this C call and uses its exact layout.
        unsafe { malloc_zone_statistics(std::ptr::null_mut(), &mut stats) };
        fields!(stats; blocks_in_use, size_in_use, max_size_in_use, size_allocated)
    }
    #[cfg(not(target_os = "macos"))]
    {
        Value::Null
    }
}

pub fn before_open() -> Value {
    json!({"phase":"before_open","allocator":allocator()})
}

fn io(s: FileIoStats) -> Value {
    fields!(s; reads, writes, resizes, read_bytes, write_bytes, syncs, sync_ns)
}

fn wal(s: WalCommitStats) -> Value {
    let f = s.frames;
    json!({"groups":s.groups,"transactions":s.transactions,"bytes":s.data_bytes,
        "append_ns":s.append_time.as_nanos() as u64, "sync_ns":s.sync_time.as_nanos() as u64,
        "frames":fields!(f; leaf_image_bytes, internal_image_bytes, overflow_image_bytes,
            frame_header_bytes, checksum_bytes, page_id_bytes, commit_body_bytes, retirement_bytes)})
}

fn working_set(s: WorkingSet) -> Value {
    fields!(s; internal_cache_pages, leaf_cache_pages, overflow_cache_pages, other_cache_pages,
        dirty_cache_pages, page_image_reuses, page_payload_reuses, retired_dirty_images,
        retired_pages, free_pages, page_id_high_water, allocator_reserved_bytes,
        checkpoint_scratch_bytes, queued_requests, queued_request_bytes, preparing_request_bytes,
        staged_pages, staged_wal_bytes, active_snapshots, local_wal_bytes, checkpoint_frontier,
        published_sequence)
}

pub async fn sample(db: &Database, native: bool, phase: &str, start: Instant) -> Result<Value> {
    let memory_breakdown = db.native_memory_breakdown().map(|sample| {
        let classes = sample
            .classes
            .into_iter()
            .map(|usage| {
                (
                    usage.class.name().to_string(),
                    json!({"reserved_bytes":usage.reserved,"peak_reserved_bytes":usage.peak_reserved}),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        json!({
            "capacity_bytes":sample.capacity,
            "reserved_bytes":sample.reserved,
            "peak_reserved_bytes":sample.peak_reserved,
            "classes":classes,
        })
    });
    let mut shards = Vec::new();
    if native {
        for id in db.shard_ids() {
            let state = db.native_shard_diagnostics(id).await?;
            let checkpoints = state.checkpoints;
            let tree = state.working_set.tree_writes;
            let execution = state.execution;
            shards.push(json!({
                "shard":id, "working_set":working_set(state.working_set),
                "data":io(state.data), "wal":io(state.wal), "wal_commits":wal(state.wal_commits),
                "document_record_bytes":state.document_bytes,
                "tree_writes": fields!(tree; root_changes, internal_copies, leaf_copies, local_page_edits,
                    leaf_splits, internal_splits, separator_edits, page_images, retired_pages),
                "execution": fields!(execution; prepare_ns, transaction_stage_ns, wal_serialize_ns,
                    publish_ns, ambiguous_groups, preparation_rejections),
                "checkpoints": fields!(checkpoints; completed, failed, backpressured, write_refusals,
                    forced, idle_writeback_batches, idle_writeback_pages, idle_writeback_ns,
                    pressure_writeback_pages, pressure_writeback_internal_pages, pressure_writeback_ns,
                    checkpoint_dirty_pages, checkpoint_dirty_internal_pages, checkpoint_pinned_pages, freelist_pages, wal_reclaimed_bytes,
                    prepare_ns, allocator_lock_ns, data_sync_ns, metadata_sync_ns, wal_reset_ns,
                    total_ns, max_ns, deferred_ns, foreground_requests_at_start)
            }));
        }
    }
    let domains = db
        .native_durability_stats()
        .into_iter()
        .map(|domain| {
            let stats = domain.stats;
            json!({
                "group":domain.group,"shards":domain.shards,
                "checkpoint_frontiers":domain.checkpoint_frontiers,
                "commit_sync_bucket_upper_us":COMMIT_SYNC_BUCKETS_US,
                "singleton_arrival_bucket_upper_us":SINGLETON_ARRIVAL_BUCKETS_US,
                "stats": fields!(stats; barriers, shard_submissions, logical_transactions,
                    queue_to_formation_ns, envelope_prepare_ns, coordinator_busy_ns, coordinator_idle_ns,
                    group_wait_ns, coordinator_release_ns, manifest_persist_ns, preparing_envelopes,
                    singleton_dispatches_observed, singleton_arrival_histogram,
                    adaptive_groups_active, adaptive_group_activations, adaptive_group_waits, adaptive_group_wait_ns,
                    pending_submissions, logical_payload_bytes, compact_submissions,
                    shards_per_barrier, dwell_histogram, dwell_ns, queue_wait_ns, framing_ns, append_ns,
                    sync_ns, commit_sync_histogram, append_calls, appended_bytes, envelope_overhead_bytes, pending_payload_bytes,
                    peak_pending_payload_bytes, append_buffer_bytes, rejected_groups, failed_groups,
                    checkpoint_notices, checkpoint_ns, data_file_syncs, segment_file_syncs,
                    manifest_file_syncs, directory_syncs, retained_bytes, peak_retained_bytes,
                    active_segment, segment_rotations, segment_rotation_ns, reclaimed_segments, recovery_required)
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "phase":phase,"elapsed_ms":start.elapsed().as_millis() as u64,"allocator":allocator(),
        "native_budget_capacity_reserved_peak":db.native_memory_usage(),
        "native_memory_breakdown":memory_breakdown,"shards":shards,"domains":domains
    }))
}

pub fn measure(
    executor: &Runtime,
    db: &Database,
    native: bool,
    start: Instant,
    workload: impl FnOnce() -> Result<Value>,
) -> Result<(Value, Vec<Value>)> {
    let stream =
        std::env::var_os("RELAY_BENCH_STREAM_OBSERVATIONS").is_some_and(|value| value == "1");
    thread::scope(|threads| {
        let (stop, running) = mpsc::channel();
        let sampler = threads.spawn(move || -> Result<Vec<Value>> {
            let mut samples = Vec::new();
            let mut line = Vec::new();
            while running.recv_timeout(Duration::from_secs(5))
                == Err(mpsc::RecvTimeoutError::Timeout)
            {
                let value = executor
                    .block_on(sample(db, native, "measuring", start))
                    .unwrap_or_else(|error| {
                        json!({"phase":"measuring","elapsed_ms":start.elapsed().as_millis() as u64,
                            "observation_error":error.to_string()})
                    });
                if stream {
                    // The runner collects these lines outside the sampled child.
                    line.clear();
                    line.extend_from_slice(b"phase83_sample ");
                    serde_json::to_writer(&mut line, &value)
                        .context("serialize Phase 8.3 benchmark observation")?;
                    line.push(b'\n');
                    io::stderr()
                        .lock()
                        .write_all(&line)
                        .context("emit Phase 8.3 benchmark observation on stderr")?;
                } else {
                    samples.push(value);
                }
            }
            Ok(samples)
        });
        let measured = workload();
        let _ = stop.send(());
        let samples = sampler.join().expect("metrics observer")?;
        Ok((measured?, samples))
    })
}

pub async fn after_drain(db: &Database, native: bool, start: Instant) -> Result<Vec<Value>> {
    let drain = sample(db, native, "drained", start).await?;
    if !native {
        return Ok(vec![drain]);
    }
    for id in db.shard_ids() {
        db.checkpoint_native_shard(id).await?;
    }
    Ok(vec![
        drain,
        sample(db, native, "after_explicit_checkpoint", start).await?,
    ])
}
