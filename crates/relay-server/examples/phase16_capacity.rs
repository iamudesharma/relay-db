//! Disposable authenticated HTTP target for the 32-tenant capacity diagnostic.
#[cfg(all(feature = "benchmark-native-trace", feature = "native-shared-wal"))]
#[path = "capacity_support/native_trace.rs"]
mod native_trace;

#[path = "capacity_support/monotonic.rs"]
mod benchmark_clock;

use relay_core::{Database, Document, Mutation, Options};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    io::{BufRead, BufWriter, Read, Write},
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;

async fn transport_fixture() -> Result<(), Box<dyn Error>> {
    use axum::{Json, Router, http::StatusCode, routing::post};

    async fn respond(Json(body): Json<Value>) -> Result<Json<Value>, StatusCode> {
        let command = &body["command"];
        let result = match command["op"].as_str() {
            Some("get") => {
                let id = command["id"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
                let index = id
                    .strip_prefix("record-")
                    .and_then(|suffix| suffix.parse::<u32>().ok())
                    .ok_or(StatusCode::BAD_REQUEST)?;
                json!({"id":id,"version":1,"body":{"index":index,"label":index%4,"text":"p".repeat(384)}})
            }
            Some("transact") => json!({"committed":true}),
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        Ok(Json(
            json!({"version":1,"request_id":body["request_id"],"result":result}),
        ))
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let grants = [["transport-control"; 8]; 4];
    println!(
        "{}",
        json!({"port":listener.local_addr()?.port(),"grants":grants})
    );
    axum::serve(listener, Router::new().route("/v1/command", post(respond)))
        .with_graceful_shutdown(async {
            let _ = tokio::task::spawn_blocking(|| std::io::stdin().read(&mut [0])).await;
        })
        .await?;
    println!("{{\"synthetic_responses\":true}}");
    Ok(())
}

fn storage_bytes(directory: &Path) -> std::io::Result<u64> {
    fs::read_dir(directory)?.try_fold(0_u64, |total, entry| {
        let entry = entry?;
        let metadata = entry.metadata()?;
        let bytes = if metadata.is_dir() {
            storage_bytes(&entry.path())?
        } else {
            metadata.len()
        };
        Ok(total.saturating_add(bytes))
    })
}

#[cfg(feature = "native-shared-wal")]
async fn native_resources(database: &Database) -> Result<Value, Box<dyn Error>> {
    let Some((capacity, reserved, peak_reserved)) = database.native_memory_usage() else {
        return Ok(Value::Null);
    };
    let mut shards = Vec::new();
    for id in database.shard_ids() {
        let stats = database.native_shard_diagnostics(id).await?;
        shards.push(json!({
            "id": id,
            "data_vfs_write_bytes": stats.data.write_bytes,
            "data_vfs_read_bytes": stats.data.read_bytes,
            "data_vfs_reads": stats.data.reads,
            "read_payload_reuses": stats.working_set.read_payload_reuses,
            "wal_vfs_write_bytes": stats.wal.write_bytes,
            "checkpoint_completed": stats.checkpoints.completed,
            "checkpoint": {
                "total_ns": stats.checkpoints.total_ns,
                "data_sync_ns": stats.checkpoints.data_sync_ns,
                "metadata_sync_ns": stats.checkpoints.metadata_sync_ns,
                "wal_reset_ns": stats.checkpoints.wal_reset_ns,
                "pressure_writeback_ns": stats.checkpoints.pressure_writeback_ns,
            },
            "execution": {
                "prepare_ns": stats.execution.prepare_ns,
                "stage_ns": stats.execution.transaction_stage_ns,
                "serialize_ns": stats.execution.wal_serialize_ns,
                "publish_ns": stats.execution.publish_ns,
            },
            "checkpoint_frontier": stats.working_set.checkpoint_frontier,
            "published_sequence": stats.working_set.published_sequence,
            "queued_requests": stats.working_set.queued_requests,
            "dirty_cache_pages": stats.working_set.dirty_cache_pages,
            "active_snapshots": stats.working_set.active_snapshots,
            "staged_wal_bytes": stats.working_set.staged_wal_bytes,
        }));
    }
    Ok(
        json!({"capacity":capacity,"reserved":reserved,"peak_reserved":peak_reserved,"shards":shards}),
    )
}

#[cfg(feature = "native-shared-wal")]
fn native_sample(database: &Database) -> Value {
    json!(
        database
            .native_durability_stats()
            .into_iter()
            .map(|domain| {
                let s = domain.stats;
                let group_diagnostics = json!({
                "commit_sync_histogram": s.commit_sync_histogram,
                "dwell_histogram": s.dwell_histogram,
                "singleton_observed": s.singleton_dispatches_observed,
                "singleton_arrival_histogram": s.singleton_arrival_histogram,
                "peak_pending_payload_bytes": s.peak_pending_payload_bytes,
                "append_buffer_bytes": s.append_buffer_bytes,
                "rotations": s.segment_rotations,
                "rotation_ns": s.segment_rotation_ns,
                "manifest_persist_ns": s.manifest_persist_ns,
                "manifest_file_syncs": s.manifest_file_syncs,
                "segment_file_syncs": s.segment_file_syncs,
                "directory_syncs": s.directory_syncs,
                "data_file_syncs": s.data_file_syncs,
                "pending_submissions": s.pending_submissions,
                "pending_payload_bytes": s.pending_payload_bytes,
                "preparing_envelopes": s.preparing_envelopes,
                "adaptive_waits": s.adaptive_group_waits,
                "adaptive_wait_ns": s.adaptive_group_wait_ns,
                "adaptive_active": s.adaptive_groups_active,
                "active_segment": s.active_segment,
                "reclaimed_segments": s.reclaimed_segments,
                });
                json!({"group":domain.group,"shards":domain.shards,"barriers":s.barriers,
            "transactions":s.logical_transactions,"prep_ns":s.envelope_prepare_ns,
            "busy_ns":s.coordinator_busy_ns,"idle_ns":s.coordinator_idle_ns,"queue_ns":s.queue_wait_ns,
            "queue_to_formation_ns":s.queue_to_formation_ns,"group_wait_ns":s.group_wait_ns,
            "dwell_ns":s.dwell_ns,"append_ns":s.append_ns,"sync_ns":s.sync_ns,
            "framing_ns":s.framing_ns,"release_ns":s.coordinator_release_ns,
            "checkpoint_ns":s.checkpoint_ns,"bytes":s.appended_bytes,
            "logical_payload_bytes":s.logical_payload_bytes,"compact_submissions":s.compact_submissions,
            "checkpoint_notices":s.checkpoint_notices,"shards_per_barrier":s.shards_per_barrier,
            "group_diagnostics":group_diagnostics,
            "retained_bytes":s.retained_bytes,"peak_retained_bytes":s.peak_retained_bytes})
            })
            .collect::<Vec<_>>()
    )
}

#[cfg(not(feature = "native-shared-wal"))]
fn native_sample(_: &Database) -> Value {
    json!([])
}

async fn sample_timeline(db: Arc<Database>, file: fs::File) -> std::io::Result<()> {
    let mut output = BufWriter::new(file);
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sample = 0_u64;
    loop {
        interval.tick().await;
        let began = std::time::Instant::now();
        let host_clock = benchmark_clock::sample()?;
        let epoch_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(std::io::Error::other)?
            .as_micros();
        let native = native_sample(&db);
        let writer = db.write_queue_metrics();
        let budget = db.write_budget_metrics();
        #[cfg(feature = "native-shared-wal")]
        let resources = if sample.is_multiple_of(5) {
            tokio::time::timeout(Duration::from_millis(25), native_resources(&db))
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        #[cfg(not(feature = "native-shared-wal"))]
        let resources: Option<Value> = None;
        serde_json::to_writer(
            &mut output,
            &json!({
                "sample": sample, "epoch_us": epoch_us, "sample_us": began.elapsed().as_micros(),
                "active_clock": benchmark_clock::CLOCK_NAME,
                "active_ns": host_clock.as_ref().map(|clock| clock.active_ns),
                "continuous_ns": host_clock.as_ref().map(|clock| clock.continuous_ns),
                "clock_bracket_ns": host_clock.as_ref().map(|clock| clock.clock_bracket_ns),
                "native": native, "writer": writer, "write_budget": budget, "native_resources": resources,
            }),
        )?;
        writeln!(output)?;
        output.flush()?;
        sample += 1;
    }
}

#[derive(serde::Deserialize)]
struct RecoveryCheck {
    shard_slot: usize,
    tenant_slot: usize,
    idempotency_key: String,
    mutations: Vec<Mutation>,
}

async fn recovery_check(
    db: Database,
    options: Options,
    grants: &[Vec<String>; 4],
    checks: Vec<RecoveryCheck>,
) -> Result<usize, Box<dyn Error>> {
    if checks.len() > 32 {
        return Err("too many recovery check requests".into());
    }
    let mut before = Vec::new();
    for check in &checks {
        let key = grants
            .get(check.shard_slot)
            .and_then(|shard| shard.get(check.tenant_slot))
            .ok_or("unexpected recovery scope")?;
        if !matches!(check.mutations.len(), 1 | 32) {
            return Err("unexpected recovery transaction size".into());
        }
        let tenant = db.authenticate(key).await?;
        let mut rows = Vec::new();
        for mutation in &check.mutations {
            let Mutation::Upsert {
                collection,
                document,
            } = mutation
            else {
                return Err("unexpected recovery mutation".into());
            };
            rows.push(
                tenant
                    .get_versioned(collection.clone(), document.id.clone())
                    .await?
                    .ok_or("sampled acknowledged row missing before reopen")?,
            );
        }
        before.push((key, rows, tenant.event_head().await?));
    }
    db.close().await?;
    let db = Database::open(options).await?;
    let count = checks.len();
    for (check, (key, before, cursor)) in checks.into_iter().zip(before) {
        let tenant = db.authenticate(key).await?;
        if tenant.event_head().await? != cursor {
            return Err("event head changed on reopen".into());
        }
        for expected in before {
            let actual = tenant
                .get_versioned("notes".into(), expected.document.id.clone())
                .await?;
            if serde_json::to_value(actual)? != serde_json::to_value(Some(expected))? {
                return Err("sampled versioned row changed on reopen".into());
            }
        }
        let receipt = tenant
            .transact_idempotent(check.idempotency_key, check.mutations)
            .await?;
        if !receipt.committed || tenant.event_head().await? != cursor {
            return Err("acknowledged receipt replay appended an event".into());
        }
    }
    db.close().await?;
    Ok(count)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite, native or transport")?;
    let rate: u32 = args.next().ok_or("expected per-tenant rate")?.parse()?;
    if args.next().is_some() || (rate != 0 && !(100..=2000).contains(&rate)) {
        return Err("invalid capacity fixture configuration".into());
    }
    let wal_stall_trace = std::env::var_os("RELAYDB_CAPACITY_NATIVE_WAL_STALLS").is_some();
    if wal_stall_trace
        && (backend != "native"
            || !cfg!(all(
                feature = "benchmark-native-trace",
                feature = "native-shared-wal"
            ))
            || std::env::var_os("RELAYDB_CAPACITY_NATIVE_TRACE").is_none())
    {
        return Err("WAL stall tracing requires a trace-enabled Native fixture and output".into());
    }
    if backend == "transport" {
        return transport_fixture().await;
    }
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    let shards = std::env::var("RELAYDB_CAPACITY_SHARDS")
        .unwrap_or_else(|_| "4".into())
        .parse::<u32>()?;
    if !matches!(shards, 1 | 4) {
        return Err("capacity control needs one or four shards".into());
    }
    options.initial_shards = shards;
    let verify_reopen = std::env::var_os("RELAYDB_CAPACITY_VERIFY_REOPEN").is_some();
    match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => (),
        #[cfg(all(
            feature = "native-shared-wal",
            feature = "sqlite-backend",
            target_os = "macos"
        ))]
        "sqlite-device" => options.sqlite_fullfsync = true,
        #[cfg(feature = "native-shared-wal")]
        "native" => {
            options.native_storage = true;
            options.native_early_document_encoding =
                std::env::var_os("RELAYDB_CAPACITY_EARLY_DOCUMENT_ENCODING").is_some();
            options.native_durability = relay_core::NativeDurability::Global;
            options.native_shared_wal.adaptive_groups =
                std::env::var_os("RELAYDB_CAPACITY_ADAPTIVE_GROUPS").is_some();
            if let Ok(delay) = std::env::var("RELAYDB_CAPACITY_GROUP_US") {
                options.native_shared_wal.group_delay =
                    std::time::Duration::from_micros(delay.parse()?);
            }
            if std::env::var_os("RELAYDB_CAPACITY_COMPACT").is_some() {
                options.native_shared_wal.compact_wal = true;
                options.native_shared_wal.prepare_wal_envelopes = true;
            }
            if let Ok(mode) = std::env::var("RELAYDB_CAPACITY_WAL_MODE") {
                (
                    options.native_shared_wal.compact_wal,
                    options.native_shared_wal.prepare_wal_envelopes,
                ) = match mode.as_str() {
                    "default" => (false, false),
                    "compact" => (true, false),
                    "prepared" => (false, true),
                    "both" => (true, true),
                    _ => return Err("invalid WAL experiment mode".into()),
                };
            }
        }
        _ => return Err("backend unsupported".into()),
    }
    let db = Arc::new(Database::open(options.clone()).await?);
    let mut grants = [const { Vec::new() }; 4];
    let single_organization = std::env::var_os("RELAYDB_CAPACITY_SINGLE_ORGANIZATION").is_some();
    if single_organization {
        db.provision_tenant("fixture-org".into()).await?;
    }
    for i in 0..32 {
        let (shard, key) = if single_organization {
            db.provision_partition(
                "fixture-org".into(),
                format!("user-space-{i:02}"),
                format!("user-{i:02}"),
            )
            .await?
        } else {
            db.provision_tenant(format!("fixture-{i:02}")).await?
        };
        let tenant = db.authenticate(&key).await?;
        for first in (0..1024).step_by(32) {
            tenant
                .transact(
                    (first..first + 32)
                        .map(|index| Mutation::Insert {
                            collection: "notes".into(),
                            document: Document {
                                id: format!("record-{index:04}"),
                                body: json!({"index":index,"label":index%4,"text":"p".repeat(384)}),
                            },
                        })
                        .collect(),
                )
                .await?;
        }
        let slot = if shards == 1 {
            i / 8
        } else {
            shard as usize - 1
        };
        grants[slot].push(key);
    }
    if grants.iter().any(|shard| shard.len() != 8) {
        return Err("fixture requires eight tenants per shard".into());
    }
    #[cfg(all(feature = "benchmark-native-trace", feature = "native-shared-wal"))]
    let trace_file = std::env::var_os("RELAYDB_CAPACITY_NATIVE_TRACE")
        .map(|path| fs::File::create_new(path).map(BufWriter::new))
        .transpose()?;
    #[cfg(all(feature = "benchmark-native-trace", feature = "native-shared-wal"))]
    if trace_file.is_some() {
        if wal_stall_trace {
            relay_core::native_benchmark_trace::enable_wal_stalls();
        } else {
            relay_core::native_benchmark_trace::enable();
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    #[cfg(feature = "native-shared-wal")]
    let resources_before = native_resources(&db).await?;
    #[cfg(not(feature = "native-shared-wal"))]
    let resources_before = Value::Null;
    let clock_anchor = benchmark_clock::CLOCK_NAME
        .map(|_| benchmark_clock::ClockAnchor::capture())
        .transpose()?;
    #[cfg(feature = "benchmark-native-trace")]
    let http_origin_active_ns =
        clock_anchor.and_then(|clock| clock.active_ns_at(relay_server::benchmark_timing_origin()));
    #[cfg(not(feature = "benchmark-native-trace"))]
    let http_origin_active_ns = None::<u64>;
    println!(
        "{}",
        json!({"port":listener.local_addr()?.port(), "grants":grants,
        "organization_count":if single_organization {1} else {32},
        "user_partition_count":grants.iter().map(Vec::len).sum::<usize>(),
        "active_clock":benchmark_clock::CLOCK_NAME,
        "clock_anchor_bracket_ns":clock_anchor.map(|clock| clock.bracket_ns),
        "http_origin_active_ns":http_origin_active_ns,"wal_stall_trace":wal_stall_trace,
        "native_before":native_sample(&db),"writer_before":db.write_queue_metrics(),
        "storage_bytes_before":storage_bytes(root.path())?,"native_resources_before":resources_before})
    );
    let timeline = std::env::var_os("RELAYDB_CAPACITY_TIMELINE")
        .map(|path| {
            fs::File::create_new(path).map(|file| tokio::spawn(sample_timeline(db.clone(), file)))
        })
        .transpose()?;
    let (control, recovery) = tokio::sync::oneshot::channel();
    let stop = tokio::task::spawn_blocking(move || {
        if verify_reopen {
            let mut bytes = Vec::new();
            let result = std::io::stdin()
                .lock()
                .take(2 << 20)
                .read_until(b'\n', &mut bytes);
            let _ = control.send(result.map(|_| bytes));
        } else {
            let _ = std::io::stdin().read(&mut [0]);
        }
    });
    relay_server::serve_capacity_fixture(listener, db.clone(), 128, rate, async {
        let _ = stop.await;
    })
    .await?;
    if let Some(timeline) = timeline {
        timeline.abort();
        match timeline.await {
            Ok(result) => result?,
            Err(error) if !error.is_cancelled() => return Err(error.into()),
            Err(_) => {}
        }
    }
    let mut final_stats = json!({"native_after":native_sample(&db),"writer_after":db.write_queue_metrics(),
        "write_budget_after":db.write_budget_metrics(),"storage_bytes_after":storage_bytes(root.path())?});
    #[cfg(feature = "native-shared-wal")]
    {
        final_stats["native_resources_after"] = native_resources(&db).await?;
    }
    let db = Arc::into_inner(db).ok_or("server still holds fixture state")?;
    if verify_reopen {
        let checks: Vec<RecoveryCheck> = serde_json::from_slice(&recovery.await??)?;
        final_stats["reopened_receipts"] =
            json!(recovery_check(db, options, &grants, checks).await?);
    } else {
        db.close().await?;
    }
    #[cfg(all(feature = "benchmark-native-trace", feature = "native-shared-wal"))]
    if let Some(trace_file) = trace_file {
        let anchor = clock_anchor.ok_or("native trace requires the benchmark clock")?;
        native_trace::write_trace(
            trace_file,
            relay_core::native_benchmark_trace::take(),
            |at| anchor.active_ns_at(at),
        )?;
    }
    println!("{final_stats}");
    Ok(())
}
