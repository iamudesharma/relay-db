use relay_core::native_benchmark_trace::{
    COMMIT_STAGE_THRESHOLD, COMMIT_WALL_THRESHOLD, CheckpointDetail, PageWriteback, Record, Trace,
    TraceMode, WAL_SAMPLE_STRIDE, WAL_STALL_THRESHOLD,
};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    time::{Duration, Instant},
};

pub(super) fn write_trace(
    mut output: impl Write,
    trace: Trace,
    active_at: impl Fn(Instant) -> Option<u64>,
) -> io::Result<()> {
    let encode = |instant| active_at(instant).ok_or_else(|| io::Error::other("trace clock range"));
    let ns = |duration: Duration| duration.as_nanos();
    let page_writeback = |phase: &PageWriteback| -> io::Result<Value> {
        Ok(json!({
            "started_ns":phase.started.map(encode).transpose()?, "elapsed_ns":ns(phase.elapsed),
            "pages":phase.pages, "positioned_writes":phase.positioned_writes,
            "positioned_write_ns":ns(phase.positioned_write),
            "max_positioned_write_ns":ns(phase.max_positioned_write),
            "cache_lock_wait_ns":ns(phase.cache_lock_wait),
            "cache_lock_held_ns":ns(phase.cache_lock_held),
            "write_turns":phase.write_turns,
            "write_turn_wait_ns":ns(phase.write_turn_wait),
            "max_write_turn_ns":ns(phase.max_write_turn),
        }))
    };
    let checkpoint_detail = |detail: &CheckpointDetail| -> io::Result<Value> {
        Ok(json!({
            "sequence":detail.sequence,
            "preparation_started_ns":detail.preparation_started.map(encode).transpose()?,
            "preparation_finished_ns":detail.preparation_finished.map(encode).transpose()?,
            "release_ns":ns(detail.release),
            "dirty_flush":page_writeback(&detail.dirty_flush)?,
            "allocator_ns":ns(detail.allocator),
            "freelist_ns":ns(detail.freelist),
            "worker_started_ns":detail.worker_started.map(encode).transpose()?,
            "worker_finished_ns":detail.worker_finished.map(encode).transpose()?,
            "data_sync_started_ns":detail.data_sync_started.map(encode).transpose()?,
            "metadata_write_started_ns":detail.metadata_write_started.map(encode).transpose()?,
            "metadata_write_ns":ns(detail.metadata_write),
            "metadata_sync_started_ns":detail.metadata_sync_started.map(encode).transpose()?,
            "completion_started_ns":detail.completion_started.map(encode).transpose()?,
            "publication_started_ns":detail.publication_started.map(encode).transpose()?,
            "publication_finished_ns":detail.publication_finished.map(encode).transpose()?,
        }))
    };
    let sparse = trace.mode == TraceMode::WalStalls;
    for event in trace.records {
        let row = match event {
            Record::Commit(row) => json!({
                "kind":"commit", "shard":row.shard, "transactions":row.transactions,
                "first_sequence":row.first_sequence, "queued_ns":encode(row.first_queued)?,
                "started_ns":encode(row.started)?, "wal_started_ns":encode(row.wal_started)?,
                "wal_finished_ns":encode(row.wal_finished)?, "finished_ns":encode(row.finished)?,
                "prepare_ns":ns(row.prepare), "stage_ns":ns(row.stage),
                "serialize_ns":ns(row.serialize), "checkpoint_wait_ns":ns(row.checkpoint_wait),
                "writeback_ns":ns(row.writeback), "publish_ns":ns(row.publish),
                "writeback_detail":{
                    "started_ns":encode(row.writeback_detail.started)?,
                    "dirty_limit":row.writeback_detail.dirty_limit,
                    "dirty_before":row.writeback_detail.dirty_before,
                    "dirty_needed":row.writeback_detail.dirty_needed,
                    "flush_limit":row.writeback_detail.flush_limit,
                    "staged_pages":row.writeback_detail.staged_pages,
                    "cache_probe_ns":ns(row.writeback_detail.cache_probe),
                    "dirty_flush":page_writeback(&row.writeback_detail.dirty_flush)?,
                    "staged_write":page_writeback(&row.writeback_detail.staged_write)?,
                },
            }),
            Record::Maintenance(row) => json!({
                "kind":"maintenance", "operation":row.kind, "shard":row.shard,
                "started_ns":encode(row.started)?, "finished_ns":encode(row.finished)?,
                "forced":row.forced, "succeeded":row.succeeded, "data_sync_ns":ns(row.data_sync),
                "metadata_sync_ns":ns(row.metadata_sync), "wal_reset_ns":ns(row.wal_reset),
                "checkpoint_detail":row.checkpoint_detail.as_ref().map(checkpoint_detail).transpose()?,
            }),
            Record::Wal(row) => {
                let members: Vec<Value> = row
                    .members
                    .iter()
                    .map(|member| {
                        Ok::<_, io::Error>(json!({
                            "shard":member.shard, "transactions":member.transactions,
                            "queued_ns":encode(member.queued)?, "prepare_ns":ns(member.prepare),
                        }))
                    })
                    .collect::<Result<_, _>>()?;
                let mut event = json!({
                    "kind":"wal", "members":members, "received_ns":encode(row.received)?,
                    "formed_ns":encode(row.formed)?, "framing_started_ns":encode(row.framing_started)?,
                    "append_started_ns":encode(row.append_started)?, "sync_started_ns":encode(row.sync_started)?,
                    "sync_finished_ns":encode(row.sync_finished)?, "finished_ns":encode(row.finished)?,
                    "bytes":row.bytes, "rotation_ns":ns(row.rotation), "reclaim_ns":ns(row.reclaim),
                });
                if sparse {
                    event["barrier_number"] = json!(row.barrier_number);
                }
                event
            }
            Record::WalSuccessor(row) => json!({
                "kind":"wal_successor", "segment":row.segment, "started_ns":encode(row.started)?,
                "finished_ns":encode(row.finished)?, "succeeded":row.succeeded,
            }),
        };
        serde_json::to_writer(&mut output, &row)?;
        writeln!(output)?;
    }
    let mut end = json!({"kind":"end", "dropped":trace.dropped});
    if sparse {
        end["mode"] = json!("wal_stalls");
        end["filtered_wal"] = json!(trace.filtered_wal);
        end["wal_stall_threshold_ns"] = json!(ns(WAL_STALL_THRESHOLD));
        end["wal_sample_stride"] = json!(WAL_SAMPLE_STRIDE);
        end["wal_coordinator_maintenance"] = json!(true);
        end["commit_records"] = json!(true);
        end["commit_stage_threshold_ns"] = json!(ns(COMMIT_STAGE_THRESHOLD));
        end["commit_wall_threshold_ns"] = json!(ns(COMMIT_WALL_THRESHOLD));
    }
    serde_json::to_writer(&mut output, &end)?;
    writeln!(output)?;
    output.flush()
}
