#!/usr/bin/env python3
"""Reduce residual Iteration 25 misses from the shared-clock captures."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path


ARCHIVE = Path("docs/benchmarks/phase16-parallel-iteration25")
SECOND = 1_000_000_000
WINDOW = 10 * SECOND
TARGET = 50_000_000
STALL = 16_000_000


def intersects(left, right, start, end):
    return left < end and start < right


def checkpoint_phases(event):
    detail = event["checkpoint_detail"]
    result = {"checkpoint": (event["started_ns"], event["finished_ns"])}
    for phase in ("data_sync", "metadata_sync"):
        phase_start = detail.get(phase + "_started_ns")
        duration = event[phase + "_ns"]
        if phase_start is not None and duration:
            result[phase] = (phase_start, phase_start + duration)
    return result


def checkpoint_record(event, origin_ns):
    detail = event["checkpoint_detail"]
    start, end = event["started_ns"], event["finished_ns"]
    return {
        "shard": event["shard"],
        "start_offset_ns": start - origin_ns,
        "end_offset_ns": end - origin_ns,
        "total_ns": end - start,
        "preparation_ns": detail["preparation_finished_ns"] - detail["preparation_started_ns"],
        "dirty_flush": detail.get("dirty_flush"),
        "data_sync_ns": event["data_sync_ns"],
        "metadata_sync_ns": event["metadata_sync_ns"],
    }


def wal_record(event, origin_ns):
    start, end = event["sync_started_ns"], event["sync_finished_ns"]
    return {
        "barrier_number": event["barrier_number"],
        "sync_start_offset_ns": start - origin_ns,
        "sync_end_offset_ns": end - origin_ns,
        "sync_ns": end - start,
        "append_start_to_sync_start_ns": start - event["append_started_ns"],
        "rotation_ns": event["rotation_ns"],
        "reclaim_ns": event["reclaim_ns"],
        "shards": [member["shard"] for member in event["members"]],
    }


def summarize(base):
    sustained = base / "sustained"
    report = json.loads((base / "sustained-report.json").read_text())
    fixture = json.loads((sustained / "compact.json").read_text())
    apfs = json.loads((sustained / "compact.apfs.json").read_text())
    origin_ns = fixture["start_active_ns"]
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == report["binary_sha256"]
    trace_path = sustained / "compact.native-trace.jsonl"
    compressed = trace_path.with_suffix(".jsonl.gz")
    with (gzip.open(compressed, "rt") if compressed.exists() else trace_path.open()) as source:
        trace = list(map(json.loads, source))
    settings = trace[-1]
    assert settings["kind"] == "end" and settings["dropped"] == 0
    assert settings["wal_stall_threshold_ns"] == STALL
    stalls = [
        row for row in trace if row["kind"] == "wal"
        and row["sync_finished_ns"] - row["sync_started_ns"] > STALL
    ]
    checkpoints = [
        (row, checkpoint_phases(row)) for row in trace
        if row["kind"] == "maintenance" and row.get("checkpoint_detail")
    ]
    successors = [row for row in trace if row["kind"] == "wal_successor"]
    indices = report["missed_window_indices"]
    tail = {index: [] for index in indices}
    failures = {index: Counter() for index in indices}
    with gzip.open(sustained / "compact.csv.gz", "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1_000
            index = due // WINDOW
            if index not in tail:
                continue
            if row["outcome"] != "OK":
                failures[index][(due // SECOND, row["outcome"])] += 1
                continue
            if row["write"] != "1":
                continue
            sent, done = (int(row[field]) * 1_000 for field in ("sent_us", "done_us"))
            if done - due < TARGET:
                continue
            start, end = origin_ns + sent, origin_ns + done
            wal_hits = [wal_record(event, origin_ns) for event in stalls
                        if intersects(start, end, event["sync_started_ns"], event["sync_finished_ns"])]
            checkpoint_hits = [
                {"shard": event["shard"], "checkpoint_start_offset_ns": event["started_ns"] - origin_ns,
                 "phases": [phase for phase, span in phases.items() if intersects(start, end, *span)]}
                for event, phases in checkpoints if intersects(start, end, *phases["checkpoint"])
            ]
            tail[index].append({
                "request": int(row["request"]),
                "due_offset_ns": due,
                "dispatch_offset_ns": sent,
                "response_offset_ns": done,
                "offer_to_response_ns": done - due,
                "dispatch_to_response_ns": done - sent,
                "wal_stalls_overlapping": [wal["barrier_number"] for wal in wal_hits],
                "wal_stalls_above_50ms_overlapping": sum(wal["sync_ns"] > TARGET for wal in wal_hits),
                "total_wal_stall_overlap_ns": sum(
                    min(done, wal["sync_end_offset_ns"]) - max(sent, wal["sync_start_offset_ns"])
                    for wal in wal_hits
                ),
                "checkpoints_overlapping": checkpoint_hits,
            })

    windows = []
    for index, rows in tail.items():
        first, last = origin_ns + index * WINDOW, origin_ns + (index + 1) * WINDOW
        window = report["windows"][index]
        post_dispatch = sum(row["dispatch_to_response_ns"] >= TARGET for row in rows)
        assert len(rows) == window["writes_at_least_50_ms"]
        assert post_dispatch == window["post_dispatch_at_least_50_ms"]
        reduced_stalls = []
        for row in stalls:
            start, end = row["sync_started_ns"], row["sync_finished_ns"]
            if not intersects(first, last, start, end):
                continue
            reduced_stalls.append({
                **wal_record(row, origin_ns),
                "overlaps_checkpoint": any(
                    intersects(start, end, *phases["checkpoint"]) for _, phases in checkpoints),
                "overlaps_successor": any(
                    intersects(start, end, worker["started_ns"], worker["finished_ns"])
                    for worker in successors),
            })
        windows.append({
            "start_s": index * 10,
            "end_s": (index + 1) * 10,
            "write_p99_us": window["write_p99_us"],
            "outcomes": window["outcomes"],
            "failures_by_due_second": [
                {"second": second, "outcome": outcome, "count": count}
                for (second, outcome), count in sorted(failures[index].items())
            ],
            "write_tail_timing_us": window["write_tail_timing_us"],
            "writes_at_least_50ms": len(rows),
            "writes_at_least_50ms_after_dispatch": post_dispatch,
            "overlap_physical_wal_sync_above_50ms": sum(
                bool(row["wal_stalls_above_50ms_overlapping"]) for row in rows
            ),
            "overlap_at_least_one_physical_wal_stall": sum(bool(row["wal_stalls_overlapping"]) for row in rows),
            "overlap_at_least_two_physical_wal_stalls": sum(len(row["wal_stalls_overlapping"]) >= 2 for row in rows),
            "overlap_any_checkpoint": sum(bool(row["checkpoints_overlapping"]) for row in rows),
            "physical_wal_stalls": reduced_stalls,
            "checkpoints_sorted_by_elapsed": sorted(
                (checkpoint_record(event, origin_ns) for event, phases in checkpoints
                 if intersects(first, last, *phases["checkpoint"])), key=lambda row: -row["total_ns"],
            )[:5],
            "slowest_requests": sorted(rows, key=lambda row: -row["offer_to_response_ns"])[:5],
        })

    return {
        "binary_sha256": fixture["binary_sha256"],
        "clock_qualified": fixture["clock_qualified"],
        "host_apfs_capture_complete": apfs["capture_complete"],
        "host_apfs_events": len(apfs["events"]),
        "native_trace_drops": settings["dropped"],
        "physical_wal_stalls": len(stalls),
        "physical_wal_syncs_above_50ms": sum(
            row["sync_finished_ns"] - row["sync_started_ns"] > TARGET for row in stalls
        ),
        "missed_windows": windows,
        "limitations": [
            "Temporal intersections use dispatch-to-response spans and do not map HTTP requests to WAL barrier or checkpoint identifiers.",
            "The sparse capture includes all physical WAL syncs above 16 ms and periodic controls. It does not locate every shorter sync or every rotation.",
            "WAL intervals measure elapsed time around the physical sync call. The capture cannot separate thread descheduling, filesystem service, or device queue delay. Zero scoped APFS lifecycle events do not rule out other host activity.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", type=Path, default=ARCHIVE)
    print(json.dumps(summarize(parser.parse_args().base), indent=2))
