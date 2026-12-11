#!/usr/bin/env python3
"""Reproduce the shared-clock Iteration 26 late-burst diagnosis from raw captures."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from statistics import median
import sys


DEFAULT = Path("docs/benchmarks/phase16-parallel-iteration26")
FIRST, END = 1150, 1180
SECOND = 1_000_000_000
TARGET = 50_000_000


def intersects(left, right, start, end):
    return left < end and start < right


def writeback(row, origin):
    detail = row["checkpoint_detail"]
    flush = detail["dirty_flush"]
    start = flush["started_ns"] - origin
    return {
        "shard": row["shard"],
        "checkpoint_start_offset_ns": row["started_ns"] - origin,
        "checkpoint_end_offset_ns": row["finished_ns"] - origin,
        "worker_flush_start_offset_ns": start,
        "worker_flush_end_offset_ns": start + flush["elapsed_ns"],
        "positioned_write_ns": flush["positioned_write_ns"],
        "positioned_write_calls": flush["positioned_writes"],
        "max_positioned_write_ns": flush["max_positioned_write_ns"],
        "pages": flush["pages"],
        "cache_lock_wait_ns": flush["cache_lock_wait_ns"],
        "checkpoint_data_sync_ns": row["data_sync_ns"],
        "checkpoint_metadata_sync_ns": row["metadata_sync_ns"],
    }


def summarize(base, coordinates):
    sustained = base / "sustained"
    http = json.loads((base / "sustained-report.json").read_text())
    fixture = json.loads((sustained / "compact.json").read_text())
    host = json.loads((sustained / "apfs-wal-report.json").read_text())
    trace_path = sustained / "compact.native-trace.jsonl"
    compressed = trace_path.with_suffix(".jsonl.gz")
    with (gzip.open(compressed, "rt") if compressed.exists() else trace_path.open()) as source:
        trace = list(map(json.loads, source))
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == http["binary_sha256"]
    assert trace[-1]["kind"] == "end" and trace[-1]["dropped"] == 0
    origin = fixture["start_active_ns"]
    wal = max((e for e in trace if e["kind"] == "wal"),
              key=lambda event: event["sync_finished_ns"] - event["sync_started_ns"])
    start = wal["sync_started_ns"] - origin
    end = wal["sync_finished_ns"] - origin
    wall_clock = next(row for row in host["wal_syncs_above_50_ms"]
                      if row["barrier_number"] == wal["barrier_number"])
    flushes = [writeback(row, origin) for row in trace if row["kind"] == "maintenance"
               and row["checkpoint_detail"]["dirty_flush"]["positioned_writes"]]
    overlapping = [
        row for row in flushes if intersects(start, end, row["worker_flush_start_offset_ns"],
                                           row["worker_flush_end_offset_ns"])
    ]
    late_flushes = [
        row for row in flushes if FIRST * SECOND <= row["worker_flush_start_offset_ns"] < END * SECOND
        and row["worker_flush_end_offset_ns"] - row["worker_flush_start_offset_ns"] >= 400_000_000
    ]
    tail = {second: Counter() for second in range(FIRST, END)}
    timings = {second: {"read": [], "write": []} for second in tail}
    failures = {second: Counter() for second in tail}
    overloads = []
    for second in tail:
        tail[second].update({"dispatched": 0, "slow_writes": 0,
                             "slow_writes_from_dispatch": 0, "overlap_longest_wal_sync": 0,
                             "overlap_over_two_second_worker_flush": 0})
    with gzip.open(sustained / "compact.csv.gz", "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1000
            second = due // SECOND
            if second not in tail:
                continue
            counts = tail[second]
            operation = "write" if row["write"] == "1" else "read"
            outcome = row["outcome"]
            if outcome != "OK":
                failures[second][operation, outcome] += 1
            if not row["sent_us"]:
                continue
            counts["dispatched"] += 1
            sent, done = (int(row[name]) * 1000 for name in ("sent_us", "done_us"))
            if outcome == "OVERLOADED":
                overloads.append({
                    "operation": operation,
                    "shard": coordinates(int(row["request"]))[0] + 1,
                    "status": int(row["status"]),
                    "due_offset_ns": due,
                    "dispatch_offset_ns": sent,
                    "response_offset_ns": done,
                })
            if outcome != "OK":
                continue
            timings[second][operation].append(done - due)
            if operation != "write" or done - due < TARGET:
                continue
            counts["slow_writes"] += 1
            counts["slow_writes_from_dispatch"] += done - sent >= TARGET
            counts["overlap_longest_wal_sync"] += intersects(sent, done, start, end)
            counts["overlap_over_two_second_worker_flush"] += any(
                intersects(sent, done, phase["worker_flush_start_offset_ns"], phase["worker_flush_end_offset_ns"])
                for phase in overlapping if phase["worker_flush_end_offset_ns"] -
                phase["worker_flush_start_offset_ns"] > 2 * SECOND
            )

    windows = []
    for first in range(FIRST, END, 10):
        window = http["windows"][first // 10]
        counts = Counter()
        failure_counts = Counter()
        for second in range(first, first + 10):
            counts.update(tail[second])
            failure_counts.update(failures[second])
        assert counts["slow_writes"] == window["writes_at_least_50_ms"]
        assert counts["slow_writes_from_dispatch"] == window["post_dispatch_at_least_50_ms"]
        windows.append({
            "start_s": first,
            "write_p99_us": window["write_p99_us"],
            **dict(counts),
            "outcomes": window["outcomes"],
            "failures_by_operation": [
                {"operation": op, "outcome": outcome, "count": count}
                for (op, outcome), count in sorted(failure_counts.items())
            ],
        })
    return {
        "binary_sha256": fixture["binary_sha256"],
        "windows": windows,
        "longest_physical_wal_sync": {
            "barrier_number": wal["barrier_number"],
            "start_offset_ns": start,
            "end_offset_ns": end,
            "elapsed_ns": end - start,
            "append_to_sync_ns": wal["sync_started_ns"] - wal["append_started_ns"],
            "rotation_ns": wal["rotation_ns"],
            "reclaim_ns": wal["reclaim_ns"],
            "bytes": wal["bytes"],
            "shard_envelopes": [
                {"shard": member["shard"], "transactions": member["transactions"]}
                for member in wal["members"]
            ],
            "host_apfs_mount_overlaps": wall_clock["apfs_mount_overlaps"],
            "start_utc": wall_clock["sync_start_utc"],
            "end_utc": wall_clock["sync_finish_utc"],
            "worker_dirty_flush_overlaps": overlapping,
        },
        "late_worker_dirty_flushes_at_least_400ms": late_flushes,
        "driver": {key: fixture[key] for key in ("workers", "queue_limit", "queue_peak")},
        "server_503_overloads": overloads,
        "by_offer_second": [{
            "second": second,
            **dict(counts),
            "successful_read_median_ns": round(median(timings[second]["read"])),
            "successful_write_median_ns": round(median(timings[second]["write"])),
        } for second, counts in tail.items()],
        "limitations": [
            "WAL and checkpoint phase intersections use the shared ACTIVE clock. A flush span and its aggregate pwrite counters do not identify which individual call overlaps a WAL sync.",
            "HTTP dispatch is the time a client worker acquires the offer. Temporal joins do not map requests to commit barriers or checkpoint internals.",
            "No kernel scheduling or device-queue records are available to attribute measured syscall elapsed time. The APFS capture covers the scoped lifecycle predicates.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", type=Path, default=DEFAULT)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("docs/benchmarks/phase8-6-native/operations")))
    from paced_http import coordinates
    print(json.dumps(summarize(args.base, coordinates), indent=2))
