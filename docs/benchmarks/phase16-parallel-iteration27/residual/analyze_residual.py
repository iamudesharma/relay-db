#!/usr/bin/env python3
"""Correlate the five Iteration 27 write misses with retained storage phases."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path


ARCHIVE = Path("docs/benchmarks/phase16-parallel-iteration27")
WINDOW_NS = 10_000_000_000
TARGET_NS = 50_000_000


def intersect(left, right, start, end):
    return max(0, min(right, end) - max(left, start))


def p99(values):
    return sorted(values)[(99 * len(values) + 99) // 100 - 1]


def checkpoint_event(event, origin):
    detail = event["checkpoint_detail"]
    flush = detail["dirty_flush"]
    flush_start = flush["started_ns"]
    return {
        "shard": event["shard"],
        "checkpoint_start_offset_ns": event["started_ns"] - origin,
        "checkpoint_end_offset_ns": event["finished_ns"] - origin,
        "checkpoint_data_sync_ns": event["data_sync_ns"],
        "checkpoint_metadata_sync_ns": event["metadata_sync_ns"],
        "dirty_flush_start_offset_ns": None if flush_start is None else flush_start - origin,
        "dirty_flush_end_offset_ns": None if flush_start is None else flush_start + flush["elapsed_ns"] - origin,
        "dirty_flush": {key: value for key, value in flush.items() if key != "started_ns"},
    }


def summarize(base):
    sustained = base / "sustained"
    report = json.loads((base / "sustained-report.json").read_text())
    fixture = json.loads((sustained / "compact.json").read_text())
    audited_wal = json.loads((sustained / "compact.wal-stalls.json").read_text())
    host = json.loads((sustained / "compact.apfs.json").read_text())
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == report["binary_sha256"]
    origin = fixture["start_active_ns"]
    trace_path = sustained / "compact.native-trace.jsonl"
    compressed = trace_path.with_suffix(".jsonl.gz")
    with (gzip.open(compressed, "rt") if compressed.exists() else trace_path.open()) as source:
        trace = list(map(json.loads, source))
    assert trace[-1]["kind"] == "end" and trace[-1]["dropped"] == 0
    cutoff_ns = trace[-1]["wal_stall_threshold_ns"]
    stalls = sorted(audited_wal["stalls"]["events"], key=lambda row: row["start_offset_ns"])
    checkpoints = [
        checkpoint_event(row, origin) for row in trace if row["kind"] == "maintenance"
    ]
    tail = {index: [] for index in report["missed_window_indices"]}
    failures = {index: Counter() for index in tail}
    eligible_write_timings = {index: [] for index in tail}
    end_of_load = fixture["duration_s"] * 1_000_000_000
    with gzip.open(sustained / "compact.csv.gz", "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1000
            index = due // WINDOW_NS
            if index not in tail:
                continue
            write = row["write"] == "1"
            if row["outcome"] != "OK":
                failures[index]["write" if write else "read", row["outcome"]] += 1
                continue
            if not write:
                continue
            sent, done = (int(row[key]) * 1000 for key in ("sent_us", "done_us"))
            if done >= end_of_load:
                continue
            eligible_write_timings[index].append((done - due, done - sent))
            if done - due >= TARGET_NS:
                tail[index].append({"request": int(row["request"]), "due_offset_ns": due,
                                    "dispatch_offset_ns": sent, "response_offset_ns": done})

    windows = []
    for index, rows in tail.items():
        original = report["windows"][index]
        after_dispatch = sum(row["response_offset_ns"] - row["dispatch_offset_ns"] >= TARGET_NS for row in rows)
        assert len(rows) == original["writes_at_least_50_ms"]
        assert after_dispatch == original["post_dispatch_at_least_50_ms"]
        elapsed = eligible_write_timings[index]
        assert p99([offer for offer, _ in elapsed]) == original["write_p99_us"] * 1000
        first, last = index * WINDOW_NS, (index + 1) * WINDOW_NS
        through = max(last, max(row["response_offset_ns"] for row in rows))
        window_stalls = [
            row for row in stalls if intersect(first, through, row["start_offset_ns"], row["finish_offset_ns"])
        ]
        window_checkpoints = [
            row for row in checkpoints if intersect(
                first, through, row["checkpoint_start_offset_ns"], row["checkpoint_end_offset_ns"],
            )
        ]
        tallies = Counter()
        for row in rows:
            start, end = row["dispatch_offset_ns"], row["response_offset_ns"]
            physical_hits = [
                (wal, intersect(start, end, wal["start_offset_ns"], wal["finish_offset_ns"]))
                for wal in window_stalls if intersect(start, end, wal["start_offset_ns"], wal["finish_offset_ns"])
            ]
            checkpoint_hits = [
                checkpoint for checkpoint in window_checkpoints if intersect(
                    start, end, checkpoint["checkpoint_start_offset_ns"], checkpoint["checkpoint_end_offset_ns"],
                )
            ]
            flush_hits = [
                checkpoint for checkpoint in checkpoint_hits
                if checkpoint["dirty_flush_start_offset_ns"] is not None and intersect(
                    start, end, checkpoint["dirty_flush_start_offset_ns"], checkpoint["dirty_flush_end_offset_ns"],
                )
            ]
            row.update({
                "offer_to_response_ns": end - row["due_offset_ns"],
                "dispatch_to_response_ns": end - start,
                "physical_stall_barriers": [wal["barrier_number"] for wal, _ in physical_hits],
                "physical_stall_overlap_ns": sum(overlap for _, overlap in physical_hits),
                "checkpoint_shards": [checkpoint["shard"] for checkpoint in checkpoint_hits],
                "dirty_flush_shards": [checkpoint["shard"] for checkpoint in flush_hits],
            })
            tallies["writes_intersecting_at_least_one_physical_stall"] += bool(physical_hits)
            tallies["writes_intersecting_at_least_two_physical_stalls"] += len(physical_hits) >= 2
            tallies["writes_intersecting_any_checkpoint"] += bool(checkpoint_hits)
            tallies["writes_intersecting_any_dirty_flush"] += bool(flush_hits)
            tallies["writes_intersecting_flush_with_turn_wait_over_50ms"] += any(
                phase["dirty_flush"]["write_turn_wait_ns"] > TARGET_NS for phase in flush_hits
            )
        windows.append({
            "start_s": index * 10,
            "end_s": (index + 1) * 10,
            "write_p99_us": original["write_p99_us"],
            "write_p99_from_dispatch_us": p99([dispatched for _, dispatched in elapsed]) // 1000,
            "writes_at_least_50ms": len(rows),
            "writes_at_least_50ms_from_dispatch": after_dispatch,
            "write_tail_timing_us": original["write_tail_timing_us"],
            "outcomes": original["outcomes"],
            "failures_by_operation": [
                {"operation": op, "outcome": outcome, "count": count}
                for (op, outcome), count in sorted(failures[index].items())
            ],
            **dict(tallies),
            "physical_wal_stalls": [
                {key: row[key] for key in ("barrier_number", "start_offset_ns", "finish_offset_ns", "physical_sync_ns")}
                for row in window_stalls
            ],
            "checkpoints_sorted_by_flush_elapsed": sorted(
                window_checkpoints, key=lambda row: -row["dirty_flush"]["elapsed_ns"],
            )[:3],
            "slowest_writes": sorted(rows, key=lambda row: -row["offer_to_response_ns"])[:5],
            "new_slowest_shard_groups": original["new_slowest_shard_groups"],
        })
    return {
        "binary_sha256": fixture["binary_sha256"],
        "clock_qualified": fixture["clock_qualified"],
        "scoped_apfs_capture_complete": host["capture_complete"],
        "scoped_apfs_events": len(host["events"]),
        "trace_drops": trace[-1]["dropped"],
        "physical_wal_stall_threshold_ns_exclusive": cutoff_ns,
        "physical_wal_syncs_above_50ms": sum(row["physical_sync_ns"] > TARGET_NS for row in stalls),
        "max_physical_wal_sync_ns": max(row["physical_sync_ns"] for row in stalls),
        "misses": windows,
        "limitations": [
            "HTTP intersections use shared-clock dispatch to response intervals and do not bind requests to native IDs.",
            "Turn waits and positioned writes are aggregate wall-clock timings for each flush, with no timestamps for individual calls or turns.",
            "The WAL trace is sparse, retaining all physical WAL syncs above the stated threshold and periodic controls.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", type=Path, default=ARCHIVE)
    print(json.dumps(summarize(parser.parse_args().base), indent=2))
