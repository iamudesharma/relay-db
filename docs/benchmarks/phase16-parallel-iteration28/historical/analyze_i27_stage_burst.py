#!/usr/bin/env python3
"""Reduce the Iteration 27 staging burst from its archived clocks and counters."""

import argparse
import csv
import gzip
import json
from pathlib import Path
from statistics import median
import sys


ARCHIVE = Path("docs/benchmarks/phase16-parallel-iteration27")
BURST_START = 1120
SECOND = 1_000_000_000
SLOW_NS = 50_000_000


def offer_details(offers, slowest, coordinates):
    first_slow = None
    with gzip.open(offers, "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1000
            if due < BURST_START * SECOND or row["write"] != "1" or row["outcome"] != "OK":
                continue
            issued, sent, done = (int(row[key]) * 1000 for key in ("issued_us", "sent_us", "done_us"))
            if done - due < SLOW_NS:
                continue
            request = int(row["request"])
            shard_slot, partition_slot, _, _ = coordinates(request)
            detail = {
                "request": request,
                "shard": shard_slot + 1,
                "partition_slot": partition_slot,
                "due_offset_ns": due,
                "issued_offset_ns": issued,
                "dispatch_offset_ns": sent,
                "response_offset_ns": done,
                "offer_to_response_ns": done - due,
                "dispatch_to_response_ns": done - sent,
            }
            if first_slow is None:
                first_slow = detail
            if request == slowest["request"]:
                assert detail["offer_to_response_ns"] == slowest["elapsed_us"] * 1000
                return first_slow, detail
    raise ValueError("the slowest request is missing from the raw capture")


def sync_bound(trace, origin, wal_report, focus):
    footer = trace[-1]
    cutoff = footer["wal_stall_threshold_ns"]
    assert footer["mode"] == "wal_stalls" and footer["dropped"] == 0
    assert wal_report["coverage"]["fixture_barrier_accounting"]["exact_counter_and_histogram_match"]
    rows = [{
        "barrier": row["barrier_number"],
        "start_offset_ns": row["sync_started_ns"] - origin,
        "end_offset_ns": row["sync_finished_ns"] - origin,
        "shards": [member["shard"] for member in row["members"]],
    } for row in trace if row["kind"] == "wal"]
    rows.sort(key=lambda row: row["barrier"])
    left, right = (focus[field] for field in ("dispatch_offset_ns", "response_offset_ns"))
    previous = max(i for i, row in enumerate(rows) if row["end_offset_ns"] <= left)
    following = min(i for i, row in enumerate(rows) if row["start_offset_ns"] >= right)
    retained = rows[previous:following + 1]
    retained_ns = sum(max(0, min(right, row["end_offset_ns"]) - max(left, row["start_offset_ns"]))
                      for row in retained)
    gaps = []
    for before, after in zip(retained, retained[1:]):
        start = max(left, before["end_offset_ns"])
        end = min(right, after["start_offset_ns"])
        missing = after["barrier"] - before["barrier"] - 1
        assert end > start and missing >= 0
        gaps.append({
            "previous_barrier": before["barrier"],
            "next_barrier": after["barrier"],
            "start_offset_ns": start,
            "end_offset_ns": end,
            "elapsed_ns": end - start,
            "unretained_barriers": missing,
            "maximum_physical_sync_time_ns": min(end - start, missing * cutoff),
        })
    max_unretained_ns = sum(row["maximum_physical_sync_time_ns"] for row in gaps)
    return {
        "sparse_threshold_ns_exclusive": cutoff,
        "retained_barriers_including_brackets": retained,
        "retained_physical_sync_overlap_ns": retained_ns,
        "gaps_clipped_to_request": gaps,
        "maximum_unretained_overlap_ns": max_unretained_ns,
        "maximum_total_physical_sync_overlap_ns": retained_ns + max_unretained_ns,
        "minimum_elapsed_outside_any_physical_sync_ns": right - left - retained_ns - max_unretained_ns,
    }


def resource_cohort(timeline, fixture):
    origin = fixture["start_active_ns"]
    limit = fixture["duration_s"] * SECOND
    samples = []
    with timeline.open() as source:
        for row in map(json.loads, source):
            offset = row["active_ns"] - origin
            if 0 <= offset < limit and row["native_resources"]:
                samples.append((offset, row["native_resources"]["shards"]))
    intervals = []
    for (start, before), (end, after) in zip(samples, samples[1:]):
        counts = []
        for old, new in zip(before, after, strict=True):
            assert old["id"] == new["id"]
            counts.append({
                "shard": old["id"],
                "published": new["published_sequence"] - old["published_sequence"],
                "data_vfs_read_bytes": new["data_vfs_read_bytes"] - old["data_vfs_read_bytes"],
                **{field: new["execution"][field] - value for field, value in old["execution"].items()},
            })
        intervals.append({
            "start_offset_ns": start,
            "end_offset_ns": end,
            "total_stage_ns": sum(count["stage_ns"] for count in counts),
            "shards": counts,
        })
    burst = next(i for i, row in enumerate(intervals)
                 if row["start_offset_ns"] <= BURST_START * SECOND < row["end_offset_ns"])
    return {
        "interval_count": len(intervals),
        "median_total_stage_ns": median(row["total_stage_ns"] for row in intervals),
        "top_three_intervals_by_total_stage": sorted(intervals, key=lambda row: -row["total_stage_ns"])[:3],
        "burst_and_adjacent_intervals": intervals[burst - 1:burst + 2],
    }


def process_counters(fixture):
    relevant = ("pageins", "faults", "cow_faults", "unix_syscalls", "context_switches")
    samples = fixture["samples"]
    return [{
        "start_offset_ns": old["issued_us"] * 1000,
        "end_offset_ns": new["issued_us"] * 1000,
        "driver_queue_before": old["queue"],
        "driver_queue_after": new["queue"],
        "cumulative_process_pageins_before": old["server_process"]["pageins"],
        "process_counter_delta": {
            key: new["server_process"][key] - old["server_process"][key] for key in relevant
        },
    } for old, new in zip(samples, samples[1:])
        if 1117 * SECOND <= old["issued_us"] * 1000 < 1124 * SECOND]


def reduce_capture(base, coordinates):
    capture = base / "sustained"
    fixture = json.loads((capture / "compact.json").read_text())
    report = json.loads((base / "sustained-report.json").read_text())
    wal_report = json.loads((capture / "compact.wal-stalls.json").read_text())
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == report["binary_sha256"]
    window = report["windows"][BURST_START // 10]
    first_slow, focus = offer_details(capture / "compact.csv.gz", window["slowest_writes"][0], coordinates)
    with gzip.open(capture / "compact.native-trace.jsonl.gz", "rt") as source:
        trace = list(map(json.loads, source))
    origin = fixture["start_active_ns"]
    dispatch, response = (focus[field] for field in ("dispatch_offset_ns", "response_offset_ns"))
    first_checkpoint = min((row for row in trace if row["kind"] == "maintenance"
                            and row["started_ns"] - origin >= response),
                           key=lambda row: row["started_ns"])
    for row in trace:
        if row["kind"] in ("maintenance", "wal_successor"):
            assert row["started_ns"] - origin >= response or row["finished_ns"] - origin <= dispatch
    return {
        "binary_sha256": fixture["binary_sha256"],
        "window_start_s": window["start_s"],
        "write_p99_us": window["write_p99_us"],
        "outcomes": window["outcomes"],
        "earliest_slow_write_by_offer": first_slow,
        "slowest_write": focus,
        "first_checkpoint_after_slowest_response": {
            "shard": first_checkpoint["shard"],
            "checkpoint_start_offset_ns": first_checkpoint["started_ns"] - origin,
            "dirty_flush_start_offset_ns": first_checkpoint["checkpoint_detail"]["dirty_flush"]["started_ns"] - origin,
        },
        "slowest_write_physical_sync_bound": sync_bound(trace, origin, wal_report, focus),
        "native_execution_cohort": resource_cohort(capture / "compact.timeline.jsonl", fixture),
        "writer_interval_counters": next(row for row in window["sample_intervals"]
                                         if row["start_us"] * 1000 <= dispatch < row["end_us"] * 1000),
        "new_slowest_group_by_shard": window["new_slowest_shard_groups"],
        "process_and_driver_samples": process_counters(fixture),
        "limitations": [
            "Client dispatch records acquisition by a driver worker. It is not server arrival.",
            "Physical WAL bounds follow reconciled barrier numbers and sparse threshold. Their intervals do not identify the barrier that committed an HTTP request or classify other elapsed time.",
            "Native operation counts are five-second resource deltas. They cannot assign staging time to one request.",
            "Fixture process VM counters are aggregate sample deltas. They do not identify a thread, mapped file, or fault address.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", type=Path, default=ARCHIVE)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("docs/benchmarks/phase8-6-native/operations")))
    from paced_http import coordinates
    print(json.dumps(reduce_capture(args.base, coordinates), indent=2))
