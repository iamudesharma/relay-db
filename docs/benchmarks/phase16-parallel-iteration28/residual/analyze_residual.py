#!/usr/bin/env python3
"""Audit Iteration 28's worst windows with the raw paced offer and Native traces."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from statistics import median
import sys


ARCHIVE = Path("docs/benchmarks/phase16-parallel-iteration28")
REFERENCE = Path("docs/benchmarks/phase16-parallel-iteration27")
SECOND = 1_000_000_000
WINDOW = 10 * SECOND
TARGET = 50_000_000
STAGE_FIELDS = ("prepare_ns", "stage_ns", "serialize_ns", "checkpoint_wait_ns",
                "writeback_ns", "publish_ns")


def p99(values):
    return sorted(values)[(99 * len(values) + 99) // 100 - 1] if values else None


def overlap(left, right, start, end):
    return max(0, min(right, end) - max(left, start))


def read_json(path):
    return json.loads(path.read_text())


def read_http(path, fixture, report, focus):
    windows = [[] for _ in report["windows"]]
    counts = [Counter() for _ in windows]
    tails = {index: [] for index in focus}
    with gzip.open(path, "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1000
            index = due // WINDOW
            counts[index][row["outcome"]] += 1
            if row["outcome"] != "OK" or row["write"] != "1":
                continue
            done = int(row["done_us"]) * 1000
            if done >= fixture["duration_s"] * SECOND:
                continue
            sent = int(row["sent_us"]) * 1000
            windows[index].append((done - due, done - sent))
            if index in tails and done - due >= TARGET:
                tails[index].append({
                    "request": int(row["request"]),
                    "offer_offset_ns": due,
                    "dispatch_offset_ns": sent,
                    "response_offset_ns": done,
                    "offer_latency_ns": done - due,
                    "post_dispatch_latency_ns": done - sent,
                })
    summaries = []
    for index, rows in enumerate(windows):
        window = report["windows"][index]
        from_offer = p99([offer for offer, _ in rows])
        from_dispatch = p99([sent for _, sent in rows])
        assert from_offer == window["write_p99_us"] * 1000
        assert dict(counts[index]) == window["outcomes"]
        summaries.append({
            "start_s": index * 10,
            "outcomes": dict(counts[index]),
            "successful_in_window_writes": len(rows),
            "write_p99_from_offer_ns": from_offer,
            "write_p99_from_dispatch_ns": from_dispatch,
            "writes_at_least_50ms": sum(offer >= TARGET for offer, _ in rows),
            "writes_at_least_50ms_from_dispatch": sum(sent >= TARGET for _, sent in rows),
        })
    return windows, summaries, tails


def commit_row(row, origin):
    return {
        "shard": row["shard"],
        "first_sequence": row["first_sequence"],
        "transactions": row["transactions"],
        "start_offset_ns": row["started_ns"] - origin,
        "end_offset_ns": row["finished_ns"] - origin,
        "wall_ns": row["finished_ns"] - row["started_ns"],
        "wal_submission_ns": row["wal_finished_ns"] - row["wal_started_ns"],
        **{name: row[name] for name in STAGE_FIELDS},
    }


def checkpoint_row(row, origin):
    flush = row["checkpoint_detail"]["dirty_flush"]
    return {
        "shard": row["shard"],
        "start_offset_ns": row["started_ns"] - origin,
        "end_offset_ns": row["finished_ns"] - origin,
        "checkpoint_wall_ns": row["finished_ns"] - row["started_ns"],
        "data_sync_ns": row["data_sync_ns"],
        "metadata_sync_ns": row["metadata_sync_ns"],
        "dirty_flush": {**flush, "started_ns": None if flush["started_ns"] is None
                        else flush["started_ns"] - origin},
    }


def resource_intervals(capture, fixture):
    origin = fixture["start_active_ns"]
    snapshots = []
    with (capture / "compact.timeline.jsonl").open() as source:
        for row in map(json.loads, source):
            offset = row["active_ns"] - origin
            if 0 <= offset < fixture["duration_s"] * SECOND and row["native_resources"]:
                snapshots.append((offset, row["native_resources"]["shards"]))
    intervals = []
    for (start, before), (end, after) in zip(snapshots, snapshots[1:]):
        stage_ns = [new["execution"]["stage_ns"] - old["execution"]["stage_ns"]
                    for old, new in zip(before, after, strict=True)]
        intervals.append({
            "start_offset_ns": start,
            "end_offset_ns": end,
            "stage_ns_by_shard": stage_ns,
            "sum_stage_ns": sum(stage_ns),
            "sum_stage_ns_per_elapsed_second": round(sum(stage_ns) * SECOND / (end - start)),
            "data_vfs_read_bytes": sum(new["data_vfs_read_bytes"] - old["data_vfs_read_bytes"]
                                       for old, new in zip(before, after, strict=True)),
            "published": sum(new["published_sequence"] - old["published_sequence"]
                             for old, new in zip(before, after, strict=True)),
        })
    return intervals


def surrounding(intervals, offset):
    return next(row for row in intervals if row["start_offset_ns"] <= offset < row["end_offset_ns"])


def vm_deltas(fixture):
    def counters(snapshot):
        return {key: int(value.strip().rstrip("."))
                for line in snapshot["vm_stat"].splitlines()
                for key, sep, value in [line.partition(":")]
                if sep and value.strip().rstrip(".").isdigit()}
    old, new = (counters(fixture[key]) for key in ("host_before", "host_after"))
    return {name: new[name] - old[name] for name in ("Pageins", "Pageouts", "Swapins", "Swapouts")}


def process_samples(fixture, left, right):
    return [{
        "start_offset_ns": old["issued_us"] * 1000,
        "end_offset_ns": new["issued_us"] * 1000,
        "driver_queue_depth_before": old["queue"],
        "driver_queue_depth_after": new["queue"],
        **{key: new["server_process"][key] - old["server_process"][key]
           for key in ("pageins", "faults", "cow_faults", "unix_syscalls", "context_switches")},
    } for old, new in zip(fixture["samples"], fixture["samples"][1:])
        if old["issued_us"] * 1000 < right and new["issued_us"] * 1000 > left]


def focus_window(fixture, summary, tail, trace, stalls, resources, coordinates):
    origin = fixture["start_active_ns"]
    worst = max(tail, key=lambda row: row["offer_latency_ns"]) if tail else None
    start = summary["start_s"] * SECOND
    end = start + WINDOW
    left = start if worst is None else worst["dispatch_offset_ns"]
    right = end if worst is None else worst["response_offset_ns"]
    window_stalls = [row for row in stalls if overlap(left, right, row["start_offset_ns"], row["finish_offset_ns"])]
    if worst is not None:
        shard_slot, partition_slot, _, _ = coordinates(worst["request"])
        worst.update(shard=shard_slot + 1, partition_slot=partition_slot)
    commits = [commit_row(row, origin) for row in trace if row["kind"] == "commit"
               and overlap(left, right, row["started_ns"] - origin, row["finished_ns"] - origin)]
    checkpoints = [checkpoint_row(row, origin) for row in trace if row["kind"] == "maintenance"
                   and overlap(left, right, row["started_ns"] - origin, row["finished_ns"] - origin)]
    return {
        **summary,
        "slowest_offer": worst,
        "phase_scope_start_offset_ns": left,
        "phase_scope_end_offset_ns": right,
        "retained_physical_wal_stalls": window_stalls,
        "total_retained_wal_overlap_ns": sum(overlap(left, right, row["start_offset_ns"], row["finish_offset_ns"])
                                            for row in window_stalls),
        "retained_commit_count": len(commits),
        "largest_wall_commit_groups": sorted(commits, key=lambda row: -row["wall_ns"])[:5],
        "largest_stage_commit_groups": sorted(commits, key=lambda row: -row["stage_ns"])[:5],
        "largest_overlapping_checkpoints": sorted(checkpoints, key=lambda row: -row["checkpoint_wall_ns"])[:4],
        "resource_interval_at_focus_start": surrounding(resources, left),
        "process_samples": process_samples(fixture, left, right),
    }


def summarize(base, reference, coordinates):
    capture = base / "sustained"
    fixture = read_json(capture / "compact.json")
    report = read_json(base / "sustained-report.json")
    old_report = read_json(reference / "sustained-report.json")
    old_fixture = read_json(reference / "sustained" / "compact.json")
    wal_report = read_json(capture / "compact.wal-stalls.json")
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == report["binary_sha256"]
    assert wal_report["coverage"]["fixture_barrier_accounting"]["exact_counter_and_histogram_match"]
    path = capture / "compact.native-trace.jsonl"
    compressed = path.with_suffix(".jsonl.gz")
    with (gzip.open(compressed, "rt") if compressed.exists() else path.open()) as source:
        trace = list(map(json.loads, source))
    assert trace[-1]["kind"] == "end" and trace[-1]["dropped"] == 0
    historic = 112
    worst_window = max(range(len(report["windows"])), key=lambda i: report["windows"][i]["write_p99_us"])
    longest_offer_window = max(report["missed_window_indices"],
                               key=lambda i: report["windows"][i]["slowest_writes"][0]["elapsed_us"])
    http, windows, tails = read_http(capture / "compact.csv.gz", fixture, report,
                                     {historic, worst_window, longest_offer_window})
    resources = resource_intervals(capture, fixture)
    old_resources = resource_intervals(reference / "sustained", old_fixture)
    return {
        "binary_sha256": fixture["binary_sha256"],
        "outcomes": report["outcomes"],
        "write_p99_from_dispatch_ns": p99([sent for rows in http for _, sent in rows]),
        "windows_missing_50ms_from_dispatch": sum(row["write_p99_from_dispatch_ns"] >= TARGET for row in windows),
        "minimum_successful_write_samples_per_window": min(row["successful_in_window_writes"] for row in windows),
        "trace_selection": trace[-1],
        "retained_native_record_counts": dict(Counter(row["kind"] for row in trace[:-1])),
        "scoped_apfs_event_count": len(read_json(capture / "compact.apfs.json")["events"]),
        "generator_control_outcomes": read_json(capture / "generator.json")["outcomes"],
        "host_vm_endpoint_deltas": vm_deltas(fixture),
        "median_sum_stage_ns_per_elapsed_second": median(row["sum_stage_ns_per_elapsed_second"] for row in resources),
        "historical_1120_window": {
            "previous_write_p99_us": old_report["windows"][historic]["write_p99_us"],
            "previous_resource_interval": surrounding(old_resources, historic * WINDOW),
        },
        "focus_windows": [focus_window(fixture, windows[i], tails[i], trace, wal_report["stalls"]["events"],
                                       resources, coordinates)
                          for i in (historic, worst_window, longest_offer_window)],
        "windows": windows,
        "limitations": [
            "The outcome denominator is 1,300 scheduled offers per active second. Percentiles use successful writes only and scheduling misses never reached the server.",
            "Native overlap intervals do not join individual requests to their commit group even when the shard matches. Phase scope includes any elapsed time during the worst observed HTTP request or the whole passing comparison window.",
            "The sparse commit trace retains stage above 8 ms or wall above 32 ms. Its group phase distribution cannot represent all groups. Resource deltas include all groups and normalize by actual interval duration.",
            "Process page-in and fault samples have no thread or address details. Host VM endpoint changes and APFS lifecycle logs cannot attribute a storage or scheduling delay.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", type=Path, default=ARCHIVE)
    parser.add_argument("--reference", type=Path, default=REFERENCE)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("docs/benchmarks/phase8-6-native/operations")))
    from paced_http import coordinates
    print(json.dumps(summarize(args.base, args.reference, coordinates), indent=2))
