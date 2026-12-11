#!/usr/bin/env python3
"""Compare paired Iteration 29 captures using the same successful-write population."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from statistics import median
import sys


SECOND = 1_000_000_000
WINDOW = 10 * SECOND
TARGET = 50_000_000
HISTORICAL_WINDOWS = (47, 76, 112)
SYNC_LIMITS = tuple(us * 1000 for us in (250, 500, 1000, 2000, 4000, 8000, 12000,
                                       16000, 24000, 32000, 40000, 50000, 64000,
                                       96000, 128000, 256000))


def read_json(path):
    return json.loads(path.read_text())


def p99(values):
    if not values:
        return None
    return sorted(values)[(99 * len(values) + 99) // 100 - 1]


def intersection(left, right, start, end):
    return max(0, min(right, end) - max(left, start))


def read_http(path, report, coordinates):
    counts = [Counter() for _ in report["windows"]]
    times = [[] for _ in counts]
    longest = [None for _ in counts]
    overloads = []
    stop = report["duration_s"] * SECOND
    with gzip.open(path, "rt", newline="") as source:
        for row in csv.DictReader(source):
            due = int(row["due_us"]) * 1000
            index = due // WINDOW
            outcome = row["outcome"]
            counts[index][outcome] += 1
            if outcome == "OVERLOADED":
                request = int(row["request"])
                overloads.append({
                    "request": request,
                    "shard": coordinates(request)[0] + 1,
                    "operation": "write" if row["write"] == "1" else "read",
                    "status": int(row["status"]),
                    "offer_offset_ns": due,
                    "dispatch_offset_ns": int(row["sent_us"]) * 1000,
                    "response_offset_ns": int(row["done_us"]) * 1000,
                })
            if outcome != "OK" or row["write"] != "1":
                continue
            sent, done = (int(row[key]) * 1000 for key in ("sent_us", "done_us"))
            if done >= stop:
                continue
            times[index].append((done - due, done - sent))
            if longest[index] is None or done - due > longest[index]["offer_latency_ns"]:
                longest[index] = {
                    "request": int(row["request"]),
                    "offer_offset_ns": due,
                    "dispatch_offset_ns": sent,
                    "response_offset_ns": done,
                    "offer_latency_ns": done - due,
                    "post_dispatch_latency_ns": done - sent,
                }
    windows = []
    for index, (rows, outcomes, original) in enumerate(zip(times, counts, report["windows"], strict=True)):
        offer = p99([a for a, _ in rows])
        dispatch = p99([b for _, b in rows])
        assert (None if offer is None else offer // 1000) == original["write_p99_us"]
        assert dict(outcomes) == original["outcomes"]
        windows.append({
            "start_s": index * 10,
            "writes_within_load": len(rows),
            "outcomes": dict(outcomes),
            "write_p99_from_offer_ns": offer,
            "write_p99_from_dispatch_ns": dispatch,
            "writes_at_least_50_ms": sum(a >= TARGET for a, _ in rows),
            "writes_at_least_50_ms_from_dispatch": sum(b >= TARGET for _, b in rows),
        })
    return windows, longest, p99([b for rows in times for _, b in rows]), overloads


def read_native(directory, fixture):
    origin = fixture["start_active_ns"]
    stop = origin + fixture["duration_s"] * SECOND
    path = directory / "compact.native-trace.jsonl"
    zipped = path.with_suffix(".jsonl.gz")
    with (gzip.open(zipped, "rt") if zipped.exists() else path.open()) as source:
        trace = list(map(json.loads, source))
    footer = trace.pop()
    assert footer["kind"] == "end" and footer["mode"] == "wal_stalls" and footer["dropped"] == 0
    threshold = footer["wal_stall_threshold_ns"]
    groups = []
    checkpoints = []
    wal = []
    for row in trace:
        if row["kind"] == "wal":
            start, end = (row[key] - origin for key in ("sync_started_ns", "sync_finished_ns"))
            wal.append({
                "barrier": row["barrier_number"],
                "start_offset_ns": start,
                "end_offset_ns": end,
                "physical_sync_ns": end - start,
                "shards": [member["shard"] for member in row["members"]],
                "rotation_ns": row["rotation_ns"],
                "reclaim_ns": row["reclaim_ns"],
            })
        if row["kind"] == "commit":
            groups.append({
                "shard": row["shard"],
                "first_sequence": row["first_sequence"],
                "transactions": row["transactions"],
                "start_offset_ns": row["started_ns"] - origin,
                "end_offset_ns": row["finished_ns"] - origin,
                "wall_ns": row["finished_ns"] - row["started_ns"],
                "wal_submission_ns": row["wal_finished_ns"] - row["wal_started_ns"],
                **{field: row[field] for field in ("prepare_ns", "stage_ns", "serialize_ns",
                                                   "checkpoint_wait_ns", "writeback_ns", "publish_ns")},
            })
        if row["kind"] == "maintenance":
            detail = row.get("checkpoint_detail") or {}
            flush = detail.get("dirty_flush") or {}
            flush_start = flush.get("started_ns")
            checkpoints.append({
                "shard": row["shard"],
                "start_offset_ns": row["started_ns"] - origin,
                "end_offset_ns": row["finished_ns"] - origin,
                "flush_start_offset_ns": None if flush_start is None else flush_start - origin,
                "flush_end_offset_ns": None if flush_start is None else flush_start + flush["elapsed_ns"] - origin,
                "flush_elapsed_ns": flush.get("elapsed_ns", 0),
                "positioned_write_ns": flush.get("positioned_write_ns", 0),
                "max_positioned_write_ns": flush.get("max_positioned_write_ns", 0),
                "write_turn_wait_ns": flush.get("write_turn_wait_ns", 0),
                "data_sync_ns": row["data_sync_ns"],
                "metadata_sync_ns": row["metadata_sync_ns"],
            })
    wal.sort(key=lambda row: row["barrier"])
    assert all(a["end_offset_ns"] <= b["start_offset_ns"] for a, b in zip(wal, wal[1:]))
    before, = fixture["native_before"]
    after, = fixture["native_after"]
    expected = after["barriers"] - before["barriers"]
    retained_ids = {row["barrier"] for row in wal}
    assert len(retained_ids) == len(wal) and all(before["barriers"] < n <= after["barriers"] for n in retained_ids)
    assert len(wal) + footer["filtered_wal"] == expected
    h0, h1 = (state["group_diagnostics"]["commit_sync_histogram"] for state in (before, after))
    bins = [b - a for a, b in zip(h0, h1, strict=True)]
    assert len(bins) == len(SYNC_LIMITS) + 1 and sum(bins) == expected
    first_tail_bin = SYNC_LIMITS.index(threshold) + 1
    retained_histogram = Counter(bisect_left(SYNC_LIMITS, row["physical_sync_ns"])
                                 for row in wal if row["physical_sync_ns"] > threshold)
    assert all(bins[i] == retained_histogram[i] for i in range(first_tail_bin, len(bins)))
    return {
        "trace_selection": footer,
        "physical_barriers": expected,
        "wal": wal,
        "groups": [row for row in groups if 0 <= row["start_offset_ns"] < stop - origin],
        "checkpoints": checkpoints,
        "stalls": [row for row in wal if row["physical_sync_ns"] > threshold],
    }


def physical_bounds(wal, request, threshold):
    left, right = (request[field] for field in ("dispatch_offset_ns", "response_offset_ns"))
    previous = bisect_right([row["end_offset_ns"] for row in wal], left) - 1
    after = bisect_left([row["start_offset_ns"] for row in wal], right)
    if previous < 0 or after >= len(wal):
        return None
    bracket = wal[previous:after + 1]
    retained = sum(intersection(left, right, row["start_offset_ns"], row["end_offset_ns"]) for row in bracket)
    hidden = 0
    largest_no_sync = 0
    for earlier, later in zip(bracket, bracket[1:]):
        gap = intersection(left, right, earlier["end_offset_ns"], later["start_offset_ns"])
        missing = later["barrier"] - earlier["barrier"] - 1
        hidden += min(gap, missing * threshold)
        if missing == 0:
            largest_no_sync = max(largest_no_sync, gap)
    return {
        "retained_physical_sync_overlap_ns": retained,
        "maximum_unretained_physical_sync_overlap_ns": hidden,
        "minimum_elapsed_outside_physical_sync_ns": right - left - retained - hidden,
        "largest_consecutive_barrier_gap_inside_request_ns": largest_no_sync,
    }


def resource_intervals(path, fixture):
    origin = fixture["start_active_ns"]
    stop = fixture["duration_s"] * SECOND
    samples = []
    with path.open() as source:
        for row in map(json.loads, source):
            offset = row["active_ns"] - origin
            if 0 <= offset < stop and row["native_resources"]:
                samples.append((offset, row["native_resources"]["shards"]))
    intervals = []
    for (start, old), (end, new) in zip(samples, samples[1:]):
        stage, published, read_bytes = [], 0, 0
        for before, after in zip(old, new, strict=True):
            stage.append(after["execution"]["stage_ns"] - before["execution"]["stage_ns"])
            published += after["published_sequence"] - before["published_sequence"]
            read_bytes += after["data_vfs_read_bytes"] - before["data_vfs_read_bytes"]
        stage_sum = sum(stage)
        intervals.append({
            "start_offset_ns": start,
            "end_offset_ns": end,
            "stage_ns_by_shard": stage,
            "sum_stage_ns_per_elapsed_second": round(stage_sum * SECOND / (end - start)),
            "stage_ns_per_publication": round(stage_sum / published) if published else None,
            "data_vfs_read_bytes": read_bytes,
            "published": published,
        })
    return intervals


def focus_window(window, labels, request, native, resources, fixture, coordinates):
    start = window["start_s"] * SECOND
    stop = start + WINDOW
    overlaps = lambda rows, left, right: [
        row for row in rows if intersection(left, right, row["start_offset_ns"], row["end_offset_ns"])
    ]
    stalls = overlaps(native["stalls"], start, stop)
    commits = overlaps(native["groups"], start, stop)
    checkpoints = overlaps(native["checkpoints"], start, stop)
    process_deltas = []
    for old, new in zip(fixture["samples"], fixture["samples"][1:]):
        left, right = old["issued_us"] * 1000, new["issued_us"] * 1000
        if not intersection(start, stop, left, right) or not old["server_process"] or not new["server_process"]:
            continue
        process_deltas.append({
            "start_offset_ns": left, "end_offset_ns": right,
            "pageins": new["server_process"]["pageins"] - old["server_process"]["pageins"],
            "faults": new["server_process"]["faults"] - old["server_process"]["faults"],
        })
    if request:
        request["shard"] = coordinates(request["request"])[0] + 1
        phases = (request["dispatch_offset_ns"], request["response_offset_ns"])
        request["physical_sync_bound"] = physical_bounds(native["wal"], request,
                                                         native["trace_selection"]["wal_stall_threshold_ns"])
        request["overlapping_traced_checkpoints"] = len(overlaps(native["checkpoints"], *phases))
        request["overlapping_same_shard_stage_groups"] = sorted(
            (row for row in overlaps(native["groups"], *phases) if row["shard"] == request["shard"]),
            key=lambda row: -row["stage_ns"],
        )[:2]
    return {
        "start_s": window["start_s"],
        "selected_for": labels,
        "slowest_successful_write": request,
        "physical_stalls_overlapping_window": len(stalls),
        "longest_physical_stall": max(stalls, key=lambda row: row["physical_sync_ns"], default=None),
        "largest_stage_groups": sorted(commits, key=lambda row: -row["stage_ns"])[:3],
        "largest_checkpoint_flushes": sorted(checkpoints, key=lambda row: -row["flush_elapsed_ns"])[:2],
        "resource_intervals": overlaps(resources, start, stop),
        "largest_process_pagein_sample": max(process_deltas, key=lambda row: row["pageins"], default=None),
    }


def reduce_arm(path, coordinates):
    fixture = read_json(path / "compact.json")
    report = read_json(path / "window-report.json")
    assert fixture["clock_qualified"] and fixture["binary_sha256"] == report["binary_sha256"]
    windows, longest, dispatch_p99, overloads = read_http(path / "compact.csv.gz", report, coordinates)
    native = read_native(path, fixture)
    resources = resource_intervals(path / "compact.timeline.jsonl", fixture)
    eligible = [index for index, row in enumerate(longest) if row is not None]
    selected = {index: ["historical_offset"] for index in HISTORICAL_WINDOWS}
    for index in report["missed_window_indices"]:
        selected.setdefault(index, []).append("missed_write_p99_target")
    for index, window in enumerate(windows):
        if window["outcomes"].get("OVERLOADED", 0):
            selected.setdefault(index, []).append("storage_overload")
    movable = {
        "largest_write_p99": max(eligible, key=lambda i: windows[i]["write_p99_from_offer_ns"]),
        "longest_successful_write": max(eligible, key=lambda i: longest[i]["offer_latency_ns"]),
    }
    timed_stalls = [row for row in native["stalls"]
                    if 0 <= row["start_offset_ns"] < fixture["duration_s"] * SECOND]
    if timed_stalls:
        wal = max(timed_stalls, key=lambda row: row["physical_sync_ns"])
        movable["longest_physical_wal_stall"] = wal["start_offset_ns"] // WINDOW
    if native["groups"]:
        stage = max(native["groups"], key=lambda row: row["stage_ns"])
        movable["largest_retained_stage_group"] = stage["start_offset_ns"] // WINDOW
    for label, index in movable.items():
        selected.setdefault(index, []).append(label)
    summary = {
        "binary_sha256": fixture["binary_sha256"],
        "offered": fixture["offered"],
        "outcomes": fixture["outcomes"],
        "overload_responses": overloads,
        "generator_control_outcomes": read_json(path / "generator.json")["outcomes"],
        "reopened_receipts": fixture["reopened_receipts"],
        "write_p99_from_offer_us": report["latency_us"]["write"]["p99"],
        "write_p99_from_dispatch_ns": dispatch_p99,
        "windows_failing_offer_target": report["missed_window_indices"],
        "windows_failing_dispatch_target": [i for i, row in enumerate(windows)
                                            if (row["write_p99_from_dispatch_ns"] or 0) >= TARGET],
        "windows_without_successful_writes": [i for i, row in enumerate(windows) if not row["writes_within_load"]],
        "median_sum_stage_ns_per_elapsed_second": median(row["sum_stage_ns_per_elapsed_second"]
                                                         for row in resources),
        "physical_barriers": native["physical_barriers"],
        "physical_syncs_above_50_ms": sum(row["physical_sync_ns"] > TARGET for row in native["stalls"]),
        "scoped_apfs_events": len(read_json(path / "compact.apfs.json")["events"]),
        "trace_selection": native["trace_selection"],
        "windows": windows,
    }
    return summary, selected, longest, native, resources, fixture


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("iteration27", type=Path)
    parser.add_argument("iteration28", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("docs/benchmarks/phase8-6-native/operations")))
    from paced_http import coordinates
    arms = {name: reduce_arm(getattr(args, name), coordinates) for name in ("iteration27", "iteration28")}
    compared = sorted({index for _, selection, *_ in arms.values() for index in selection})
    data = {
        "limitations": [
            "Offer and dispatch p99s use the same successful writes completed during active load.",
            "Exact reappearance at a benchmark offset does not join host events across runs.",
            "Native intervals are temporal intersections. A matching shard does not identify the commit that contains an HTTP request.",
            "The physical upper bound charges each unretained barrier at most the verified sparse threshold. It does not classify time outside physical sync.",
            "Only the newer fixture retains slow commit groups. Its sparse records cannot serve as a population percentile. Staging resource rates include all groups and use actual elapsed sample durations.",
            "Fixture process pageins and faults are sampled process totals. Scoped APFS events cover lifecycle logs and neither source attributes per-call or device delays.",
        ],
    }
    for name, (summary, selection, longest, native, resources, fixture) in arms.items():
        summary["focus_windows"] = [
            focus_window(summary["windows"][i], selection.get(i, ["selected_in_other_arm"]),
                         longest[i], native, resources, fixture, coordinates)
            for i in compared
        ]
        data[name] = summary
    print(json.dumps(data, separators=(",", ":")))


if __name__ == "__main__":
    main()
