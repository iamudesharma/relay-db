#!/usr/bin/env python3
"""Attribute pre-WAL page writeback in a traced Native capacity arm."""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path

from analyze_native_writes_i16 import ByStart, Intervals, load_rows, parse_timing


PHASES = ("dirty_flush", "staged_write")
THRESHOLDS_MS = (1, 5, 10, 25, 50, 100)
CACHE_FIELDS = ("dirty_limit", "dirty_before", "dirty_needed", "flush_limit", "staged_pages", "cache_probe_ns")
PHASE_FIELDS = ("elapsed_ns", "pages", "positioned_writes", "positioned_write_ns", "max_positioned_write_ns",
                "cache_lock_wait_ns", "cache_lock_held_ns")


def stats(values):
    values = sorted(values)
    if not values:
        return {"samples": 0}
    return dict(samples=len(values), sum=sum(values), max=values[-1],
                **{f"p{percentile}": values[(len(values) * percentile + 99) // 100 - 1]
                   for percentile in (50, 95, 99)})


def summarize_fields(rows):
    values = defaultdict(list)
    for row in rows:
        for key, value in row.items():
            values[key].append(value)
    return {key: stats(samples) for key, samples in sorted(values.items())}


def phase_stats(details, phase, *, active_only=False):
    return summarize_fields({key: detail[phase][key] for key in PHASE_FIELDS}
                            for detail in details if not active_only or detail[phase]["started_ns"] is not None)


def summarize_groups(groups):
    details = [group["writeback_detail"] for group in groups if "writeback_detail" in group]
    return dict(
        groups=len(groups), groups_with_detail=len(details),
        writeback_ns=stats(group["writeback_ns"] for group in groups),
        **{phase: phase_stats(details, phase) for phase in PHASES},
        cache=summarize_fields({key: detail[key] for key in CACHE_FIELDS} for detail in details),
    )


def writeback_interval(group):
    detail = group.get("writeback_detail", {})
    # Older records only have elapsed time adjacent to the WAL interval.
    start = detail.get("started_ns", group["wal_started_ns"] - group["writeback_ns"])
    return start, start + group["writeback_ns"]


def overlap(start, end, other_start, other_end):
    return max(0, min(end, other_end) - max(start, other_start))


def joined_requests(http_rows, summary, by_shard):
    from capacity import coordinates

    active_start = summary["start_active_ns"]
    stop = active_start + summary["duration_s"] * 1_000_000_000
    origin = summary["http_origin_active_ns"]
    counts = Counter()
    requests = []
    indices = {shard: ByStart(groups) for shard, groups in by_shard.items()}
    intervals = {shard: Intervals([{"started_ns": start, "finished_ns": finish}
                                  for start, finish in map(writeback_interval, groups)])
                 for shard, groups in by_shard.items()}
    empty = Intervals([])
    no_rows = ByStart([])
    for raw in http_rows:
        if raw["outcome"] != "OK" or raw["done_active_ns"] > stop:
            continue
        counts["eligible"] += 1
        request = int(raw["request"])
        shard = 1 if summary["shards"] == 1 else coordinates(request)[0] + 1
        due, sent, done = (raw[key] for key in ("due_active_ns", "sent_active_ns", "done_active_ns"))
        durations, offsets = parse_timing(raw.get("server_timing") or "")
        if not {"arrival", "writer_enqueued", "writer_started"} <= offsets.keys() or "writer_service" not in durations:
            counts["missing_writer_span"] += 1
            continue
        arrival, enqueued, began = (origin + offsets[key] for key in ("arrival", "writer_enqueued", "writer_started"))
        finished = began + durations["writer_service"]
        if not due <= sent <= arrival <= enqueued <= began <= done or finished > done + 1000:
            counts["invalid_order"] += 1
            continue
        counts["valid_writer_span"] += 1
        # Allow the existing HTTP Server-Timing header's microsecond precision.
        candidates = [group for group in indices.get(shard, no_rows).between(began, finished + 1000)
                      if group["finished_ns"] <= finished + 1000]
        first_sequence = None
        writeback_ns = None
        if len(candidates) == 1:
            counts["matched_groups"] += 1
            first_sequence = candidates[0]["first_sequence"]
            writeback_ns = candidates[0]["writeback_ns"]
        else:
            counts["ambiguous_group" if candidates else "missing_group"] += 1
        requests.append(dict(
            request=request, shard=shard, first_sequence=first_sequence,
            writer_enqueued_ns=enqueued, writer_started_ns=began,
            end_to_end_ns=done - due, writer_queue_ns=began - enqueued,
            writer_queue_overlapping_pre_wal_ns=intervals.get(shard, empty).overlap(enqueued, began),
            own_writeback_ns=writeback_ns,
        ))
    return requests, counts


def summarize_requests(requests):
    return summarize_fields({key: row[key] for key in (
        "end_to_end_ns", "writer_queue_ns", "writer_queue_overlapping_pre_wal_ns", "own_writeback_ns",
    ) if row[key] is not None} for row in requests)


def stall_details(group, requests, by_checkpoint_shard, checkpoint_intervals, sync_intervals):
    start, finish = writeback_interval(group)
    own_requests, queued_requests = [], []
    for row in requests:
        if row["shard"] != group["shard"]:
            continue
        if row["first_sequence"] == group["first_sequence"]:
            own_requests.append(row["request"])
        queued_ns = overlap(start, finish, row["writer_enqueued_ns"], row["writer_started_ns"])
        if queued_ns:
            queued_requests.append(dict(request=row["request"], writer_queue_overlap_ns=queued_ns,
                                        end_to_end_ns=row["end_to_end_ns"]))
    queued_requests.sort(key=lambda row: (-row["writer_queue_overlap_ns"], row["request"]))
    return dict(
        shard=group["shard"], first_sequence=group["first_sequence"], transactions=group["transactions"],
        started_ns=start, writeback_ns=group["writeback_ns"], detail=group.get("writeback_detail"),
        overlapping_shard_checkpoint_ns=by_checkpoint_shard.get(group["shard"], Intervals([])).overlap(start, finish),
        overlapping_any_checkpoint_ns=checkpoint_intervals.overlap(start, finish),
        overlapping_shared_wal_sync_ns=sync_intervals.overlap(start, finish),
        own_requests=own_requests, queued_requests=len(queued_requests),
        largest_queue_overlaps=queued_requests[:5],
    )


def summarize(summary, native, http):
    if not native or native[-1]["kind"] != "end":
        raise ValueError("incomplete Native trace")
    start = summary["start_active_ns"]
    stop = start + summary["duration_s"] * 1_000_000_000
    by_shard = defaultdict(list)
    checkpoint_by_shard = defaultdict(list)
    wal = []
    for event in native[:-1]:
        if event["kind"] == "commit":
            by_shard[event["shard"]].append(event)
        elif event["kind"] == "maintenance" and event["operation"] != "idle_writeback":
            checkpoint_by_shard[event["shard"]].append(event)
        elif event["kind"] == "wal":
            wal.append(event)
    by_checkpoint_shard = {shard: Intervals(rows) for shard, rows in checkpoint_by_shard.items()}
    checkpoint_intervals = Intervals([row for rows in checkpoint_by_shard.values() for row in rows])
    sync_intervals = Intervals(wal, "sync_started_ns", "sync_finished_ns")
    groups = [group for shard in by_shard.values() for group in shard if start <= writeback_interval(group)[0] < stop]
    if not groups:
        raise ValueError("trace has no in-window Native commit groups")
    groups.sort(key=lambda group: (-group["writeback_ns"], group["shard"], group["first_sequence"]))
    requests, coverage = joined_requests(http, summary, by_shard)
    requests.sort(key=lambda row: (-row["end_to_end_ns"], row["request"]))
    details = [group["writeback_detail"] for group in groups if "writeback_detail" in group]
    return dict(
        clock_qualified=summary["clock_qualified"], trace_dropped=native[-1]["dropped"],
        all_groups=summarize_groups(groups),
        slowest_one_percent=summarize_groups(groups[:math.ceil(len(groups) / 100)]),
        groups_at_least_ms={str(ms): sum(group["writeback_ns"] >= ms * 1_000_000 for group in groups)
                            for ms in THRESHOLDS_MS},
        active_phase_groups={phase: phase_stats(details, phase, active_only=True) for phase in PHASES},
        http_write_coverage=coverage,
        http_write_tail=summarize_requests(requests[:math.ceil(len(requests) / 100)]),
        http_write_systematic_1_in_64=summarize_requests(sorted(requests, key=lambda row: row["request"])[::64]),
        largest_stalls=[stall_details(group, requests, by_checkpoint_shard, checkpoint_intervals, sync_intervals)
                        for group in groups[:10]],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path)
    prefix = parser.parse_args().prefix
    result = json.loads(prefix.with_suffix(".json").read_text())
    native = load_rows(prefix.with_suffix(".native-trace.jsonl"))
    http = load_rows(prefix.with_suffix(".http-trace.jsonl"))
    print(json.dumps(summarize(result, native, http), indent=2))


if __name__ == "__main__":
    main()
