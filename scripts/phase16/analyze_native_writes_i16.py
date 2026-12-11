#!/usr/bin/env python3
"""Correlate authenticated requests and Native groups in a single clock domain."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import gzip
from itertools import takewhile
import json
import math
from pathlib import Path


def load_rows(path):
    handle = path.open() if path.is_file() else gzip.open(Path(f"{path}.gz"), "rt")
    with handle:
        return [json.loads(line) for line in handle]


def parse_timing(header):
    durations, offsets = {}, {}
    for item in header.split(","):
        name, _, parameter = item.strip().partition(";")
        if parameter.startswith("dur="):
            durations[name] = round(float(parameter[4:]) * 1_000_000)
        elif name.endswith("_elapsed_ns") and parameter.startswith('desc="'):
            offsets[name.removesuffix("_elapsed_ns")] = int(parameter[6:-1])
    return durations, offsets


def quantile(values, fraction):
    values = sorted(values)
    return values[math.ceil(len(values) * fraction) - 1] if values else None


def distribution(rows):
    fields = defaultdict(list)
    for row in rows:
        for field, value in row.items():
            fields[field].append(value)
    return {field: dict(samples=len(values), p50_ns=quantile(values, .5),
                        p95_ns=quantile(values, .95), p99_ns=quantile(values, .99))
            for field, values in sorted(fields.items())}


class ByStart:
    def __init__(self, rows, field="started_ns"):
        self.rows = sorted(rows, key=lambda row: row[field])
        self.starts = [row[field] for row in self.rows]

    def between(self, start, end):
        return self.rows[bisect_left(self.starts, start):bisect_right(self.starts, end)]


class Intervals:
    def __init__(self, rows, start="started_ns", end="finished_ns"):
        self.intervals = []
        for left, right in sorted((row[start], row[end]) for row in rows):
            if self.intervals and left <= self.intervals[-1][1]:
                previous, finish = self.intervals[-1]
                self.intervals[-1] = previous, max(finish, right)
            else:
                self.intervals.append((left, right))
        self.ends = [end for _, end in self.intervals]

    def overlap(self, start, end):
        indices = range(bisect_right(self.ends, start), len(self.intervals))
        candidates = (self.intervals[i] for i in indices)
        return sum(min(end, right) - max(start, left)
                   for left, right in takewhile(lambda pair: pair[0] < end, candidates))


def analyze(prefix):
    from capacity import coordinates

    summary = json.loads(prefix.with_suffix(".json").read_text())
    origin = summary["http_origin_active_ns"]
    start = summary["start_active_ns"]
    stop = start + summary["duration_s"] * 1_000_000_000
    native = load_rows(prefix.with_suffix(".native-trace.jsonl"))
    if not native or native[-1]["kind"] != "end":
        raise ValueError("incomplete Native trace")
    by_shard = defaultdict(list)
    checkpoints = defaultdict(list)
    idle_writeback = defaultdict(list)
    wal_members = defaultdict(list)
    wal = []
    for event in native[:-1]:
        kind = event["kind"]
        if kind == "commit":
            by_shard[event["shard"]].append(event)
        elif kind == "maintenance":
            target = idle_writeback if event["operation"] == "idle_writeback" else checkpoints
            target[event["shard"]].append(event)
        elif kind == "wal":
            wal.append(event)
            for member in event["members"]:
                wal_members[member["shard"]].append(dict(member, group=event))
        else:
            raise ValueError(f"unrecognized Native record {kind}")
    groups = {shard: ByStart(rows) for shard, rows in by_shard.items()}
    members = {shard: ByStart(rows, "queued_ns") for shard, rows in wal_members.items()}
    commit_intervals = {shard: Intervals(rows) for shard, rows in by_shard.items()}
    shard_wal_intervals = {shard: Intervals(rows, "wal_started_ns", "wal_finished_ns")
                           for shard, rows in by_shard.items()}
    checkpoint_intervals = {shard: Intervals(rows) for shard, rows in checkpoints.items()}
    idle_intervals = {shard: Intervals(rows) for shard, rows in idle_writeback.items()}
    sync_intervals = Intervals(wal, "sync_started_ns", "sync_finished_ns")
    empty = Intervals([])
    no_rows = ByStart([])
    counts = Counter()
    captures = []
    for request in load_rows(prefix.with_suffix(".http-trace.jsonl")):
        if request["outcome"] != "OK" or request["done_active_ns"] > stop:
            continue
        counts["eligible_http_writes"] += 1
        request_id = int(request["request"])
        shard = 1 if summary["shards"] == 1 else coordinates(request_id)[0] + 1
        due, sent, done = (request[k] for k in ("due_active_ns", "sent_active_ns", "done_active_ns"))
        row = {"end_to_end": done - due, "generator_and_client_queue": sent - due}
        captures.append((request_id, row))
        durations, offsets = parse_timing(request.get("server_timing") or "")
        if not {"arrival", "writer_enqueued", "writer_started"} <= offsets.keys() or "writer_service" not in durations:
            counts["missing_writer_offsets"] += 1
            continue
        arrived, enqueued, began = (origin + offsets[k] for k in ("arrival", "writer_enqueued", "writer_started"))
        service = durations["writer_service"]
        finished = began + service
        if not due <= sent <= arrived <= enqueued <= began <= done or finished > done + 1000:
            counts["invalid_order"] += 1
            continue
        row.update(client_send_to_arrival=arrived - sent, server_before_writer=enqueued - arrived,
                   writer_queue=began - enqueued, writer_service=service,
                   after_writer=max(0, done - finished),
                   queue_overlapping_shard_commit=commit_intervals.get(shard, empty).overlap(enqueued, began),
                   queue_overlapping_shard_wal=shard_wal_intervals.get(shard, empty).overlap(enqueued, began),
                   queue_overlapping_checkpoint=checkpoint_intervals.get(shard, empty).overlap(enqueued, began),
                   queue_overlapping_idle_writeback=idle_intervals.get(shard, empty).overlap(enqueued, began),
                   queue_overlapping_domain_sync=sync_intervals.overlap(enqueued, began))
        matching = [group for group in groups.get(shard, no_rows).between(began, finished + 1000)
                    if group["finished_ns"] <= finished + 1000]
        if len(matching) != 1:
            counts["missing_group" if not matching else "ambiguous_group"] += 1
            continue
        group, = matching
        counts["matched_groups"] += 1
        for stage in ("prepare", "stage", "serialize", "checkpoint_wait", "writeback", "publish"):
            row["commit_" + stage] = group[stage + "_ns"]
        wal_start, wal_end = group["wal_started_ns"], group["wal_finished_ns"]
        row["commit_wal_inclusive"] = wal_end - wal_start
        matching = [member for member in members.get(shard, no_rows).between(wal_start, wal_end)
                    if member["group"]["sync_finished_ns"] <= wal_end]
        if len(matching) != 1:
            counts["missing_wal" if not matching else "ambiguous_wal"] += 1
            continue
        member, = matching
        record = member["group"]
        counts["matched_wal"] += 1
        row.update(wal_prepare=member["prepare_ns"],
                   wal_queued=record["formed_ns"] - member["queued_ns"],
                   wal_before_framing=record["framing_started_ns"] - record["formed_ns"],
                   wal_framing=record["append_started_ns"] - record["framing_started_ns"],
                   wal_append=record["sync_started_ns"] - record["append_started_ns"],
                   wal_physical_sync=record["sync_finished_ns"] - record["sync_started_ns"],
                   wal_after_sync=wal_end - record["sync_finished_ns"],
                   wal_queue_overlapping_previous_sync=sync_intervals.overlap(member["queued_ns"], record["formed_ns"]))
    if not captures:
        raise ValueError("trace has no successful in-window writes")
    captures.sort(key=lambda item: (-item[1]["end_to_end"], item[0]))
    outliers = [row for _, row in captures[:math.ceil(len(captures) / 100)]]
    sample = [row for i, row in captures if i % 64 == 0]
    return {
        "clock_qualified": summary["clock_qualified"], "trace_dropped": native[-1]["dropped"],
        "domain_physical_sync_ns": sync_intervals.overlap(start, stop),
        "domain_groups_started_in_window": sum(start <= row["formed_ns"] < stop for row in wal),
        "coverage": counts, "top_one_percent": distribution(outliers),
        "over_50_ms": distribution([row for _, row in captures if row["end_to_end"] > 50_000_000]),
        "systematic_1_in_64": distribution(sample),
        "largest_writes": [dict(request=i, **row) for i, row in captures[:10]],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path)
    print(json.dumps(analyze(parser.parse_args().prefix), indent=2))


if __name__ == "__main__":
    main()
