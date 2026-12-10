#!/usr/bin/env python3
"""Bound concurrent positioned-write time using reduced Iteration 26 timings."""

import argparse
import json
from pathlib import Path


DEFAULT = Path("docs/benchmarks/phase16-parallel-iteration26/residual/late-burst.json")


def describe_worker(row):
    start = row["worker_flush_start_offset_ns"]
    end = row["worker_flush_end_offset_ns"]
    span_ns = end - start
    writes_ns = row["positioned_write_ns"]
    if not 0 < writes_ns <= span_ns:
        raise ValueError("positioned-write totals must fit inside the enclosing flush")
    return {
        "shard": row["shard"],
        "flush_start_offset_ns": start,
        "flush_end_offset_ns": end,
        "flush_elapsed_ns": span_ns,
        "positioned_write_elapsed_ns": writes_ns,
        "outside_measured_write_ns": span_ns - writes_ns,
        "positioned_write_calls": row["positioned_write_calls"],
        "max_positioned_write_ns": row["max_positioned_write_ns"],
    }


def overlap_bound(workers, clip=None):
    start = max(worker["flush_start_offset_ns"] for worker in workers)
    end = min(worker["flush_end_offset_ns"] for worker in workers)
    if clip is not None:
        start = max(start, clip[0])
        end = min(end, clip[1])
    if end <= start:
        return None
    shared_ns = end - start
    outside_write_ns = sum(worker["outside_measured_write_ns"] for worker in workers)
    return {
        "shards": [worker["shard"] for worker in workers],
        "start_offset_ns": start,
        "end_offset_ns": end,
        "common_wall_interval_ns": shared_ns,
        "sum_worker_deficits_ns": outside_write_ns,
        "concurrent_positioned_write_lower_bound_ns": max(0, shared_ns - outside_write_ns),
    }


def reduce_overlap(source):
    wal = source["longest_physical_wal_sync"]
    workers = sorted(map(describe_worker, wal["worker_dirty_flush_overlaps"]),
                     key=lambda worker: worker["shard"])
    if len(workers) < 2:
        raise ValueError("the archived WAL barrier must intersect at least two worker flushes")
    wal_range = (wal["start_offset_ns"], wal["end_offset_ns"])
    full_overlap = overlap_bound(workers)
    wal_overlap = overlap_bound(workers, wal_range)
    if full_overlap is None or wal_overlap is None:
        raise ValueError("the workers must share one interval inside the archived WAL barrier")
    active_shards = {worker["shard"] for worker in workers}
    additional = [
        describe_worker(row) for row in source.get("late_worker_dirty_flushes_at_least_400ms", [])
        if row["shard"] not in active_shards
    ]
    other_cohorts = []
    for worker in additional:
        if (bound := overlap_bound([*workers, worker])) is not None:
            other_cohorts.append({"additional_worker": worker, "overlap": bound})
    return {
        "source_binary_sha256": source["binary_sha256"],
        "workers": workers,
        "common_worker_flush_interval": full_overlap,
        "wal": {
            "barrier_number": wal["barrier_number"],
            "start_offset_ns": wal_range[0],
            "end_offset_ns": wal_range[1],
            "elapsed_ns": wal_range[1] - wal_range[0],
            "common_interval_with_workers": wal_overlap,
        },
        "additional_worker_cohorts": other_cohorts,
        "method": (
            "Each worker issues synchronous positioned writes serially. Subtracting its summed "
            "positioned-write time from the flush's wall duration bounds how much any subinterval "
            "can spend outside that worker's writes. Subtract the sum of these deficits from the "
            "shared wall interval to obtain a conservative lower bound on concurrent call time."
        ),
        "limitation": (
            "The trace measures elapsed time around VFS write_at calls. The bound gives "
            "neither individual syscall timestamps nor the time spent runnable, in the "
            "filesystem, or receiving device service. Concurrency alone does not establish causation."
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", nargs="?", type=Path, default=DEFAULT)
    args = parser.parse_args()
    print(json.dumps(reduce_overlap(json.loads(args.input.read_text())), indent=2))
