#!/usr/bin/env python3
"""Join fixed-arrival outcomes with neighboring server samples in 10-second bins."""
import argparse
from collections import Counter
import csv
import gzip
import json
import math
from pathlib import Path

from capacity_clock import timeline_sample_us

SYNC_BOUNDS_US = (250, 500, 1000, 2000, 4000, 8000, 12000, 16000, 24000, 32000,
                  40000, 50000, 64000, 96000, 128000, 256000)


def percentile(values, ratio):
    return sorted(values)[math.ceil(ratio * len(values)) - 1] if values else None


def histogram_p99(counts):
    rank = math.ceil(sum(counts) * .99)
    if not rank:
        return None
    seen = 0
    for bound, count in zip((*SYNC_BOUNDS_US, None), counts, strict=True):
        seen += count
        if seen >= rank:
            return bound
    raise AssertionError("unreconciled sync histogram")


def from_timeline(prefix):
    result = json.loads(prefix.with_suffix(".json").read_text())
    duration_us = result["duration_s"] * 1_000_000
    width = 10_000_000
    with prefix.with_suffix(".timeline.jsonl").open() as stream:
        snapshots = list(map(json.loads, stream))
    aligned = [(timeline_sample_us(result, sample), sample) for sample in snapshots]
    bins = [{"outcomes": Counter(), "read": [], "write": []}
            for _ in range(math.ceil(duration_us / width))]
    with gzip.open(prefix.with_suffix(".csv.gz"), "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            due = int(row["due_us"])
            group = bins[due // width]
            group["outcomes"][row["outcome"]] += 1
            if row["outcome"] == "OK" and int(row["done_us"]) <= duration_us:
                mode = "write" if row["write"] == "1" else "read"
                group[mode].append(int(row["done_us"]) - due)
    for index, group in enumerate(bins):
        start = index * width
        end = min(start + width, duration_us)
        samples = [(elapsed, sample) for elapsed, sample in aligned if start <= elapsed < end]
        sampled = [sample for _, sample in samples]
        writers = [writer for snap in sampled for _, writer in snap["writer"]]
        resources = [snap["native_resources"] for snap in sampled if snap["native_resources"]]
        row = dict(start_s=start / 1e6, end_s=end / 1e6, server_samples=len(sampled),
                   outcomes=group["outcomes"], read_p99_us=percentile(group["read"], .99),
                   write_p99_us=percentile(group["write"], .99),
                   sampling_max_us=max((s["sample_us"] for s in sampled), default=None))
        for lane in ("voice", "realtime", "bulk"):
            row[f"sampled_{lane}_depth_max"] = max((w[f"{lane}_depth"] for w in writers), default=None)
        row["reserved_bytes_max"] = max((s["reserved"] for s in resources), default=None)
        row["sampled_dirty_cache_pages_max"] = max(
            (shard["dirty_cache_pages"] for resource in resources for shard in resource["shards"]), default=None)
        if len(sampled) >= 2 and sampled[0]["native"]:
            pre, post = (sampled[position]["native"][0] for position in (0, -1))
            mass = tuple(b - a for a, b in zip(pre["group_diagnostics"]["commit_sync_histogram"],
                                               post["group_diagnostics"]["commit_sync_histogram"], strict=True))
            busy = post["busy_ns"] - pre["busy_ns"]
            barriers = post["barriers"] - pre["barriers"]
            row.update(
                counter_window_us=samples[-1][0] - samples[0][0], barriers=barriers,
                transactions_per_barrier=(post["transactions"] - pre["transactions"]) / barriers if barriers else None,
                singleton_shard_barriers=post["shards_per_barrier"][0] - pre["shards_per_barrier"][0],
                sync_p99_upper_us=histogram_p99(mass),
                sync_histogram_delta=mass,
                sync_busy_fraction=(post["sync_ns"] - pre["sync_ns"]) / busy if busy else None,
                busy_ns=busy,
                idle_ns=post["idle_ns"] - pre["idle_ns"],
                formation_ns=post["queue_to_formation_ns"] - pre["queue_to_formation_ns"],
                group_wait_ns=post["group_wait_ns"] - pre["group_wait_ns"],
                rotations=post["group_diagnostics"]["rotations"] - pre["group_diagnostics"]["rotations"],
                rotation_ns=post["group_diagnostics"]["rotation_ns"] - pre["group_diagnostics"]["rotation_ns"],
                manifest_ns=post["group_diagnostics"]["manifest_persist_ns"] - pre["group_diagnostics"]["manifest_persist_ns"],
                checkpoints=post["checkpoint_notices"] - pre["checkpoint_notices"],
                retained_bytes=post["retained_bytes"],
                encoded_bytes=post["bytes"] - pre["bytes"],
            )
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps({
        path.stem.removesuffix(".timeline"): list(from_timeline(path.with_suffix("").with_suffix("")))
        for directory in args.directories for path in sorted(directory.glob("*.timeline.jsonl"))
    }, indent=2))


if __name__ == "__main__":
    main()
