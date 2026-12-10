"""Verify frozen-workload windows, or match direct F_FULLFSYNC calls to WAL timing."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import csv
import gzip
import json
from math import ceil
import mmap
from pathlib import Path
from statistics import median

from decode_syscalls import inspect


def windows(prefix):
    cfg = json.loads(prefix.with_suffix(".json").read_bytes())
    stats, outcomes = defaultdict(list), defaultdict(Counter)
    end = cfg["duration_s"] * 1_000_000
    with gzip.open(prefix.with_suffix(".csv.gz"), "rt") as stream:
        for row in csv.DictReader(stream):
            offer = int(row["due_us"])
            idx = offer // 10_000_000
            outcomes[idx][row["outcome"]] += 1
            if row["outcome"] == "OK" and row["write"] == "1" and int(row["done_us"]) <= end:
                stats[idx].append(int(row["done_us"]) - offer)
    assert sum(sum(c.values()) for c in outcomes.values()) == cfg["offered"]
    assert cfg["rate"] == 1300 and cfg["tenant_policy"] == 0 and cfg["clock_qualified"]
    return [{"start_s":i*10, "end_s":min((i+1)*10,cfg["duration_s"]), "writes":len(stats[i]),
             "write_p99_us":sorted(stats[i])[ceil(.99*len(stats[i]))-1], "outcomes":dict(outcomes[i])}
            for i in sorted(stats)]


def wal(prefix):
    fixture = json.loads(prefix.with_suffix(".json").read_bytes())
    start = fixture["start_active_ns"]
    end = start + fixture["duration_s"]*1_000_000_000
    with prefix.with_suffix(".server-syscalls.bin").open("rb") as stream, mmap.mmap(
        stream.fileno(), 0, access=mmap.ACCESS_READ
    ) as buf:
        meta, rows = inspect(buf, start, end, 0, ["fcntl_fullfsync"], None)
        calls = sorted((r for r in rows if r["end_ns"] and r["result"] == 0),
                       key=lambda row: row["start_ns"])
    begins = [row["start_ns"] for row in calls]
    matched, unmapped = [], []
    for raw in prefix.with_suffix(".native-trace.jsonl").open():
        row = json.loads(raw)
        if row["kind"] != "wal":
            continue
        left, right = row["sync_started_ns"], row["sync_finished_ns"]
        if not start <= left < end:
            continue
        extra = 20_000
        candidates = calls[bisect_left(begins,left-extra):bisect_right(begins,left+extra)]
        matching = [r for r in candidates if abs(r["end_ns"]-right) <= extra]
        if len(matching) != 1:
            unmapped.append(row["barrier_number"])
            continue
        found = matching[0]
        matched.append({"barrier":row["barrier_number"], "fd":found["argument"],
                        "native_elapsed_ns":right-left, "call_elapsed_ns":found["duration_ns"],
                        "entry_offset_ns":found["start_ns"]-left, "exit_offset_ns":found["end_ns"]-right})
    print(json.dumps({"server_trace":meta, "successful_fullsync_calls":len(calls),
                      "matched_wal_barriers":len(matched), "unmapped_wal_barriers":unmapped,
                      "max_abs_entry_offset_ns":max((abs(r["entry_offset_ns"]) for r in matched),default=None),
                      "max_abs_exit_offset_ns":max((abs(r["exit_offset_ns"]) for r in matched),default=None),
                      "median_entry_offset_ns":median((r["entry_offset_ns"] for r in matched)) if matched else None,
                      "median_exit_offset_ns":median((r["exit_offset_ns"] for r in matched)) if matched else None,
                      "matched":matched},indent=2))


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("prefix", type=Path)
    parser.add_argument("--wal", action="store_true")
    args=parser.parse_args()
    if args.wal:
        wal(args.prefix)
    else:
        print(json.dumps(windows(args.prefix),indent=2))
