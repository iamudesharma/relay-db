#!/usr/bin/env python3
"""Reconcile authenticated WAL byte counters and summarize the changed-run fixture."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median


def indexed_delta(start, end, section, identity, value):
    before = {item[identity]: value(item) for item in start[section]}
    return sum(value(item) - before[item[identity]] for item in end[section])


def runtime_comparison(row):
    result = row["result"]
    samples = {
        sample["phase"]: sample
        for sample in result.get("phase84_observations", result.get("phase83_observations", []))
        if sample["phase"] in ("window_start", "drained")
    }
    if len(samples) != 2 or not samples["drained"]["domains"]:
        return None
    start, end = (samples[phase] for phase in ("window_start", "drained"))

    def domain(key):
        if any(key not in item["stats"] for item in end["domains"]):
            return None
        return indexed_delta(start, end, "domains", "group", lambda item: item["stats"][key])

    def shard(path):
        def value(item):
            for key in path:
                item = item[key]
            return item
        return indexed_delta(start, end, "shards", "shard", value)

    frame_keys = end["shards"][0]["wal_commits"]["frames"]
    frames = {key: shard(("wal_commits", "frames", key)) for key in frame_keys}
    shard_wal = shard(("wal_commits", "bytes"))
    physical = domain("appended_bytes")
    overhead = domain("envelope_overhead_bytes")
    logical = domain("logical_payload_bytes")
    reports = end["shards"][0]["document_record_bytes"]
    authoritative = {key: shard(("document_record_bytes", key)) for key in reports}
    data = shard(("data", "write_bytes"))
    payload = result["write"]["logical_payload_bytes"]
    submits = domain("shard_submissions")
    preparation = domain("envelope_prepare_ns")
    return {
        "case": row.get("configuration", {}).get("name", row["engine"]),
        "trial": row.get("trial"),
        "seconds": result["seconds"],
        "seed": result["seed"],
        "boundary": "window start through final drain",
        "harness_payload_bytes": payload,
        "document_record_bytes": authoritative,
        "data_vfs_bytes": data,
        "native_wal_frames": frames,
        "native_wal_bytes": shard_wal,
        "native_wal_bytes_minus_frame_total": shard_wal - sum(frames.values()),
        "coordinator_logical_payload_minus_native_wal_bytes": (
            None if logical is None else logical - shard_wal
        ),
        "shared_wal_bytes": physical,
        "shared_envelope_header_bytes": overhead,
        "shared_encoded_payload_bytes": physical - overhead,
        "shared_payload_savings_fraction": 1 - (physical - overhead) / shard_wal if shard_wal else None,
        "backend_bytes_per_harness_payload_byte": (data + physical) / payload if payload else None,
        "backend_bytes_per_encoded_document_record_byte": (
            (data + physical) / sum(authoritative.values()) if sum(authoritative.values()) else None
        ),
        "submissions": submits,
        "compact_submissions": domain("compact_submissions"),
        "producer_prepare_us_per_submission": (
            None if preparation is None or not submits else preparation / submits / 1000
        ),
    }


def changed_runs(path):
    cases = defaultdict(list)
    with path.open() as lines:
        for line in lines:
            row = json.loads(line)
            cases[row["groups_per_segment"]].append(row)
    for groups, trials in sorted(cases.items()):
        example = trials[0]
        yield {
            "format": "RLDLT001",
            "fixture": "in-memory Phase 8.3 changed-run experiment",
            "trials": len(trials),
            "groups_per_segment": groups,
            "native_wal_bytes": example["native_wal_bytes"],
            "compact_wal_bytes": example["compact_wal_bytes"],
            "payload_savings_fraction": 1 - example["compact_to_native_ratio"],
            "encode_ns_median": median(row["encode_ns"] for row in trials),
            "decode_ns_median": median(row["decode_ns"] for row in trials),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    parser.add_argument("--changed-run-capture", type=Path)
    args = parser.parse_args()
    if args.changed_run_capture is not None:
        for row in changed_runs(args.changed_run_capture):
            print(json.dumps(row, sort_keys=True))
    for capture in args.captures:
        with capture.open() as lines:
            for line in lines:
                row = json.loads(line)
                if row.get("type") == "mixed" and (report := runtime_comparison(row)):
                    print(json.dumps({"capture": str(capture), **report}, sort_keys=True))


if __name__ == "__main__":
    main()
