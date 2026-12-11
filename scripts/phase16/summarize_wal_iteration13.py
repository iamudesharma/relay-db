#!/usr/bin/env python3
"""Reconcile fixed-arrival capacity captures and software WAL observations."""
import argparse
import json
from pathlib import Path


def summarize(path):
    raw = json.loads(path.read_text())
    outcomes = raw["outcomes"]
    if sum(outcomes.values()) != raw["offered"]:
        raise ValueError(f"unreconciled offers in {path.name}")
    if raw["in_window"] + raw["drain_ok"] != outcomes.get("OK", 0):
        raise ValueError(f"unreconciled successful completions in {path.name}")
    result = {
        "arm": path.stem,
        **{name: raw[name] for name in ("backend", "rate", "duration_s", "records_per_write",
                                       "offered", "in_window", "drain_ok", "binary_sha256")},
        "outcomes": outcomes,
        "read_us": raw["timings"].get("read_us"),
        "write_us": raw["timings"].get("write_us"),
        "reopened_receipts": raw.get("reopened_receipts"),
        "expected_reopened_receipts": raw.get("expected_reopened_receipts"),
        "native_resources_after": raw.get("native_resources_after"),
    }
    before, after = raw.get("storage_bytes_before"), raw.get("storage_bytes_after")
    if before is not None and after is not None:
        result["storage_bytes_delta"] = after - before
    if raw.get("native_after"):
        pre, post = raw["native_before"][0], raw["native_after"][0]
        delta = lambda key: post[key] - pre[key]
        busy, barriers, transactions = (delta(k) for k in ("busy_ns", "barriers", "transactions"))
        single_shard = post["shards_per_barrier"][0] - pre["shards_per_barrier"][0]
        result.update(
            barriers=barriers, transactions=transactions,
            transactions_per_barrier=transactions / barriers if barriers else None,
            single_shard_barriers=single_shard, encoded_bytes=delta("bytes"),
            encoded_bytes_per_transaction=delta("bytes") / transactions if transactions else None,
            sync_busy_fraction=delta("sync_ns") / busy if busy else None,
            busy_window_fraction=busy / (raw["duration_s"] * 1e9),
            checkpoint_notices=delta("checkpoint_notices"),
            retained_bytes_before=pre["retained_bytes"], retained_bytes_after=post["retained_bytes"],
        )
    if raw["backend"] in {"sqlite", "native"}:
        reads, writes = result["read_us"], result["write_us"]
        result["local_latency_targets_met"] = bool(reads and writes and reads.get("p99", 1e12) < 3000
                                                    and writes.get("p99", 1e12) < 50000)
        result["all_offers_completed"] = outcomes.get("OK", 0) == raw["offered"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+")
    args = parser.parse_args()
    results = [summarize(path) for directory in args.directories for path in sorted(directory.glob("*.json"))]
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
