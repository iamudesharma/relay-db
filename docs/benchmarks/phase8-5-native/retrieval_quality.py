#!/usr/bin/env python3
"""Summarize authenticated voice workflows and verify the originating release."""

import argparse
from collections import Counter
from hashlib import file_digest
import json
from pathlib import Path


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def latency_ms(workers, stage):
    bins = Counter()
    for worker in workers:
        histogram = worker["latency"].get(stage)
        if histogram is None:
            continue
        counts = dict(histogram["buckets"])
        if sum(counts.values()) != histogram["samples"]:
            raise ValueError(f"{stage}: sample count differs from histogram")
        bins.update(counts)
    if not bins:
        return None
    rank = (99 * sum(bins.values()) + 99) // 100
    seen = 0
    for index, count in sorted(bins.items()):
        seen += count
        if seen >= rank:
            base = 1 << (index // 16)
            upper_ns = base + (1 + index % 16) * max(1, base // 16) - 1
            return upper_ns / 1e6


def summarize(row, binary_hash):
    if row["type"] == "failure":
        return row
    if row["type"] != "run" or not row["configuration"].get("hybrid_support_fixture"):
        raise ValueError("expected a completed Phase 8.5 hybrid support benchmark")
    result = {"mode": row["mode"], "profile": row["profile"], "trial": row["trial"],
              "binary_sha256": binary_hash, "seconds": row["seconds"],
              "peak_rss_bytes": row["process_peak_rss_bytes"]}
    for lane in ("voice", "model"):
        workers = [w["result"] for w in row["workers"] if w["workload"] == lane]
        if not workers:
            continue
        stages = ("workflow", "finalize", "voice_hybrid_support", "voice_graph_context",
                  "voice_historical_context", "voice_exact_context", "context_assembly",
                  "replay") if lane == "voice" else (
                      "workflow", "bulk_commit", "graph", "exact_vector", "indexed_overflow")
        counters = ("attempts", "in_window", "drain", "errors", "overloaded_workflows",
                    "verified_support_retrievals", "optional_support_misses",
                    "verified_contexts", "optional_context_misses")
        totals = {key: sum(w[key] for w in workers) for key in counters}
        if totals["attempts"] != sum(totals[key] for key in ("in_window", "drain", "errors")):
            raise ValueError(f"{lane}: workflow accounting mismatch")
        result[lane] = {**totals, "p99_ms_including_drain":
                        {key: latency_ms(workers, key) for key in stages}}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("capture", type=Path, nargs="+")
    args = parser.parse_args()
    executable = digest(args.binary)
    for path in args.capture:
        with path.open() as handle:
            header = json.loads(next(handle))
            if header["binary_sha256"] != executable:
                raise ValueError(f"{path}: executable fingerprint mismatch")
            for name, expected in header["source_sha256"].items():
                if digest(args.source / name) != expected:
                    raise ValueError(f"{path}: source fingerprint mismatch for {name}")
            for line in handle:
                print(json.dumps({"capture": str(path), **summarize(json.loads(line), executable)}))


if __name__ == "__main__":
    main()
