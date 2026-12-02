#!/usr/bin/env python3
"""Verify each scheduled HTTP request against the per-request trace and server counters."""

import argparse
from collections import Counter, defaultdict, deque
import csv
import gzip
import hashlib
import json
import math
from pathlib import Path


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] if values else None


def workload(trace, duration_us, lane):
    rows = [r for r in trace if int(r["write"]) == int(lane == "write")]
    ok = [r for r in rows if r["outcome"] == "OK"]
    e2e = [int(r["done_us"]) - int(r["due_us"]) for r in ok]
    return {
        "offered": len(rows), "completed": len(ok),
        "in_window": sum(int(r["done_us"]) <= duration_us for r in ok),
        "outcomes": dict(Counter(r["outcome"] for r in rows)),
        "http_status": dict(Counter(r["http_status"] for r in rows)),
        "e2e_p99_us": percentile(e2e, .99),
        "client_queue_p99_us": percentile([int(r["sent_us"]) - int(r["issued_us"]) for r in ok], .99),
        "generator_lag_p99_us": percentile([int(r["issued_us"]) - int(r["due_us"]) for r in rows], .99),
        "request_response_p99_us": percentile([int(r["done_us"]) - int(r["sent_us"]) for r in ok], .99),
        "below_50ms": sum(x < 50_000 for x in e2e),
    }


def tenant_arrivals(trace):
    recent = defaultdict(deque)
    peak = Counter()
    totals = Counter()
    rejected = Counter()
    for row in trace:
        # Each fixture tenant owns the default and named partition at adjacent
        # positions in its physical shard's grant list.
        tenant = f"{row['shard']}/{int(row['scope']) // 2}"
        due = int(row["due_us"])
        active = recent[tenant]
        while active and active[0] <= due - 1_000_000:
            active.popleft()
        active.append(due)
        peak[tenant] = max(peak[tenant], len(active))
        totals[tenant] += 1
        if row["outcome"] == "RATE_LIMITED":
            rejected[tenant] += 1
    return {"offered_by_tenant": totals, "sliding_second_max_offered_by_tenant": peak,
            "server_rate_limited_by_tenant": rejected}


def summarize(case, directory, provenance):
    name = f"{case['trial']}-{case['profile']}.csv.gz"
    with gzip.open(directory / name, "rt") as stream:
        trace = list(csv.DictReader(stream))
    if [int(r["scheduled_id"]) for r in trace] != list(range(case["offered"])):
        raise ValueError(f"{name}: missing or duplicate offered request")
    if case["offered"] != case["seconds"] * case["rate"]:
        raise ValueError(f"{name}: offered count differs from paced schedule")
    for i, r in enumerate(trace):
        if int(r["due_us"]) != i * 1_000_000 // case["rate"] or not (
            int(r["issued_us"]) <= int(r["sent_us"]) <= int(r["done_us"])
        ):
            raise ValueError(f"{name}: invalid timing at row {i}")
        if r["outcome"] == "OK" and r["http_status"] != "200":
            raise ValueError(f"{name}: successful operation has non-200 status")
    lanes = {lane: workload(trace, case["seconds"] * 1_000_000, lane) for lane in ("read", "write")}
    if lanes != case["workload"]:
        raise ValueError(f"{name}: trace disagrees with the driver summary")
    if not case["retry_verified"] and lanes["write"]["completed"]:
        raise ValueError(f"{name}: missing idempotency evidence")
    samples = case["samples"]
    valid = [s for s in samples if "total_user" in s["server"]]
    peaks = {k: max((s["server"][k] for s in samples if k in s["server"]), default=None)
             for k in ("resident_bytes", "physical_footprint_bytes")}
    result = {"profile": case["profile"], "trial": case["trial"], "seconds": case["seconds"],
              "trace_sha256": digest(directory / name), "lanes": lanes, "tenants": tenant_arrivals(trace),
              "rows_per_second_in_window": lanes["write"]["in_window"] * 32 / case["seconds"],
              "drain_us": case["final_drain_us"], "idempotent_retry": case["retry_verified"],
              "client_outstanding_max_sampled": max(s["outstanding"] for s in samples),
              "client_queue_max_sampled": max(s["client_queue"] for s in samples),
              "server_memory_peak_sampled": peaks, "server_cpu_samples": len(valid),
              "sqlite_vfs_sync": dict(zip(case["sqlite_vfs_sync"]["columns"],
                                          case["sqlite_vfs_sync"]["total"], strict=True))}
    if len(valid) >= 2:
        first, last = valid[0], valid[-1]
        numer, denom = provenance["machine_clock_ns_per_mach_tick"]
        seconds = (last["t_us"] - first["t_us"]) / 1_000_000
        # PROC_PIDTASKINFO exports total task CPU in Mach absolute time units.
        cpu = sum(last["server"][k] - first["server"][k] for k in ("total_user", "total_system"))
        result["server_cpu_sample_span_s"] = seconds
        result["server_cpu_mean_cores"] = cpu * numer / denom / 1e9 / seconds
    if case["after"]["domains"]:
        if len(case["after"]["domains"]) != 1 or len(case["before"]["domains"]) != 1:
            raise ValueError(f"{name}: expected a single shared durability domain")
        before, after = (case[k]["domains"][0]["stats"] for k in ("before", "after"))
        counters = {k: after[k] - before[k] for k in (
            "logical_transactions", "barriers", "sync_ns", "coordinator_busy_ns", "appended_bytes",
            "segment_file_syncs", "manifest_file_syncs", "data_file_syncs", "directory_syncs",
            "failed_groups", "rejected_groups")}
        # The physical counters start before admission and finish following the final drain.
        span = case["after"]["elapsed_ms"] - case["before"]["elapsed_ms"]
        if span <= 0:
            raise ValueError(f"{name}: invalid server sample interval")
        counters["server_counter_span_ms"] = span
        counters["coordinator_busy_pct"] = 100 * counters["coordinator_busy_ns"] / (span * 1e6)
        counters["commit_sync_pct"] = 100 * counters["sync_ns"] / (span * 1e6)
        result["native"] = counters
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture_directory", type=Path)
    parser.add_argument("release_provenance", type=Path)
    args = parser.parse_args()
    directory = args.capture_directory
    provenance = json.loads(args.release_provenance.read_text())
    with (directory / "results.jsonl").open() as stream:
        header = json.loads(next(stream))
        if header["binary_sha256"] != provenance["private_binary_sha256"]:
            raise ValueError("transport binary hash differs from the recorded private executable")
        for line in stream:
            print(json.dumps(summarize(json.loads(line), directory, provenance), sort_keys=True))


if __name__ == "__main__":
    main()
