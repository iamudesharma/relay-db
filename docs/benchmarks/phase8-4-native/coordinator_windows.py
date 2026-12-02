#!/usr/bin/env python3
"""Summarize coordinator samples from authenticated runtime JSONL captures."""

import argparse
from bisect import bisect_right
import json
import math
from pathlib import Path
from statistics import correlation


def domain_delta(before, after, key):
    previous = {domain["group"]: domain["stats"] for domain in before["domains"]}
    if any(key not in domain["stats"] for domain in after["domains"]):
        return None
    return sum(
        domain["stats"][key] - previous[domain["group"]][key]
        for domain in after["domains"]
    )


def checkpoint_delta(before, after, key):
    previous = {shard["shard"]: shard["checkpoints"] for shard in before["shards"]}
    return sum(
        shard["checkpoints"][key] - previous[shard["shard"]][key]
        for shard in after["shards"]
    )


def shard_stage_delta(before, after, key):
    previous = {shard["shard"]: shard.get("execution", {}) for shard in before["shards"]}
    if any(key not in shard.get("execution", {}) for shard in after["shards"]):
        return None
    return sum(shard["execution"][key] - previous[shard["shard"]][key] for shard in after["shards"])


def millis(duration):
    return duration / 1e6 if duration is not None else None


def switch_rate(samples, times, left, right):
    before, after = [bisect_right(times, stamp) - 1 for stamp in (left, right)]
    if not 0 <= before < after:
        return None
    a, b = samples[before], samples[after]
    elapsed = (b["elapsed_ms"] - a["elapsed_ms"]) / 1000
    return (b["switches"] - a["switches"]) / elapsed


def windows(row):
    result = row["result"]
    samples = result.get("phase84_observations", result.get("phase83_observations", []))
    samples = [
        sample for sample in samples
        if sample["phase"] in ("window_start", "measuring") and sample.get("domains")
    ]
    if len(samples) < 2:
        return []
    start = samples[0]["elapsed_ms"]
    outstanding = result["outstanding_reads_writes_at_each_second_end"]
    completions = result["write"]["completions_by_second"]
    process_samples = []
    for sample in row.get("process_samples", []):
        switches = sample.get("context_switches")
        if switches is None and "voluntary_ctxt_switches" in sample:
            switches = sample["voluntary_ctxt_switches"] + sample["nonvoluntary_ctxt_switches"]
        if switches is not None:
            process_samples.append({"elapsed_ms": sample["elapsed_ms"], "switches": switches})
    process_times = [sample["elapsed_ms"] for sample in process_samples]
    measurements = []
    for before, after in zip(samples, samples[1:]):
        left, right = before["elapsed_ms"], after["elapsed_ms"]
        duration = (right - left) / 1000
        first = math.ceil((left - start) / 1000)
        last = min((right - start) // 1000, len(outstanding))
        if first >= last or duration <= 0:
            continue
        queue = [writes for _, writes in outstanding[first:last]]
        domains = len(after["domains"])
        barrier_count = domain_delta(before, after, "barriers")
        physical_sync = domain_delta(before, after, "sync_ns")
        average_domain_ns = duration * domains * 1e9
        queue_wait = domain_delta(before, after, "queue_wait_ns")
        submissions = domain_delta(before, after, "shard_submissions")
        transactions = domain_delta(before, after, "logical_transactions")
        appended = domain_delta(before, after, "appended_bytes")
        checkpoint_sync = sum(
            checkpoint_delta(before, after, key) for key in ("data_sync_ns", "metadata_sync_ns")
        )
        stages = {}
        if domain_delta(before, after, "coordinator_busy_ns") is not None:
            for stage in ("coordinator_busy", "coordinator_idle", "group_wait"):
                stages[f"{stage}_occupancy"] = (
                    domain_delta(before, after, f"{stage}_ns") / average_domain_ns
                )
            for stage in ("append", "framing", "manifest_persist", "coordinator_release", "envelope_prepare"):
                stages[f"{stage}_ms"] = millis(domain_delta(before, after, f"{stage}_ns"))
            for stage in ("prepare", "transaction_stage", "wal_serialize", "publish"):
                stages[f"shard_{stage}_ms"] = millis(shard_stage_delta(before, after, f"{stage}_ns"))
            stages["queue_to_formation_us_per_submission"] = (
                domain_delta(before, after, "queue_to_formation_ns") / (1000 * max(1, submissions))
            )
            for counter in ("pending_submissions", "preparing_envelopes", "pending_payload_bytes"):
                stages[counter] = sum(d["stats"][counter] for d in after["domains"])
        written = sum(completions.get(str(second), 0) for second in range(first, last))
        measurements.append({
            "start_ms": left - start,
            "end_ms": right - start,
            "write_outstanding_peak": max(queue),
            "write_outstanding_change": queue[-1] - queue[0],
            "write_completions_per_second": written / (last - first),
            "physical_sync_occupancy": physical_sync / average_domain_ns,
            "physical_sync_ms_per_barrier": physical_sync / (1e6 * max(1, barrier_count)),
            "queue_us_per_submission": queue_wait / (1000 * max(1, submissions)),
            "dwell_us_per_barrier": domain_delta(before, after, "dwell_ns") / (1000 * max(1, barrier_count)),
            "transactions_per_barrier": transactions / max(1, barrier_count),
            "wal_bytes_per_barrier": appended / max(1, barrier_count),
            "checkpoint_data_and_metadata_sync_ms": checkpoint_sync / 1e6,
            "checkpoints_completed": checkpoint_delta(before, after, "completed"),
            "checkpoints_forced": checkpoint_delta(before, after, "forced"),
            "pressure_writeback_ms": millis(checkpoint_delta(before, after, "pressure_writeback_ns")),
            "rotations": domain_delta(before, after, "segment_rotations"),
            "rotation_ms": domain_delta(before, after, "segment_rotation_ns") / 1e6,
            "dirty_pages": sum(shard["working_set"]["dirty_cache_pages"] for shard in after["shards"]),
            "process_context_switches_per_second": switch_rate(process_samples, process_times, left, right),
            **stages,
        })
    return measurements


def summarize(measurements):
    def corr(x, y):
        pairs = [
            (row[x], row[y]) for row in measurements if row[x] is not None and row[y] is not None
        ]
        a, b = zip(*pairs) if pairs else ([], [])
        if len(set(a)) < 2 or len(set(b)) < 2:
            return None
        return round(correlation(a, b), 3)

    sync = sorted(row["physical_sync_occupancy"] for row in measurements)
    return {
        "windows": len(measurements),
        "physical_sync_occupancy_quantiles": {
            str(p): round(sync[math.ceil(p * len(sync)) - 1], 3) for p in (0.5, 0.9, 0.95, 0.99, 1.0)
        },
        "pearson_vs_write_outstanding_peak": {
            key: corr(key, "write_outstanding_peak") for key in measurements[0]
            if key not in ("start_ms", "end_ms", "write_outstanding_peak", "write_outstanding_change")
        },
        "largest_backlog_windows": sorted(measurements, key=lambda row: row["write_outstanding_peak"], reverse=True)[:5],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", nargs="+", type=Path)
    parser.add_argument("--include-windows", action="store_true")
    arguments = parser.parse_args()
    for path in arguments.capture:
        with path.open() as source:
            for line in source:
                row = json.loads(line)
                if row["type"] != "mixed" or not (measurements := windows(row)):
                    continue
                summary = summarize(measurements)
                summary.update(
                    capture=str(path), case=row.get("configuration", {}).get("name", row.get("engine")),
                    case_index=row.get("case_index"), trial=row.get("trial"),
                )
                if arguments.include_windows:
                    summary["samples"] = measurements
                print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
