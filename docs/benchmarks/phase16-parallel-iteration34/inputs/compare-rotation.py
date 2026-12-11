"""Compare shared-WAL rotation counters from matched capacity captures."""

import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import median


BASELINE = Path("docs/benchmarks/phase16-parallel-iteration33/sustained")
TIMES = ("rotation_ns", "manifest_persist_ns", "rotation_minus_manifest_ns")
SYNCS = ("manifest_file_syncs", "segment_file_syncs", "directory_syncs", "data_file_syncs")
ROTATION_SYNC_COUNTS = ("manifest_file_syncs", "directory_syncs")
WORKLOAD = ("backend", "duration_s", "rate", "wal_mode", "shards", "user_partition_count",
            "workers", "queue_limit", "records_per_write", "tenant_policy", "group_us")


def diagnostics(groups):
    group, = groups
    return group["group_diagnostics"]


def deltas(before, after, names):
    return {key: after[key] - before[key] for key in names if key in before and key in after}


def describe(rows):
    summary = {"intervals": len(rows)}
    if rows:
        for field in TIMES:
            worst = max(rows, key=lambda row: row[field])
            summary[field] = {
                "median_ms": median(row[field] for row in rows) / 1_000_000,
                "max_ms": worst[field] / 1_000_000,
                "max_active_s_bracket": worst["active_s_bracket"],
                "max_active_segment": worst["active_segment"],
            }
    return summary


def traced_successors(arm):
    path = arm / "compact.wal-stalls.json"
    if not path.is_file():
        return None
    with path.open() as stream:
        coverage = json.load(stream)["coverage"]
    if not coverage["successor_events_available"]:
        return None
    failed = coverage["successor_workers_failed"]
    return {
        "recorded_successful_preparations": coverage["successor_workers"] - failed,
        "recorded_failed_preparations": failed,
        "dropped_trace_records": coverage["trace_dropped_records"],
    }


def reduce_capture(arm):
    with (arm / "compact.json").open() as stream:
        fixture = json.load(stream)
    origin = fixture["start_active_ns"]
    preceding = None
    excluded = Counter()
    rows = []
    with (arm / "compact.timeline.jsonl").open() as timeline:
        for line in timeline:
            sample = json.loads(line)
            current = diagnostics(sample["native"])
            active_s = (sample["active_ns"] - origin) / 1_000_000_000
            if current["active_segment"] != current["rotations"]:
                excluded["sample_active_segment_ahead_of_rotations"] += 1
                continue
            prior, preceding = preceding, (active_s, current)
            if prior is None:
                continue
            previous_s, previous = prior
            delta = deltas(previous, current, ("rotations", "reclaimed_segments", *TIMES[:2],
                                               *ROTATION_SYNC_COUNTS))
            if delta["rotations"] == 0:
                if (delta["rotation_ns"] or delta["manifest_persist_ns"] or delta["reclaimed_segments"]
                        or delta.get("manifest_file_syncs", 0)):
                    excluded["interval_manifest_reclaim_or_rotation_time_without_rotation"] += 1
                continue
            if delta["rotations"] != 1:
                excluded["interval_with_multiple_rotations"] += 1
                continue
            if delta["reclaimed_segments"] not in (0, 1) or delta.get("manifest_file_syncs", 1) != 1:
                excluded["interval_with_unattributed_manifest_or_reclaim"] += 1
                continue
            if not 0 < delta["manifest_persist_ns"] <= delta["rotation_ns"]:
                excluded["interval_with_partially_observed_timing"] += 1
                continue
            rows.append({**delta, "active_s_bracket": [previous_s, active_s],
                         "active_segment": current["active_segment"],
                         "rotation_minus_manifest_ns": delta["rotation_ns"] - delta["manifest_persist_ns"]})

    before = diagnostics(fixture["native_before"])
    after = diagnostics(fixture["native_after"])
    totals = deltas(before, after, ("rotations", "reclaimed_segments", *SYNCS))
    before_group, = fixture["native_before"]
    after_group, = fixture["native_after"]
    totals["successful_commit_barriers"] = after_group["barriers"] - before_group["barriers"]
    syncs_by_rotation = Counter(tuple(row[field] for field in ROTATION_SYNC_COUNTS)
                                 for row in rows if all(field in row for field in ROTATION_SYNC_COUNTS))
    identities = {}
    if "manifest_file_syncs" in totals:
        identities["manifest_file_syncs_minus_rotations"] = totals["manifest_file_syncs"] - totals["rotations"]
    if "segment_file_syncs" in totals and fixture["fixture_exit"] == 0:
        # A successful commit barrier syncs one segment file. The same
        # counter also counts prepared headers and syncs from tail repair.
        non_barrier = totals["segment_file_syncs"] - totals["successful_commit_barriers"]
        identities["segment_file_syncs_minus_successful_commit_barriers"] = non_barrier
        if all(field in totals for field in ROTATION_SYNC_COUNTS):
            identities["directory_syncs_minus_manifest_and_non_barrier_segment_syncs"] = (
                totals["directory_syncs"] - totals["manifest_file_syncs"] - non_barrier)
    return {
        "capture": str(arm),
        "binary_sha256": fixture["binary_sha256"],
        "workload": {key: fixture[key] for key in WORKLOAD},
        "clock_qualified": fixture["clock_qualified"],
        "reopened_receipts": fixture["reopened_receipts"],
        "fixture_counter_deltas": totals,
        "sync_counter_identities": identities,
        "successor_worker_trace": traced_successors(arm),
        "excluded": dict(excluded),
        "all_isolated_rotations": describe(rows),
        "rotations_with_one_reclaim": describe([row for row in rows if row["reclaimed_segments"] == 1]),
        "rotations_with_no_reclaim": describe([row for row in rows if row["reclaimed_segments"] == 0]),
        "isolated_rotation_interval_sync_histogram": [
            dict(zip((*ROTATION_SYNC_COUNTS, "intervals"), (*sync_counts, count)))
            for sync_counts, count in sorted(syncs_by_rotation.items())
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path, nargs="?")
    parser.add_argument("--baseline", type=Path, default=BASELINE)
    args = parser.parse_args()
    baseline = reduce_capture(args.baseline)
    result = {"baseline": baseline}
    if args.candidate is not None:
        candidate = reduce_capture(args.candidate)
        result["candidate"] = candidate
        result["workload_matches"] = baseline["workload"] == candidate["workload"]
        old = baseline["rotations_with_one_reclaim"]
        new = candidate["rotations_with_one_reclaim"]
        if result["workload_matches"] and old["intervals"] and new["intervals"]:
            result["candidate_minus_baseline_one_reclaim_ms"] = {
                field: {metric: new[field][metric] - old[field][metric] for metric in ("median_ms", "max_ms")}
                for field in TIMES
            }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
