#!/usr/bin/env python3
"""Attribute sampled Native WAL sync intervals to contemporaneous I/O phases."""

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path

from analyze_native_checkpoint_wal_i21 import as_intervals, checkpoint_phases, valid_span
from analyze_native_writeback_i17 import stats
from analyze_native_writes_i16 import load_rows
from summarize_wal_timeline_i14 import SYNC_BOUNDS_US


SECOND_NS = 1_000_000_000
WINDOW_NS = 10 * SECOND_NS
DEFAULT_THRESHOLD_NS = 16_000_000
PHASES = {
    "preparation": "checkpoint_preparation",
    "data_sync": "checkpoint_data_sync",
    "metadata_sync": "checkpoint_metadata_sync",
}
SUCCESSOR = "successor_worker"
UNKNOWN_CHECKPOINT = "checkpoint_timestamps_unavailable"
SYNC_BOUNDS_NS = tuple(bound * 1_000 for bound in SYNC_BOUNDS_US)


def count_barriers(summary, key):
    domains = summary.get(key)
    return sum(domain["barriers"] for domain in domains) if domains is not None else None


def latency_stats(values):
    result = stats(values)
    n = result["samples"]
    return {"latency_ns": result, "p99_has_100_samples": n >= 100,
            "observations_above_p99_rank": n // 100}


def io_phases(checkpoints, successors):
    spans = {name: [] for name in (*PHASES.values(), SUCCESSOR, UNKNOWN_CHECKPOINT)}
    for event in checkpoints:
        if event.get("checkpoint_detail"):
            phases = checkpoint_phases(event)
            for phase, name in PHASES.items():
                spans[name].append(phases[phase])
        else:
            spans[UNKNOWN_CHECKPOINT].append(valid_span(event["started_ns"], event["finished_ns"]))
    spans[SUCCESSOR] = [valid_span(event["started_ns"], event["finished_ns"]) for event in successors]
    return {name: as_intervals(intervals) for name, intervals in spans.items()}


def wal_overlap(record, phases, origin):
    start, stop = record["sync_started_ns"], record["sync_finished_ns"]
    overlaps = {name: index.overlap(start, stop) for name, index in phases.items()}
    offset = start - origin
    last_offset = stop - origin - 1
    return {
        "barrier_number": record.get("barrier_number"),
        "sync_started_ns": start,
        "sync_finished_ns": stop,
        "start_offset_ns": offset,
        "finish_offset_ns": stop - origin,
        "physical_sync_ns": stop - start,
        "start_second": offset // SECOND_NS,
        "last_overlapping_second": last_offset // SECOND_NS,
        "ten_second_window_index": offset // WINDOW_NS,
        "last_overlapping_ten_second_window_index": last_offset // WINDOW_NS,
        "bytes": record["bytes"],
        "shards": [member["shard"] for member in record["members"]],
        "rotation_ns_before_sync": record["rotation_ns"],
        "reclaim_ns_before_sync": record["reclaim_ns"],
        "active_at_sync_start": [name for name, index in phases.items() if index.overlap(start, start + 1)],
        "overlap_ns_by_phase": {name: overlap for name, overlap in overlaps.items() if overlap},
    }


def phase_cohorts(events, field, threshold):
    by_state = defaultdict(list)
    by_phase = defaultdict(list)
    for event in events:
        phases = event[field]
        elapsed = event["physical_sync_ns"]
        by_state["+".join(phases) or "none_observed"].append(elapsed)
        for phase in phases:
            by_phase[phase].append(elapsed)

    def cohorts(groups):
        return {key: {**latency_stats(values), "over_threshold": sum(v > threshold for v in values)}
                for key, values in sorted(groups.items())}

    return {"by_phase_set": cohorts(by_state), "by_phase": cohorts(by_phase)}


def group_stalls(events, first_field, last_field=None):
    buckets = defaultdict(list)
    for event in events:
        first = event[first_field]
        last = event[last_field] if last_field is not None else first
        for key in range(first, last + 1):
            buckets[key].append(event)
    return {key: {"count": len(rows), "max_physical_sync_ns": max(row["physical_sync_ns"] for row in rows)}
            for key, rows in sorted(buckets.items())}


def reconcile_windows(stall_starts, stall_overlaps, report, summary):
    for field in ("binary_sha256", "offered", "duration_s", "clock_qualified"):
        if report.get(field) != summary.get(field):
            raise ValueError(f"sustained report does not match capture for {field}")
    if len(report["windows"]) != summary["duration_s"] // 10:
        raise ValueError("sustained report does not cover every ten-second window")
    missed = set(report["missed_window_indices"])
    rows = []
    for index, window in enumerate(report["windows"]):
        if window["start_s"] != index * 10:
            raise ValueError("sustained report has an invalid ten-second window start")
        rows.append({"index": index, "start_s": window["start_s"], "write_p99_us": window["write_p99_us"],
                     "missed_write_p99_target": index in missed,
                     "wal_stall_starts": stall_starts.get(index, {}).get("count", 0),
                     "wal_stalls_overlapping_window": stall_overlaps.get(index, {}).get("count", 0),
                     "max_overlapping_wal_stall_ns": stall_overlaps.get(index, {}).get("max_physical_sync_ns")})
    return rows


def trace_selection(end, barriers, origin, stop):
    sparse = end.get("mode") == "wal_stalls"
    threshold = end["wal_stall_threshold_ns"] if sparse else DEFAULT_THRESHOLD_NS
    stride = end["wal_sample_stride"] if sparse else 1
    filtered = end["filtered_wal"] if sparse else 0
    retains_maintenance = sparse and end.get("wal_coordinator_maintenance", False)
    if threshold <= 0 or stride <= 0 or filtered < 0:
        raise ValueError("invalid WAL trace sampling configuration")
    started = []
    observed_numbers = set()
    for row in barriers:
        start, finish = row["sync_started_ns"], row["sync_finished_ns"]
        if finish <= start:
            raise ValueError("WAL trace contains an invalid physical sync interval")
        if not origin <= start < stop:
            continue
        if sparse:
            number = row["barrier_number"]
            if number <= 0 or number in observed_numbers:
                raise ValueError("sparse WAL trace contains a duplicate or invalid barrier number")
            observed_numbers.add(number)
            maintenance = retains_maintenance and (row["rotation_ns"] or row["reclaim_ns"])
            if finish - start <= threshold and number % stride != 0 and not maintenance:
                raise ValueError("sparse WAL trace contains a row outside its selection criteria")
        started.append(row)
    control = [row for row in started if not sparse or row["barrier_number"] % stride == 0]
    numbers = sorted(observed_numbers)
    expected_control = numbers[-1] // stride - (numbers[0] - 1) // stride if numbers else None
    return started, control, {
        "mode": "wal_stalls" if sparse else "full_trace",
        "threshold_ns_exclusive": threshold,
        "control_stride": stride,
        "retains_coordinator_maintenance": retains_maintenance,
        "control_method": "barrier_number modulo stride" if sparse else "all captured barriers",
        "control_expected_within_observed_barrier_number_range": expected_control,
        "control_missing_within_observed_barrier_number_range": (
            expected_control - len(control) if expected_control is not None else None
        ),
        "filtered_wal_full_trace": filtered,
        "commit_records_enabled": end.get("commit_records"),
    }


def fixture_barrier_accounting(summary, wal, selection, dropped):
    before, after = (summary.get(key) or [] for key in ("native_before", "native_after"))
    if selection["mode"] != "wal_stalls" or len(before) != 1 or len(after) != 1:
        return None
    old, new = before[0], after[0]
    if (old.get("group"), old.get("shards")) != (new.get("group"), new.get("shards")):
        return None
    first, last = old["barriers"], new["barriers"]
    stride = selection["control_stride"]
    threshold = selection["threshold_ns_exclusive"]
    inside = [row for row in wal if first < row["barrier_number"] <= last]
    outside = len(wal) - len(inside)
    numbers = {row["barrier_number"] for row in inside}
    expected_control = last // stride - first // stride
    controls = sum(number % stride == 0 for number in numbers)
    trace_total = len(wal) + selection["filtered_wal_full_trace"]
    old_hist, new_hist = (row.get("group_diagnostics", {}).get("commit_sync_histogram") for row in (old, new))
    histogram = None
    if threshold in SYNC_BOUNDS_NS and old_hist is not None and new_hist is not None:
        bounds = (*SYNC_BOUNDS_NS, None)
        if len(old_hist) != len(bounds) or len(new_hist) != len(bounds):
            raise ValueError("fixture sync histogram does not match known bucket bounds")
        delta = [new_value - old_value for old_value, new_value in zip(old_hist, new_hist)]
        tail_index = SYNC_BOUNDS_NS.index(threshold) + 1
        retained_tail = Counter(bisect_left(SYNC_BOUNDS_NS, row["sync_finished_ns"] - row["sync_started_ns"])
                                for row in inside if row["sync_finished_ns"] - row["sync_started_ns"] > threshold)
        histogram = {
            "all_bins_match_counter_delta": sum(delta) == last - first and min(delta) >= 0,
            "over_threshold_expected": sum(delta[tail_index:]),
            "over_threshold_observed_within_counter_range": sum(retained_tail.values()),
            "every_over_threshold_bin_matches": all(delta[i] == retained_tail[i]
                                                      for i in range(tail_index, len(bounds))),
        }

    # These counters bracket serving and drain. The footer is process-wide, so
    # shutdown or receipt reopen could add records that cannot be attributed
    # to the original serving interval. Filtered records have no timestamps.
    return {
        "scope": "native_before to native_after, including drain",
        "expected_fixture_barriers": last - first,
        "process_wal_retained_plus_filtered": trace_total,
        "process_total_minus_fixture_barriers": trace_total - (last - first),
        "retained_outside_fixture_counter_range": outside,
        "duplicate_retained_barrier_numbers_in_counter_range": len(inside) - len(numbers),
        "expected_fixture_controls": expected_control,
        "retained_fixture_controls": controls,
        "histogram": histogram,
        "exact_counter_and_histogram_match": (
            dropped == 0 and trace_total == last - first and outside == 0
            and len(inside) == len(numbers) and controls == expected_control
            and histogram is not None and histogram["all_bins_match_counter_delta"]
            and histogram["every_over_threshold_bin_matches"]
        ),
    }


def summarize(summary, native, sustained_report=None):
    if not native or native[-1]["kind"] != "end":
        raise ValueError("incomplete Native trace")
    rows = defaultdict(list)
    for record in native[:-1]:
        kind = record["kind"]
        if kind not in ("wal", "commit", "maintenance", "wal_successor"):
            raise ValueError(f"unrecognized Native record {kind}")
        rows[kind].append(record)

    origin = summary["start_active_ns"]
    stop = origin + summary["duration_s"] * SECOND_NS
    checkpoints = [event for event in rows["maintenance"] if event["operation"] != "idle_writeback"]
    successors = rows["wal_successor"]
    phases = io_phases(checkpoints, successors)
    started, control, selection = trace_selection(native[-1], rows["wal"], origin, stop)
    threshold = selection["threshold_ns_exclusive"]
    control_events = [wal_overlap(row, phases, origin) for row in control]
    stalls = [wal_overlap(row, phases, origin) for row in started
              if row["sync_finished_ns"] - row["sync_started_ns"] > threshold]
    stalls.sort(key=lambda row: (row["start_offset_ns"], row["barrier_number"] or 0))
    stall_starts = group_stalls(stalls, "ten_second_window_index")
    stall_overlaps = group_stalls(stalls, "ten_second_window_index", "last_overlapping_ten_second_window_index")
    longest = sorted(stalls, key=lambda row: -row["physical_sync_ns"])
    stall_durations = [row["physical_sync_ns"] for row in stalls]
    coverage = {
        "clock_qualified": summary.get("clock_qualified"),
        "clock_name": summary.get("active_clock"),
        "start_active_ns": origin,
        "stop_active_ns": stop,
        "trace_dropped_records": native[-1]["dropped"],
        "wal_records_accounted_before_window_filter": len(rows["wal"]) + selection["filtered_wal_full_trace"],
        "trace_records_by_kind": dict(sorted(Counter(row["kind"] for row in native[:-1]).items())),
        "checkpoints_with_phase_timestamps": sum(bool(row.get("checkpoint_detail")) for row in checkpoints),
        "checkpoints_without_phase_timestamps": sum(not row.get("checkpoint_detail") for row in checkpoints),
        "successor_events_available": bool(successors) or selection["mode"] == "wal_stalls",
        "successor_workers": len(successors),
        "successor_workers_failed": sum(not row["succeeded"] for row in successors),
        "observed_wal_syncs_starting_in_window": len(started),
        "observed_wal_syncs_starting_outside_window": len(rows["wal"]) - len(started),
        "first_observed_wal_sync_start_offset_ns": min(
            (row["sync_started_ns"] - origin for row in started), default=None),
        "last_observed_wal_sync_finish_offset_ns": max(
            (row["sync_finished_ns"] - origin for row in started), default=None),
        "fixture_barriers_before_load": count_barriers(summary, "native_before"),
        "fixture_barriers_after_drain": count_barriers(summary, "native_after"),
        "fixture_barrier_accounting": fixture_barrier_accounting(
            summary, rows["wal"], selection, native[-1]["dropped"]),
    }
    result = {
        "coverage": coverage,
        "selection": selection,
        "control": {
            "all": latency_stats([row["physical_sync_ns"] for row in control_events]),
            "at_start": phase_cohorts(control_events, "active_at_sync_start", threshold),
            "inclusive_overlap": phase_cohorts(control_events, "overlap_ns_by_phase", threshold),
        },
        "stalls": {
            "all": latency_stats(stall_durations),
            "at_start": phase_cohorts(stalls, "active_at_sync_start", threshold),
            "inclusive_overlap": phase_cohorts(stalls, "overlap_ns_by_phase", threshold),
            "by_start_second": group_stalls(stalls, "start_second"),
            "by_overlapping_second": group_stalls(stalls, "start_second", "last_overlapping_second"),
            "by_start_ten_second_window": stall_starts,
            "by_overlapping_ten_second_window": stall_overlaps,
            "largest": longest[:10],
            "largest_without_observed_io_phase_overlap": [
                row for row in longest if not row["overlap_ns_by_phase"]
            ][:10],
            "events": stalls,
        },
    }
    if sustained_report is not None:
        result["ten_second_write_windows"] = reconcile_windows(stall_starts, stall_overlaps, sustained_report, summary)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path, help="capacity capture prefix")
    parser.add_argument("--sustained-report", type=Path,
                        help="attach the same run's window audit from analyze_native_sustained_i19.py")
    args = parser.parse_args()
    summary = json.loads(args.prefix.with_suffix(".json").read_text())
    trace = load_rows(args.prefix.with_suffix(".native-trace.jsonl"))
    sustained = json.loads(args.sustained_report.read_text()) if args.sustained_report else None
    print(json.dumps(summarize(summary, trace, sustained), indent=2))


if __name__ == "__main__":
    main()
