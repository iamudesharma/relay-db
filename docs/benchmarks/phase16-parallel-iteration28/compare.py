#!/usr/bin/env python3
"""Validate and compare two matched Native capacity captures."""

import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path


SECOND_NS = 1_000_000_000
WINDOW_S = 10
TARGET_US = 50_000
WAL_TRACE_THRESHOLD_NS = 16_000_000
COMMIT_STAGE_THRESHOLD_NS = 8_000_000
COMMIT_WALL_THRESHOLD_NS = 32_000_000
WORKLOAD = {
    "backend": "native",
    "rate": 1300,
    "shards": 4,
    "organization_count": 32,
    "user_partition_count": 32,
    "records_per_write": 32,
    "tenant_policy": 0,
    "wal_mode": "compact",
    "group_us": 0,
    "prepared_compact": False,
    "early_document_encoding": False,
    "wal_stall_trace": True,
}
MATCH_FIELDS = ("duration_s", "active_clock", "workers", "queue_limit", "lateness_limit_us")
TURN_FIELDS = ("write_turns", "write_turn_wait_ns", "max_write_turn_ns")


def read(path):
    return json.loads(path.read_bytes())


def require(condition, context):
    if not condition:
        raise ValueError(context)


def window_report(capture, explicit):
    if explicit is not None:
        return explicit
    paths = (capture / "window-report.json", capture / "windows.json",
             capture.parent / "sustained-report.json")
    for path in paths:
        if path.is_file():
            return path
    raise ValueError(f"{capture}: pass the path to its I19 window report")


def interval(detail, name):
    start = detail.get(f"{name}_started_ns")
    finish = detail.get(f"{name}_finished_ns")
    if start is None or finish is None:
        return None
    require(start <= finish, f"inverted checkpoint interval: {name}")
    return start, finish


def statistics(values):
    if not values:
        return {"samples": 0}
    ordered = sorted(values)
    return {
        "samples": len(ordered),
        **{f"p{p}": ordered[(p * len(ordered) + 99) // 100 - 1] for p in (50, 95, 99)},
        "max": ordered[-1],
    }


def dirty_flush_concurrency(flushes, origin, stop):
    boundaries = Counter()
    recorded = 0
    for start, finish, _ in flushes:
        left, right = max(start, origin), min(finish, stop)
        if left < right:
            boundaries[left] += 1
            boundaries[right] -= 1
            recorded += 1
    elapsed_by_concurrency = Counter()
    active = 0
    previous = origin
    for time, change in sorted(boundaries.items()):
        if active:
            elapsed_by_concurrency[active] += time - previous
        active += change
        previous = time
    require(active == 0, "unclosed dirty-flush span")
    return {
        "scope": "background dirty-flush wall spans intersecting the active offer window, including waits between turns",
        "spans": recorded,
        "peak_concurrent_spans": max(elapsed_by_concurrency, default=0),
        "elapsed_ns_by_concurrent_span_count": dict(sorted(elapsed_by_concurrency.items())),
        "elapsed_with_two_or_more_spans_ns": sum(elapsed for count, elapsed in elapsed_by_concurrency.items()
                                                 if count >= 2),
    }


def record_write_turns(dirty, turn_values, turn_coverage, capture):
    pages = dirty.get("pages", 0)
    turn_coverage["with_page_output"] += pages > 0
    fields = [name for name in TURN_FIELDS if name in dirty]
    if not fields:
        return
    require(len(fields) == len(TURN_FIELDS), f"{capture}: incomplete write-turn instrumentation")
    turn_coverage["with_turn_fields"] += 1
    turn_coverage["with_page_output_and_turn_fields"] += pages > 0
    turns, wait_ns, max_turn_ns = (dirty[name] for name in TURN_FIELDS)
    require(all(type(value) is int and value >= 0 for value in (turns, wait_ns, max_turn_ns)),
            f"{capture}: invalid write-turn counters")
    if not turns:
        require(wait_ns == max_turn_ns == 0, f"{capture}: time reported without write turns")
        return
    require(pages > 0 and turns <= dirty["positioned_writes"]
            and wait_ns + max_turn_ns <= dirty["elapsed_ns"]
            and wait_ns + dirty["positioned_write_ns"] <= dirty["elapsed_ns"]
            and dirty["positioned_write_ns"] <= turns * max_turn_ns,
            f"{capture}: inconsistent write-turn accounting")
    turn_coverage["with_active_write_turns"] += 1
    for name in TURN_FIELDS:
        turn_values[name].append(dirty[name])


def write_turn_summary(values, coverage):
    return {
        "scope": "successful active-window background checkpoints; phase distributions include flushes with admitted turns",
        "coverage": dict(coverage),
        "every_flush_with_page_output_has_active_turns": (
            coverage["with_page_output"] > 0
            and coverage["with_page_output"] == coverage["with_active_write_turns"]
        ),
        "totals": {
            "write_turns": sum(values["write_turns"]),
            "write_turn_wait_ns": sum(values["write_turn_wait_ns"]),
            "max_write_turn_ns": max(values["max_write_turn_ns"], default=None),
        },
        "per_flush": {name: statistics(values[name]) for name in TURN_FIELDS},
        "interpretation": "Turn durations are aggregated per flush; they carry no start and finish timestamps for individual turns.",
    }


def dirty_flush_wal_overlap(flushes, stalls, origin):
    overlaps = []
    for stall in stalls:
        start, finish = stall["sync_started_ns"], stall["sync_finished_ns"]
        intersections = sorted(
            (max(start, left), min(finish, right), shard)
            for left, right, shard in flushes if start < right and left < finish
        )
        # Flush spans can overlap while one shard waits for its next turn.
        # Count their union once within a physical WAL sync.
        overlap_ns, covered_until = 0, start
        for left, right, _ in intersections:
            overlap_ns += max(0, right - max(left, covered_until))
            covered_until = max(covered_until, right)
        overlaps.append({
            "barrier_number": stall["barrier_number"],
            "physical_sync_ns": finish - start,
            "start_offset_ns": start - origin,
            "finish_offset_ns": finish - origin,
            "dirty_flush_overlap_ns": overlap_ns,
            "dirty_flush_intersections": [
                {"shard": shard, "start_offset_ns": left - origin, "finish_offset_ns": right - origin}
                for left, right, shard in intersections
            ],
        })

    def summarize(minimum_ns):
        matches = [row for row in overlaps if row["physical_sync_ns"] > minimum_ns]
        amounts = [row["dirty_flush_overlap_ns"] for row in matches]
        return {
            "physical_syncs": len(matches),
            "physical_syncs_overlapping_dirty_flush": sum(value > 0 for value in amounts),
            "summed_overlap_ns": sum(amounts),
            "max_overlap_ns": max(amounts, default=0),
        }

    longest = sorted(overlaps, key=lambda row: -row["physical_sync_ns"])
    return {
        "scope": "physical WAL syncs starting in the active offer window against recorded background-checkpoint dirty flushes",
        "interpretation": "Flush wall spans include waits between write turns. Intersections establish phase concurrency only.",
        "physical_syncs_above_16_ms": summarize(WAL_TRACE_THRESHOLD_NS),
        "physical_syncs_above_50_ms": summarize(50_000_000),
        "longest_physical_syncs": longest[:10],
        "events_above_50_ms": [row for row in longest if row["physical_sync_ns"] > 50_000_000],
    }


def commit_record(row, origin):
    queued, start, wal_start, wal_end, finish = (
        row[name] for name in ("queued_ns", "started_ns", "wal_started_ns", "wal_finished_ns", "finished_ns")
    )
    require(queued <= start <= wal_start <= wal_end <= finish, "inverted commit timestamps")
    durations = {
        "queue_ns": start - queued,
        "wall_ns": finish - start,
        "before_wal_ns": wal_start - start,
        "wal_wait_ns": wal_end - wal_start,
        "after_wal_ns": finish - wal_end,
        **{key: row[key] for key in ("prepare_ns", "stage_ns", "serialize_ns", "checkpoint_wait_ns",
                                     "writeback_ns", "publish_ns")},
    }
    return {
        "shard": row["shard"],
        "first_sequence": row["first_sequence"],
        "transactions": row["transactions"],
        "start_offset_ns": start - origin,
        "wal_start_offset_ns": wal_start - origin,
        "finish_offset_ns": finish - origin,
        **durations,
    }


def summarize_commit_records(records, tail, selection, active_span, focus_start_s):
    traced = tail.get("commit_records", False)
    require(traced == selection.get("commit_records_enabled", False), "commit trace footer disagrees with WAL reducer")
    if not traced:
        require(not records, "unexpected commit records without sparse commit telemetry")
        return {"available": False}
    require(tail.get("commit_stage_threshold_ns") == COMMIT_STAGE_THRESHOLD_NS
            and tail.get("commit_wall_threshold_ns") == COMMIT_WALL_THRESHOLD_NS,
            "unexpected sparse commit selection")

    def stage(record):
        return record["stage_ns"] > COMMIT_STAGE_THRESHOLD_NS

    def wall(record):
        return record["wall_ns"] > COMMIT_WALL_THRESHOLD_NS

    require(all(stage(record) or wall(record) for record in records), "commit retained below both trace thresholds")
    require(len({(record["shard"], record["first_sequence"]) for record in records}) == len(records),
            "duplicate trace record for a shard commit group")
    active = [record for record in records if 0 <= record["start_offset_ns"] < active_span]
    focus_start = focus_start_s * SECOND_NS
    focus_stop = focus_start + WINDOW_S * SECOND_NS
    focus = [record for record in records
             if record["start_offset_ns"] < focus_stop and focus_start < record["finish_offset_ns"]]

    def summarize(group):
        phases = ("queue_ns", "wall_ns", "before_wal_ns", "wal_wait_ns", "after_wal_ns", "prepare_ns",
                  "stage_ns", "serialize_ns", "checkpoint_wait_ns", "writeback_ns", "publish_ns")
        return {
            "records": len(group),
            "transactions": sum(record["transactions"] for record in group),
            "stage_above_threshold": sum(map(stage, group)),
            "wall_above_threshold": sum(map(wall, group)),
            "above_both": sum(stage(record) and wall(record) for record in group),
            "phase_ns": {name: statistics([record[name] for record in group]) for name in phases},
            "longest_stage_groups": sorted(group, key=lambda row: -row["stage_ns"])[:10],
            "longest_wall_groups": sorted(group, key=lambda row: -row["wall_ns"])[:10],
        }

    return {
        "available": True,
        "stage_threshold_ns_exclusive": COMMIT_STAGE_THRESHOLD_NS,
        "wall_threshold_ns_exclusive": COMMIT_WALL_THRESHOLD_NS,
        "retained_all_scopes": len(records),
        "starting_outside_active_window": len(records) - len(active),
        "active_window": summarize(active),
        "focus_window_overlaps": {"start_s": focus_start_s, "end_s": focus_start_s + WINDOW_S, **summarize(focus)},
        "interpretation": "Phase distributions cover retained successful commit groups. Group start marks the beginning "
                          "of staging; stage duration excludes preparation callbacks. Offsets are not HTTP request joins.",
    }


def read_payload_reuses(before, after):
    counters = ("read_payload_reuses", "data_vfs_reads", "data_vfs_read_bytes")
    rows = {}
    for shard in sorted(after):
        values = {}
        for name in counters:
            prior, subsequent = before[shard].get(name), after[shard].get(name)
            if prior is None and subsequent is None:
                continue
            require(type(prior) is int and type(subsequent) is int and subsequent >= prior >= 0,
                    f"invalid cache counter {name} for shard {shard}")
            values[name] = {"before": prior, "after": subsequent, "delta": subsequent - prior}
        rows[shard] = values
    totals = {}
    for name in counters:
        observed = [row[name] for row in rows.values() if name in row]
        require(not observed or len(observed) == len(rows), f"incomplete cache counter {name}")
        if observed:
            totals[name] = {key: sum(row[key] for row in observed) for key in ("before", "after", "delta")}
    return {"available": "read_payload_reuses" in totals, "totals": totals, "by_shard": rows}


def native_trace_summary(capture, raw, wal, focus_start_s):
    prefix = capture / "compact.native-trace.jsonl"
    compressed = prefix.with_suffix(".jsonl.gz")
    coverage = wal["coverage"]
    counts = Counter()
    phases = defaultdict(list)
    page_totals = Counter()
    placement = Counter()
    turn_values = defaultdict(list)
    turn_coverage = Counter({name: 0 for name in ("with_page_output", "with_turn_fields",
                                                  "with_page_output_and_turn_fields", "with_active_write_turns")})
    flushes = []
    commits = []
    focus = None
    tail = None
    origin = raw["start_active_ns"]
    stop = origin + raw["duration_s"] * SECOND_NS
    focus_start = origin + focus_start_s * SECOND_NS
    focus_stop = focus_start + WINDOW_S * SECOND_NS
    stream = prefix.open() if prefix.is_file() else gzip.open(compressed, "rt")
    with stream:
        for line in stream:
            row = json.loads(line)
            require(tail is None, f"{capture}: extra trace record after end")
            if row["kind"] == "end":
                tail = row
                continue
            counts[row["kind"]] += 1
            if row["kind"] == "commit":
                commits.append(commit_record(row, origin))
                continue
            if row["kind"] != "maintenance" or row["operation"] != "background_checkpoint":
                continue
            start, end = row["started_ns"], row["finished_ns"]
            detail = row.get("checkpoint_detail") or {}
            dirty = detail.get("dirty_flush") or {}
            dirty_start = dirty.get("started_ns")
            dirty_finish = None if dirty_start is None else dirty_start + dirty["elapsed_ns"]
            if dirty_start is not None and dirty_finish > dirty_start:
                flushes.append((dirty_start, dirty_finish, row["shard"]))
            if not origin <= start < stop:
                continue
            placement["started_in_window"] += 1
            if not row["succeeded"]:
                placement["failed"] += 1
                continue
            placement["succeeded"] += 1
            record_write_turns(dirty, turn_values, turn_coverage, capture)
            phases["checkpoint_total_ns"].append(end - start)
            for name in ("data_sync_ns", "metadata_sync_ns"):
                phases[name].append(row[name])
            preparation = interval(detail, "preparation")
            worker = interval(detail, "worker")
            for name, phase in (("committer_preparation_ns", preparation), ("worker_ns", worker)):
                if phase is not None:
                    phases[name].append(phase[1] - phase[0])
            if dirty_start is not None:
                phases["dirty_flush_ns"].append(dirty["elapsed_ns"])
                phases["positioned_write_ns"].append(dirty["positioned_write_ns"])
                page_totals["pages"] += dirty["pages"]
                page_totals["positioned_writes"] += dirty["positioned_writes"]
                page_totals["positioned_write_ns"] += dirty["positioned_write_ns"]
                placement["with_dirty_flush_timestamp"] += 1
                on_worker = worker is not None and worker[0] <= dirty_start <= dirty_finish <= worker[1]
                on_committer = preparation is not None and preparation[0] <= dirty_start <= dirty_finish <= preparation[1]
                data_start = detail.get("data_sync_started_ns")
                before_data = data_start is not None and dirty_finish <= data_start
                placement["fully_on_worker"] += on_worker
                placement["fully_in_committer_preparation"] += on_committer
                placement["fully_before_data_sync"] += before_data
                placement["fully_on_worker_and_before_data_sync"] += on_worker and before_data
            if start < focus_stop and focus_start < end and (
                focus is None or end - start > focus["checkpoint_total_ns"]
            ):
                focus = {
                    "window_start_s": focus_start_s,
                    "shard": row["shard"],
                    "checkpoint_total_ns": end - start,
                    "start_offset_ns": start - origin,
                    "finish_offset_ns": end - origin,
                    "committer_preparation_ns": preparation[1] - preparation[0] if preparation else None,
                    "worker_ns": worker[1] - worker[0] if worker else None,
                    "dirty_flush_started_ns": dirty_start,
                    "dirty_flush_finished_ns": dirty_finish,
                    "dirty_flush": dirty,
                    "data_sync_started_ns": detail.get("data_sync_started_ns"),
                    "data_sync_ns": row["data_sync_ns"],
                    "metadata_sync_ns": row["metadata_sync_ns"],
                }
    require(tail is not None and tail["dropped"] == coverage["trace_dropped_records"] == 0,
            f"{capture}: incomplete or lossy Native trace")
    require(dict(counts) == coverage["trace_records_by_kind"],
            f"{capture}: trace record counts disagree with WAL reducer")
    checkpoints = {
        "scope": "successful background checkpoints starting during the active offer window",
        "placement_counts": dict(placement),
        "phase_ns": {name: statistics(values) for name, values in sorted(phases.items())},
        "dirty_flush_totals": dict(page_totals),
        "longest_checkpoint_in_focus_window": focus,
        "dirty_flush_concurrency": dirty_flush_concurrency(flushes, origin, stop),
        "write_turns": write_turn_summary(turn_values, turn_coverage),
        "dirty_flush_wal_overlap": dirty_flush_wal_overlap(flushes, wal["stalls"]["events"], origin),
    }
    return (
        checkpoints,
        summarize_commit_records(commits, tail, wal["selection"], stop - origin, focus_start_s),
    )


def measure(capture, windows_path, focus_start_s):
    raw = read(capture / "compact.json")
    report = read(window_report(capture, windows_path))
    stalls = read(capture / "compact.wal-stalls.json")
    coverage, accounting = stalls["coverage"], stalls["coverage"]["fixture_barrier_accounting"]
    require(stalls["selection"]["threshold_ns_exclusive"] == WAL_TRACE_THRESHOLD_NS,
            f"{capture}: unexpected sparse WAL event threshold")
    require({key: raw[key] for key in WORKLOAD} == WORKLOAD, f"{capture}: unexpected workload")
    require(raw["fixture_exit"] == 0 and raw["clock_qualified"] and not raw["clock_discontinuities"]
            and coverage["clock_qualified"], f"{capture}: failed fixture or clock")
    require(coverage["start_active_ns"] == raw["start_active_ns"]
            and coverage["clock_name"] == raw["active_clock"], f"{capture}: Native clock disagrees")
    for field in ("binary_sha256", "duration_s", "offered", "in_window", "drain_ok", "outcomes",
                  "clock_qualified", "clock_discontinuities", "fixture_exit", "reopened_receipts",
                  "expected_reopened_receipts"):
        require(raw[field] == report[field], f"{capture}: fixture/window report {field} disagrees")
    outcomes = raw["outcomes"]
    operations = report["outcomes_by_operation"]
    combined = Counter(operations["read"]) + Counter(operations["write"])
    in_window = combined.pop("OK_IN_WINDOW", 0)
    during_drain = combined.pop("OK_DRAIN", 0)
    combined["OK"] = in_window + during_drain
    require(sum(outcomes.values()) == raw["offered"] == raw["rate"] * raw["duration_s"]
            and in_window == raw["in_window"] and during_drain == raw["drain_ok"]
            and combined == Counter(outcomes)
            and sum(operations["write"].values()) == raw["offered"] // 5
            and (operations["write"].get("OK_IN_WINDOW", 0) + operations["write"].get("OK_DRAIN", 0)
                 == raw["acknowledged_writes"]),
            f"{capture}: inconsistent offer accounting")
    require(raw["reopened_receipts"] == raw["expected_reopened_receipts"] == 32,
            f"{capture}: receipt replay count")
    require(report["active_span_ns"] >= (raw["offered"] - 1) * 1_000_000 // raw["rate"] * 1_000,
            f"{capture}: incomplete active clock interval")
    before, after = raw["native_before"][0], raw["native_after"][0]
    old_diag, new_diag = before["group_diagnostics"], after["group_diagnostics"]
    require(new_diag["adaptive_waits"] > old_diag["adaptive_waits"], f"{capture}: no adaptive grouping work")
    widths = [b - a for a, b in zip(before["shards_per_barrier"], after["shards_per_barrier"], strict=True)]
    histogram = [b - a for a, b in zip(old_diag["commit_sync_histogram"], new_diag["commit_sync_histogram"], strict=True)]
    barriers = after["barriers"] - before["barriers"]
    sync_ns = after["sync_ns"] - before["sync_ns"]
    checkpoints = after["checkpoint_notices"] - before["checkpoint_notices"]
    require(sum(histogram) == sum(widths) == barriers == report["wal"]["barriers"]
            == accounting["expected_fixture_barriers"] == accounting["process_wal_retained_plus_filtered"]
            and report["wal"]["sync_ns"] == sync_ns and report["wal"]["checkpoint_notices"] == checkpoints
            and accounting["exact_counter_and_histogram_match"]
            and accounting["histogram"]["all_bins_match_counter_delta"],
            f"{capture}: inexact WAL/barrier accounting")
    old_shards, new_shards = (
        {row["id"]: row for row in raw[f"native_resources_{when}"]["shards"]}
        for when in ("before", "after")
    )
    require(old_shards.keys() == new_shards.keys() and len(new_shards) == raw["shards"]
            and all(new_shards[key]["checkpoint_frontier"] > old_shards[key]["checkpoint_frontier"]
                    for key in new_shards), f"{capture}: checkpoint frontier did not advance")
    pressure_ns = sum(new_shards[key]["checkpoint"]["pressure_writeback_ns"]
                      - old_shards[key]["checkpoint"]["pressure_writeback_ns"] for key in new_shards)
    windows = []
    window_outcomes = Counter()
    require(report["window_count"] == len(report["windows"]) == len(stalls["ten_second_write_windows"])
            == raw["duration_s"] // WINDOW_S and not report["empty_write_window_indices"]
            and report["write_p99_target_us"] == TARGET_US, f"{capture}: invalid window coverage")
    for index, (original, detail) in enumerate(zip(report["windows"], stalls["ten_second_write_windows"], strict=True)):
        p99 = original["write_p99_us"]
        require(original["start_s"] == detail["start_s"] == index * WINDOW_S and p99 == detail["write_p99_us"]
                and (p99 >= TARGET_US) == detail["missed_write_p99_target"], f"{capture}: window {index} disagrees")
        require(sum(original["outcomes"].values()) == raw["rate"] * WINDOW_S,
                f"{capture}: window {index} offer count")
        window_outcomes.update(original["outcomes"])
        windows.append({**detail, "successful_writes_at_least_50_ms": original["writes_at_least_50_ms"]})
    require(window_outcomes == Counter(outcomes), f"{capture}: window outcomes do not reconcile")
    misses = [window for window in windows if window["missed_write_p99_target"]]
    require([window["index"] for window in misses] == report["missed_window_indices"],
            f"{capture}: missed-window indices disagree")
    checkpoint_stats, commit_stats = native_trace_summary(capture, raw, stalls, focus_start_s)
    require(checkpoint_stats["placement_counts"]["succeeded"] > 0,
            f"{capture}: no successful background checkpoint traces")
    result = {
        "capture": str(capture),
        "binary_sha256": raw["binary_sha256"],
        "workload": {**WORKLOAD, **{key: raw[key] for key in MATCH_FIELDS}},
        "offered": raw["offered"],
        "outcomes": outcomes,
        "outcomes_by_operation": operations,
        "successes_in_active_window": raw["in_window"],
        "successes_during_drain": raw["drain_ok"],
        "latency_us": report["latency_us"],
        "successful_writes_at_least_50_ms": report["writes_at_least_50_ms"],
        "missed_windows": misses,
        "windows": windows,
        "checkpoint_frontiers": {shard: [old_shards[shard]["checkpoint_frontier"], row["checkpoint_frontier"]]
                                 for shard, row in new_shards.items()},
        "reopened_receipts": raw["reopened_receipts"],
        "wal": {
            "barriers": barriers, "physical_sync_ns": sync_ns, "checkpoint_notices": checkpoints,
            "foreground_pressure_writeback_ns": pressure_ns,
            "physical_syncs_above_16_ms": sum(histogram[8:]),
            "physical_syncs_above_50_ms": sum(histogram[12:]),
            "max_physical_sync_above_16_ms_ns": stalls["stalls"]["all"]["latency_ns"].get("max"),
            "barrier_widths": {index: value for index, value in enumerate(widths, 1) if value},
        },
        "background_checkpoints": checkpoint_stats,
        "cache_reads": read_payload_reuses(old_shards, new_shards),
        "sparse_commit_trace": commit_stats,
    }
    host_path = capture / "apfs-wal-report.json"
    if host_path.is_file():
        host = read(host_path)
        result["host"] = {
            "apfs_log_capture_complete": host["host_log_capture_complete"],
            "same_container_mount_intervals": len(host["same_container_mount_intervals"]),
            "long_syncs_covered_by_apfs_log": host["long_wal_syncs_covered_by_host_log"],
            "long_syncs_overlapping_apfs_mounts": len(host["long_wal_syncs_overlapping_apfs_mounts"]),
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("earlier", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--earlier-windows", type=Path)
    parser.add_argument("--candidate-windows", type=Path)
    parser.add_argument("--focus-start", type=int, default=1120)
    parser.add_argument("--require-candidate-write-turns", action="store_true")
    parser.add_argument("--require-candidate-commit-trace", action="store_true")
    parser.add_argument("--require-candidate-payload-reuse", action="store_true")
    args = parser.parse_args()
    earlier = measure(args.earlier, args.earlier_windows, args.focus_start)
    candidate = measure(args.candidate, args.candidate_windows, args.focus_start)
    require(earlier["workload"] == candidate["workload"], "reference and candidate workloads differ")
    if args.require_candidate_write_turns:
        require(candidate["background_checkpoints"]["write_turns"]["every_flush_with_page_output_has_active_turns"],
                "one or more candidate checkpoint flushes wrote pages without an instrumented write turn")
    if args.require_candidate_commit_trace:
        require(candidate["sparse_commit_trace"]["available"], "candidate sparse commit telemetry is missing")
    if args.require_candidate_payload_reuse:
        cache = candidate["cache_reads"]["totals"]
        require(cache.get("read_payload_reuses", {}).get("delta", 0) > 0,
                "candidate recorded no recycled read payloads during the run")
    delta = {
        f"write_{percentile}_us": candidate["latency_us"]["write"][percentile]
        - earlier["latency_us"]["write"][percentile]
        for percentile in ("p50", "p99")
    }
    for field in ("barriers", "physical_sync_ns", "checkpoint_notices"):
        delta[field] = candidate["wal"][field] - earlier["wal"][field]
    delta["missed_windows"] = len(candidate["missed_windows"]) - len(earlier["missed_windows"])
    delta["outcomes"] = {
        outcome: candidate["outcomes"].get(outcome, 0) - earlier["outcomes"].get(outcome, 0)
        for outcome in sorted(earlier["outcomes"].keys() | candidate["outcomes"].keys())
    }
    print(json.dumps({"earlier": earlier, "candidate": candidate, "candidate_minus_earlier": delta}, indent=2))


if __name__ == "__main__":
    main()
