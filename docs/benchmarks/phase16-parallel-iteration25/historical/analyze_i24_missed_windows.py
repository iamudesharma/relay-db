#!/usr/bin/env python3
"""Join the frozen Iteration 24 HTTP, native and timeline captures."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path


SECOND_NS = 1_000_000_000
WINDOW_NS = 10 * SECOND_NS
TARGET_NS = 50_000_000
STALL_NS = 16_000_000
FOLLOWUP_NS = 2_000_000
DEFAULT_CAPTURE = Path("docs/benchmarks/phase16-parallel-iteration24")
WORST_WINDOW_START_S = 740


def overlap(first_start, first_end, second_start, second_end):
    return max(0, min(first_end, second_end) - max(first_start, second_start))


def phases(event):
    detail = event.get("checkpoint_detail") or {}
    output = {"checkpoint": (event["started_ns"], event["finished_ns"])}
    for phase in ("data_sync", "metadata_sync"):
        start = detail.get(f"{phase}_started_ns")
        duration = event[f"{phase}_ns"]
        if start is not None and duration > 0:
            output[f"checkpoint_{phase}"] = (start, start + duration)
    return output


def read_saturation(timeline, fixture, missed_starts):
    with timeline.open() as source:
        samples = list(map(json.loads, source))
    origin = fixture["start_active_ns"]
    end = origin + fixture["duration_s"] * SECOND_NS
    assert all(sample["active_clock"] == fixture["active_clock"] for sample in samples)
    intervals = []
    for before, after in zip(samples, samples[1:]):
        start, finish = (entry["active_ns"] for entry in (before, after))
        if not origin <= start < finish < end:
            continue
        old, new = (entry["native"][0] for entry in (before, after))
        physical_sync_ns = new["sync_ns"] - old["sync_ns"]
        if physical_sync_ns * 100 < (finish - start) * 90:
            continue
        width_counts = [
            current - previous
            for previous, current in zip(old["shards_per_barrier"], new["shards_per_barrier"], strict=True)
        ]
        widths = {index: count for index, count in enumerate(width_counts, start=1) if count}
        start_offset, finish_offset = start - origin, finish - origin
        window_start_s = ((start_offset + finish_offset) // (2 * WINDOW_NS)) * 10
        assert sum(widths.values()) == new["barriers"] - old["barriers"]
        intervals.append({
            "start_offset_ns": start_offset,
            "end_offset_ns": finish_offset,
            "window_start_s_by_interval_midpoint": window_start_s,
            "window_missed": window_start_s in missed_starts,
            "physical_sync_ns": physical_sync_ns,
            "physical_sync_fraction": physical_sync_ns / (finish - start),
            "barriers": sum(widths.values()),
            "barriers_by_group_width": widths,
            "summed_envelope_queue_ns_per_barrier": (
                round((new["queue_ns"] - old["queue_ns"]) / sum(widths.values()))
            ),
            "rotations": new["group_diagnostics"]["rotations"] - old["group_diagnostics"]["rotations"],
            "rotation_ns": new["group_diagnostics"]["rotation_ns"] - old["group_diagnostics"]["rotation_ns"],
            "adaptive_at_start": old["group_diagnostics"]["adaptive_active"],
            "adaptive_at_end": new["group_diagnostics"]["adaptive_active"],
        })
    return intervals


def read_tails(offers, missed_starts):
    tails = {start: [] for start in sorted(missed_starts)}
    with gzip.open(offers, "rt", newline="") as source:
        for row in csv.DictReader(source):
            if row["write"] != "1" or row["outcome"] != "OK":
                continue
            due = int(row["due_us"]) * 1_000
            window_start = due // WINDOW_NS * 10
            if window_start in tails:
                sent = int(row["sent_us"]) * 1_000
                done = int(row["done_us"]) * 1_000
                if done - due >= TARGET_NS:
                    tails[window_start].append((int(row["request"]), due, sent, done))
    return tails


def join_tails(tails, origin, stalls, rotations, checkpoints):
    joined = []
    for request, due, sent, done in tails:
        start, end = sent + origin, done + origin
        hits = [
            (item, overlap(start, end, item["sync_started_ns"], item["sync_finished_ns"]))
            for item in stalls
            if overlap(start, end, item["sync_started_ns"], item["sync_finished_ns"])
        ]
        cp_phases = {
            key for checkpoint in checkpoints for key, span in checkpoint.items()
            if overlap(start, end, *span)
        }
        rotation_hits = [
            item["barrier_number"] for item, since, until in rotations
            if overlap(start, end, since, until)
        ]
        joined.append({
            "request": request,
            "due_offset_ns": due,
            "dispatch_offset_ns": sent,
            "response_offset_ns": done,
            "offer_to_response_ns": done - due,
            "dispatch_to_response_ns": done - sent,
            "physical_stall_barrier_numbers_by_time": [item["barrier_number"] for item, _ in hits],
            "physical_stall_overlap_ns": sum(duration for _, duration in hits),
            "checkpoint_phases_overlapping": sorted(cp_phases),
            "traced_rotation_or_reclaim_barriers_overlapping": rotation_hits,
        })
    return joined


def counts(joined):
    return {
        "writes_at_least_50ms": len(joined),
        "writes_still_at_least_50ms_from_dispatch": sum(
            row["dispatch_to_response_ns"] >= TARGET_NS for row in joined
        ),
        "overlap_zero_physical_stalls": sum(
            not row["physical_stall_barrier_numbers_by_time"] for row in joined
        ),
        "overlap_exactly_one_physical_stall": sum(
            len(row["physical_stall_barrier_numbers_by_time"]) == 1 for row in joined
        ),
        "overlap_at_least_one_physical_stall": sum(
            bool(row["physical_stall_barrier_numbers_by_time"]) for row in joined
        ),
        "overlap_at_least_two_physical_stalls": sum(
            len(row["physical_stall_barrier_numbers_by_time"]) >= 2 for row in joined
        ),
        "overlap_any_checkpoint": sum(
            "checkpoint" in row["checkpoint_phases_overlapping"] for row in joined
        ),
        "overlap_checkpoint_data_sync": sum(
            "checkpoint_data_sync" in row["checkpoint_phases_overlapping"] for row in joined
        ),
        "overlap_checkpoint_metadata_sync": sum(
            "checkpoint_metadata_sync" in row["checkpoint_phases_overlapping"] for row in joined
        ),
        "overlap_traced_rotation_or_reclaim": sum(
            bool(row["traced_rotation_or_reclaim_barriers_overlapping"]) for row in joined
        ),
    }


def read_followups(wal, stalls, origin):
    consecutive = []
    for current in stalls:
        if len(current["members"]) != 2:
            continue
        following = wal.get(current["barrier_number"] + 1)
        if following is None:
            continue
        current_shards = {member["shard"] for member in current["members"]}
        arrival = min((
            member["queued_ns"] for member in following["members"]
            if member["shard"] not in current_shards and member["queued_ns"] < current["sync_finished_ns"]
        ), default=None)
        delay = None if arrival is None else arrival - current["formed_ns"]
        consecutive.append({
            "barrier_number": current["barrier_number"],
            "formed_offset_ns": current["formed_ns"] - origin,
            "next_barrier_distinct_shard_arrival_after_formation_ns": delay,
        })
    return consecutive


def build_report(capture):
    prefix = capture / "sustained"
    summary = json.loads((capture / "sustained-report.json").read_text())
    fixture = json.loads((prefix / "compact.json").read_text())
    original_wal = json.loads((prefix / "compact.wal-stalls.json").read_text())
    assert summary["binary_sha256"] == fixture["binary_sha256"]
    assert summary["clock_qualified"] and fixture["clock_qualified"]
    assert summary["missed_window_indices"] == [
        index for index, window in enumerate(summary["windows"])
        if window["write_p99_us"] * 1_000 >= TARGET_NS
    ]
    origin = fixture["start_active_ns"]
    with gzip.open(prefix / "compact.native-trace.jsonl.gz", "rt") as source:
        trace = list(map(json.loads, source))
    assert trace[-1]["kind"] == "end" and trace[-1]["dropped"] == 0
    wal = {event["barrier_number"]: event for event in trace if event["kind"] == "wal"}
    stalls = [
        event for event in wal.values()
        if event["sync_finished_ns"] - event["sync_started_ns"] > STALL_NS
    ]
    rotations = [
        (event, event["framing_started_ns"] - event["rotation_ns"] - event["reclaim_ns"],
         event["framing_started_ns"])
        for event in wal.values() if event["rotation_ns"] or event["reclaim_ns"]
    ]
    checkpoints = [phases(event) for event in trace if event["kind"] == "maintenance"]
    missed_starts = {index * 10 for index in summary["missed_window_indices"]}
    saturation = read_saturation(prefix / "compact.timeline.jsonl", fixture, missed_starts)
    width_totals = Counter()
    for interval in saturation:
        width_totals.update(interval["barriers_by_group_width"])
    tails = read_tails(prefix / "compact.csv.gz", missed_starts)
    followups = read_followups(wal, stalls, origin)
    windows = []
    all_joins = []
    worst_details = {}
    original_stalls = original_wal["stalls"]["events"]
    assert len(original_stalls) == len(stalls)

    for start, requests in tails.items():
        original = summary["windows"][start // 10]
        joined = join_tails(requests, origin, stalls, rotations, checkpoints)
        all_joins.extend(joined)
        left, right = start * SECOND_NS, (start + 10) * SECOND_NS
        window_stalls = [
            item for item in original_stalls
            if overlap(left, right, item["start_offset_ns"], item["finish_offset_ns"])
        ]
        window_counts = counts(joined)
        assert window_counts["writes_at_least_50ms"] == original["writes_at_least_50_ms"]
        assert window_counts["writes_still_at_least_50ms_from_dispatch"] == original["post_dispatch_at_least_50_ms"]
        windows.append({
            "start_s": start,
            "end_s": start + 10,
            "write_p99_us": original["write_p99_us"],
            **window_counts,
            "slow_writes_by_due_second": dict(Counter(row["due_offset_ns"] // SECOND_NS for row in joined)),
            "physical_stalls": len(window_stalls),
            "max_physical_stall_ns": max(item["physical_sync_ns"] for item in window_stalls),
            "stall_count_by_overlapping_phase": dict(Counter(
                phase for item in window_stalls for phase in item["overlap_ns_by_phase"]
            )),
            "physical_stalls_with_no_observed_phase_overlap": sum(
                not item["overlap_ns_by_phase"] for item in window_stalls
            ),
            "peak_saturated_interval_sync_fraction": max(
                interval["physical_sync_fraction"] for interval in saturation
                if interval["window_start_s_by_interval_midpoint"] == start
            ),
            "interior_writer_waits_above_10ms": original["counter_trace"]["writer_wait_over_10_ms"],
            "interior_acknowledgements_above_50ms": original["counter_trace"]["writer_ack_over_50_ms"],
        })
        if start == WORST_WINDOW_START_S:
            worst_details = {
                "window_start_s": start,
                "slowest_requests": sorted(joined, key=lambda row: -row["offer_to_response_ns"])[:5],
                "physical_stall_intervals": window_stalls,
                "traced_rotation_intervals": [
                    {"barrier_number": item["barrier_number"], "start_offset_ns": since - origin,
                     "end_offset_ns": until - origin, "rotation_ns": item["rotation_ns"],
                     "reclaim_ns": item["reclaim_ns"]}
                    for item, since, until in rotations if overlap(left, right, since - origin, until - origin)
                ],
                "consecutive_stall_followups": [
                    row for row in followups if left <= row["formed_offset_ns"] < right
                ],
            }
    largest = max(original_stalls, key=lambda event: event["physical_sync_ns"])
    largest_window = summary["windows"][largest["ten_second_window_index"]]
    return {
        "source": str(capture),
        "binary_sha256": fixture["binary_sha256"],
        "clock_qualified": fixture["clock_qualified"],
        "physical_stall_threshold_ns_exclusive": STALL_NS,
        "write_threshold_ns_inclusive": TARGET_NS,
        "window_count": len(summary["windows"]),
        "missed_window_count": len(windows),
        "missed_window_http_temporal_join_total": counts(all_joins),
        "missed_windows": windows,
        "saturation": {
            "minimum_physical_sync_fraction": 0.9,
            "interval_count": len(saturation),
            "intervals_in_passing_windows_by_midpoint": sum(not row["window_missed"] for row in saturation),
            "total_barriers_by_group_width": dict(width_totals),
            "intervals": saturation,
        },
        "largest_physical_sync_control": {
            "barrier_number": largest["barrier_number"],
            "start_offset_ns": largest["start_offset_ns"],
            "physical_sync_ns": largest["physical_sync_ns"],
            "window_start_s": largest_window["start_s"],
            "window_write_p99_us": largest_window["write_p99_us"],
        },
        "consecutive_stall_followups": {
            "two_shard_stalls_with_the_next_barrier_retained": len(followups),
            "with_a_distinct_shard_submitted_before_sync_ended": sum(
                row["next_barrier_distinct_shard_arrival_after_formation_ns"] is not None for row in followups
            ),
            "with_a_distinct_shard_submitted_within_2ms_after_group_formation": sum(
                stored is not None and 0 <= stored <= FOLLOWUP_NS
                for stored in (row["next_barrier_distinct_shard_arrival_after_formation_ns"] for row in followups)
            ),
        },
        "worst_window_detail": worst_details,
        "limitations": [
            "Shared active-clock intersections use dispatch-to-response spans. The sparse trace has no per-HTTP-request join key or commit records. Intersection is evidence of concurrency, not proof that a specific barrier committed or blocked the request.",
            "The sparse capture retains every physical WAL sync above 16 ms plus every 64th barrier. Rotation or reclaim spans proxy their end with framing start and include only retained WAL barriers, so their overlap counts are lower bounds.",
            "Checkpoint intersections cover any shard. Phase counters and WAL/checkpoint measurements do not establish direction of causation or exclude shared storage or host contention.",
            "Saturation intervals use differences of cumulative fixture counters and are assigned by their midpoint. They can straddle adjacent HTTP window boundaries.",
            "Consecutive two-shard stall followups are a sparse-selected sample. They show candidate arrival opportunities, not how many barriers a different coordinator would have issued.",
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", nargs="?", type=Path, default=DEFAULT_CAPTURE)
    print(json.dumps(build_report(parser.parse_args().capture), indent=2))
