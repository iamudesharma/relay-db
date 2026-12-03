#!/usr/bin/env python3
"""Summarize process, allocator, native working-set and durable-state evidence."""

import argparse
import json
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
from report_phase84 import capture, metric_delta


def values_by_quarter(samples, duration_ms, origin_ms, field):
    groups = [[], [], [], []]
    for sample in samples:
        elapsed = sample["elapsed_ms"] - origin_ms
        if 0 <= elapsed < duration_ms and (value := field(sample)) is not None:
            groups[elapsed * 4 // duration_ms].append(value)
    return groups


def medians(groups):
    return [median(values) if values else None for values in groups]


def allocator_field(observation, name):
    return (observation.get("allocator") or {}).get(name)


def allocator_retained_capacity(observation):
    allocated = allocator_field(observation, "size_allocated")
    live = allocator_field(observation, "size_in_use")
    return allocated - live if allocated is not None and live is not None else None


def snapshot(observation):
    shards = {row["shard"]: row["working_set"] for row in observation["shards"]}
    fields = ("page_id_high_water", "free_pages", "active_snapshots", "retired_pages",
              "dirty_cache_pages", "allocator_reserved_bytes", "page_image_reuses",
              "page_payload_reuses", "retired_dirty_images")
    return {
        **{key: sum(shard[key] for shard in shards.values()) for key in fields},
        "page_id_high_water_by_shard": {key: shard["page_id_high_water"] for key, shard in shards.items()},
        "retained_wal_bytes": sum(domain["stats"]["retained_bytes"] for domain in observation["domains"]),
        "allocator": observation["allocator"],
        "allocator_retained_capacity_estimate_bytes": allocator_retained_capacity(observation),
        "native_budget": observation["native_budget_capacity_reserved_peak"],
    }


def outcome(result, lane):
    stats = result[lane]
    admitted = stats["offered"] - stats["queue_refused"] - stats["scheduler_expired"]
    return {
        "offered": stats["offered"], "admitted": admitted,
        "worker_errors": stats["worker_errors"],
        "completed_during_drain": stats["completed_during_drain"],
        "admitted_without_terminal_outcome": admitted - stats["completed"] - stats["worker_errors"],
    }


def summarize(path, header, row):
    v = row["result"]
    duration_ms = row["configuration"]["seconds"] * 1000
    obs = v["phase83_observations"]
    boundaries = {s["phase"]: s for s in obs if s["phase"] != "measuring"}
    initial = boundaries["window_start"]["elapsed_ms"]
    timed_obs = [s for s in obs if s["phase"] in ("window_start", "measuring", "drained") and "shards" in s]
    points = [snapshot(s) for s in timed_obs]
    working_sets = {name: snapshot(s) for name, s in boundaries.items() if name != "before_open"}
    measured_delta_fields = ("page_id_high_water", "allocator_reserved_bytes", "page_image_reuses",
                             "page_payload_reuses", "retired_dirty_images")
    process = row["process_samples"]
    footprint = [sample["physical_footprint_bytes"] for sample in process if "physical_footprint_bytes" in sample]
    rss_quarters = values_by_quarter(process, duration_ms, initial, lambda s: s.get("resident_bytes"))
    footprint_quarters = values_by_quarter(process, duration_ms, initial, lambda s: s.get("physical_footprint_bytes"))
    lag = v["outstanding_reads_writes_at_each_second_end"]
    outstanding_quarters = [[], [], [], []]
    for i, pair in enumerate(lag):
        outstanding_quarters[i * 4000 // duration_ms].append(pair)
    allocator_quarters = {
        "live": values_by_quarter(timed_obs, duration_ms, initial, lambda s: allocator_field(s, "size_in_use")),
        "zone_capacity": values_by_quarter(timed_obs, duration_ms, initial, lambda s: allocator_field(s, "size_allocated")),
        "retained_capacity_estimate": values_by_quarter(timed_obs, duration_ms, initial, allocator_retained_capacity),
    }
    reservation_quarters = values_by_quarter(
        timed_obs, duration_ms, initial, lambda s: s["native_budget_capacity_reserved_peak"][1])
    records = metric_delta(v, "shards", "document_record_bytes", ("primary", "event_outbox", "idempotency", "revision"))
    return {
        "capture": str(path), "binary_sha256": header["binary_sha256"], "trial": row["trial"],
        "duration_seconds": duration_ms // 1000,
        "process_rss_peak_bytes": row["process_peak_rss_bytes"],
        # Process and internal elapsed times start on separate clocks. These
        # quarter assignments approximate alignment using the window-start offset.
        "process_rss_quarter_medians_bytes": medians(rss_quarters),
        "process_rss_valid_samples_per_quarter": [len(q) for q in rss_quarters],
        "process_rss_approximate_window_sample_peak_bytes": max(
            (value for quarter in rss_quarters for value in quarter), default=None),
        "process_footprint_sample_peak_bytes": max(footprint, default=None),
        "process_footprint_quarter_medians_bytes": medians(footprint_quarters),
        "process_footprint_valid_samples_per_quarter": [len(q) for q in footprint_quarters],
        "process_footprint_approximate_window_sample_peak_bytes": max(
            (value for quarter in footprint_quarters for value in quarter), default=None),
        "approximate_process_quarter_alignment_offset_ms": initial,
        **{f"allocator_{key}_quarter_medians_bytes": medians(groups) for key, groups in allocator_quarters.items()},
        "allocator_sample_peaks_during_workload_bytes": {
            key: max((value for quarter in groups for value in quarter), default=None)
            for key, groups in allocator_quarters.items()
        },
        "native_reservation_quarter_medians_bytes": medians(reservation_quarters),
        "internal_observation_errors": sum("observation_error" in s for s in obs),
        "outstanding_quarter_medians": [medians(list(zip(*q, strict=True))) if q else [None, None]
                                        for q in outstanding_quarters],
        "outstanding_quarter_peaks": [[max(lane) for lane in zip(*q, strict=True)] if q else [None, None]
                                      for q in outstanding_quarters],
        "outstanding_peaks": [max(sample[lane] for sample in lag) for lane in (0, 1)],
        "outstanding_at_final_window_second": lag[-1],
        "drain_reconciliation": {lane: outcome(v, lane) for lane in ("read", "write")},
        "peak_sampled_retired_pages": max(s["retired_pages"] for s in points),
        "peak_sampled_active_snapshots": max(s["active_snapshots"] for s in points),
        "peak_native_reservation_bytes": v["native_budget_capacity_reserved_peak"][2],
        "peak_shared_wal_bytes": sum(s["stats"]["peak_retained_bytes"] for s in boundaries["drained"]["domains"]),
        "working_sets": working_sets,
        "working_set_deltas_at_drain": {key: working_sets["drained"][key] - working_sets["window_start"][key]
                                        for key in measured_delta_fields},
        "seeded_file_bytes": v["seeded_file_bytes"], "closed_file_bytes": v["closed_file_bytes"],
        "file_bytes_at_measurement_end": v["file_bytes_before_drain"],
        "authoritative_record_bytes": records,
        "inferred_live_receipts_from_distinct_acknowledged_keys": v["write"]["completed"] if records["idempotency"] else None,
        "event_record_limit_across_partitions": v["shards"] * v["partitions_per_shard"] * 4096,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    for path in parser.parse_args().captures:
        header, rows, _ = capture(path)
        for row in rows:
            print(json.dumps(summarize(path, header, row), sort_keys=True))


if __name__ == "__main__":
    main()
