#!/usr/bin/env python3
"""Derive coordinator capacity and pressure evidence from saved runtime captures."""

import argparse
from collections import Counter
from hashlib import sha256
import json
import math
from pathlib import Path
from statistics import correlation
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "phase8-4-native"))
from coordinator_windows import checkpoint_delta, domain_delta, windows


MIB = 1 << 20
PAGE_BYTES = 4096  # Native kernel page size in the captured build.
DWELL_UPPER_US = (0, 25, 50, 100, 250, 500, 1000, 2000)


def ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def histogram_delta(before, after, key):
    old = {d["group"]: d["stats"][key] for d in before["domains"]}
    bins = [0] * len(old[after["domains"][0]["group"]])
    for domain in after["domains"]:
        for i, (a, b) in enumerate(zip(old[domain["group"]], domain["stats"][key], strict=True)):
            bins[i] += b - a
    return bins


def quantiles(values):
    values = sorted(v for v in values if v is not None)
    return {
        label: values[math.ceil(q * len(values)) - 1]
        for label, q in (("p50", .50), ("p95", .95), ("p99", .99), ("max", 1))
    } if values else {}


def histogram_intervals(bins, upper):
    def bound(q):
        remaining = math.ceil(q * sum(bins))
        for index, count in enumerate(bins):
            remaining -= count
            if remaining <= 0:
                return [upper[index - 1] if index else None,
                        upper[index] if index < len(upper) else None]
        raise ValueError("invalid timing histogram")

    return {label: bound(q) for label, q in (("p50", .50), ("p95", .95), ("p99", .99))} if sum(bins) else {}


def coefficients(samples, fields):
    result = {}
    for field in fields:
        values = [(x[field], x["write_outstanding_peak"]) for x in samples if x.get(field) is not None]
        if len(values) < 2:
            continue
        a, b = zip(*values, strict=True)
        if len(set(a)) > 1 and len(set(b)) > 1:
            result[field] = round(correlation(a, b), 4)
    return result


def snapshot_work(snapshot):
    shards = [s["working_set"] for s in snapshot["shards"]]
    return {
        "pending_submissions": sum(d["stats"]["pending_submissions"] for d in snapshot["domains"]),
        "preparing_envelopes": sum(d["stats"]["preparing_envelopes"] for d in snapshot["domains"]),
        "local_queued_requests": sum(s["queued_requests"] for s in shards),
        "shards_with_staged_wal": sum(s["staged_wal_bytes"] > 0 for s in shards),
        "shards_with_queued_requests_and_staged_wal": sum(
            s["queued_requests"] > 0 and s["staged_wal_bytes"] > 0 for s in shards),
    }


def rotation_evidence(result, samples, metrics, begin, end):
    counters = ("segment_rotations", "segment_rotation_ns", "manifest_persist_ns", "segment_file_syncs",
                "manifest_file_syncs", "directory_syncs", "reclaimed_segments", "barriers")
    windows_with_rotation = [w for w in metrics if w["rotations"]]
    evidence = {"window_totals": {k: domain_delta(begin, end, k) for k in counters}}
    if not windows_with_rotation:
        return evidence
    peak = max(windows_with_rotation, key=lambda w: w["rotation_ms"])
    first, last = samples[peak["start_ms"]], samples[peak["end_ms"]]
    evidence["peak_sample"] = {
        **{k: peak[k] for k in ("start_ms", "end_ms", "write_outstanding_peak")},
        **{k: domain_delta(first, last, k) for k in counters},
    }

    writes = result["write"]
    if writes["worker_errors"] == 0:
        backlog = [0] + [write for _, write in result["outstanding_reads_writes_at_each_second_end"]]
        completions = writes["completions_by_second"]
        accepted = [completions.get(str(i), 0) + end - start
                    for i, (start, end) in enumerate(zip(backlog, backlog[1:]))]
        # Any interval shorter than a second overlaps at most two second bins.
        # Count prior outstanding plus every acceptance in the two bins, across
        # the whole run. This bound does not need sampler/workload clock alignment.
        bound, first_second = max((backlog[i] + n + following, i)
                                  for i, (n, following) in enumerate(zip(accepted, accepted[1:] + [0])))
        evidence["max_writes_present_during_subsecond_stall_upper_bound"] = {
            "writes": bound, "first_second": first_second,
        }
    if "completed_at_or_above_50ms" in writes:
        allowed = writes["completed"] // 100
        evidence["write_latency_gate"] = {
            "late_completions": writes["completed_at_or_above_50ms"],
            "late_allowance": allowed,
            "late_excess": max(0, writes["completed_at_or_above_50ms"] - allowed),
        }
    return evidence


def summarize(row, include_windows):
    result = row["result"]
    obs = result["phase83_observations"]
    begin = next(o for o in obs if o["phase"] == "window_start")
    end = next(o for o in obs if o["phase"] == "drained")
    samples = {o["elapsed_ms"] - begin["elapsed_ms"]: o for o in obs if o["phase"] in ("window_start", "measuring")}
    nominal = row["configuration"]["seconds"]
    outstanding = result["outstanding_reads_writes_at_each_second_end"]

    metrics = windows(row)
    for w in metrics:
        first, last = samples[w["start_ms"]], samples[w["end_ms"]]
        pages = checkpoint_delta(first, last, "pressure_writeback_pages")
        w["pressure_writeback_pages"] = pages
        w["pressure_us_per_page"] = ratio(w["pressure_writeback_ms"] * 1000, pages)
        w["singleton_barrier_fraction"] = ratio(
            histogram_delta(first, last, "shards_per_barrier")[0], domain_delta(first, last, "barriers"))
        w["read_outstanding_peak"] = max(reads for reads, _ in outstanding[
            math.ceil(w["start_ms"] / 1000):w["end_ms"] // 1000])
        w.update(snapshot_work(last))

    measurements = [snapshot_work(o) for o in samples.values() if o["phase"] == "measuring"]
    state_histograms = {
        key: dict(sorted(Counter(s[key] for s in measurements).items())) for key in measurements[0]
    } if measurements else {}
    timing = {
        k: domain_delta(begin, end, f"{k}_ns") for k in (
            "sync", "coordinator_busy", "coordinator_idle", "group_wait", "queue_wait",
            "queue_to_formation", "dwell", "coordinator_release", "append", "framing", "envelope_prepare",
        )
    }
    logical = domain_delta(begin, end, "logical_transactions")
    submissions = domain_delta(begin, end, "shard_submissions")
    barriers = domain_delta(begin, end, "barriers")
    local_delta = {
        name: sum(b["execution"][name] - a["execution"][name] for a, b in zip(begin["shards"], end["shards"], strict=True))
        for name in ("prepare_ns", "transaction_stage_ns", "wal_serialize_ns", "publish_ns")
    }
    group_hist = histogram_delta(begin, end, "shards_per_barrier")
    arrival_hist = histogram_delta(begin, end, "singleton_arrival_histogram")
    sync_hist = histogram_delta(begin, end, "commit_sync_histogram")
    dwell_hist = histogram_delta(begin, end, "dwell_histogram")
    sync_upper = end["domains"][0]["commit_sync_bucket_upper_us"]
    arrivals_observed = domain_delta(begin, end, "singleton_dispatches_observed")
    sync_mean_ms = ratio(timing["sync"], barriers * 1e6)
    offered_writes = result["write"]["offered"] / nominal
    pressure_ns = checkpoint_delta(begin, end, "pressure_writeback_ns")
    pressure_pages = checkpoint_delta(begin, end, "pressure_writeback_pages")
    data_write = sum(b["data"]["write_bytes"] - a["data"]["write_bytes"] for a, b in zip(begin["shards"], end["shards"], strict=True))
    retired_dirty = sum(b["working_set"]["retired_dirty_images"] - a["working_set"]["retired_dirty_images"]
                        for a, b in zip(begin["shards"], end["shards"], strict=True))
    wal_write = domain_delta(begin, end, "appended_bytes")
    scale = nominal * 1e9 * len(end["domains"])
    fields = (
        "physical_sync_occupancy", "physical_sync_ms_per_barrier", "coordinator_busy_occupancy",
        "transactions_per_barrier", "queue_us_per_submission", "dwell_us_per_barrier",
        "checkpoint_data_and_metadata_sync_ms", "pressure_writeback_ms", "pressure_writeback_pages",
        "pressure_us_per_page", "rotation_ms", "dirty_pages", "shard_transaction_stage_ms",
        "process_context_switches_per_second", "read_outstanding_peak",
    )
    backlog_rank = sorted(metrics, key=lambda w: w["write_outstanding_peak"], reverse=True)
    groups = {"1.8": math.floor(logical / 1.8), "2.0": math.floor(logical / 2)}
    timings = {
        "physical_sync_occupancy": ratio(timing["sync"], scale),
        "coordinator_busy_occupancy": ratio(timing["coordinator_busy"], scale),
        "coordinator_idle_occupancy": ratio(timing["coordinator_idle"], scale),
        "group_receive_wait_occupancy": ratio(timing["group_wait"], scale),
        "mean_commit_sync_ms": sync_mean_ms,
        "mean_group_dwell_ms": ratio(timing["dwell"], barriers * 1e6),
        "mean_queue_to_dispatch_ms_per_submission": ratio(timing["queue_wait"], submissions * 1e6),
        "mean_queue_to_formation_ms_per_submission": ratio(timing["queue_to_formation"], submissions * 1e6),
        "mean_publication_ms_per_logical_write": ratio(local_delta["publish_ns"], logical * 1e6),
        "mean_coordinator_release_ms_per_barrier": ratio(timing["coordinator_release"], barriers * 1e6),
        "arithmetic_logical_writes_per_coordinator_busy_second": ratio(logical * 1e9, timing["coordinator_busy"]),
        "native_stage_totals_ns": local_delta,
        "domain_stage_totals_ns": timing,
        "sync_interval_inclusive_upper_us": sync_upper,
        "sync_histogram": sync_hist,
        "sync_quantile_intervals_us": histogram_intervals(sync_hist, sync_upper),
        "syncs_at_most_8000us": sum(sync_hist[:sync_upper.index(8000) + 1]),
        "syncs_over_50000us": sum(sync_hist[sync_upper.index(50000) + 1:]),
        "dwell_interval_inclusive_upper_us": DWELL_UPPER_US,
        "dwell_histogram": dwell_hist,
        "dwell_quantile_intervals_us": histogram_intervals(dwell_hist, DWELL_UPPER_US),
    }
    summary = {
        "completed_utc": row["completed_utc"],
        "trial": row["trial"],
        "configuration": row["configuration"],
        "logical_writes": logical,
        "writes_offered_per_second": offered_writes,
        "barriers": barriers,
        "shard_submissions": submissions,
        "logical_writes_per_barrier": ratio(logical, barriers),
        "logical_writes_per_shard_submission": ratio(logical, submissions),
        "shard_submissions_per_barrier": ratio(submissions, barriers),
        "shards_per_barrier_histogram": group_hist[:len(begin["shards"])],
        "singleton_dispatches_observed": arrivals_observed,
        "eligible_other_shard_arrival_bin_250_500_1000us": arrival_hist,
        "arithmetic_barriers_to_avoid_for_target_grouping": {
            t: max(0, barriers - maximum) for t, maximum in groups.items()
        },
        "arithmetic_sync_occupancy_at_target_grouping": {
            t: (maximum / nominal) * sync_mean_ms / (1000 * len(end["domains"])) for t, maximum in groups.items()
        } if sync_mean_ms is not None else {},
        "timing": timings,
        "rotation_evidence": rotation_evidence(result, samples, metrics, begin, end),
        "data_file_write_mib": data_write / MIB,
        "physical_wal_write_mib": wal_write / MIB,
        "data_fraction_of_file_write_traffic": ratio(data_write, data_write + wal_write),
        "pressure_writeback_pages": pressure_pages,
        "retired_dirty_images": retired_dirty,
        "pressure_writeback_page_bytes_fraction_of_data_traffic": ratio(pressure_pages * PAGE_BYTES, data_write),
        "pressure_writeback_shard_time_ns": pressure_ns,
        "pressure_writeback_us_per_page": ratio(pressure_ns, 1000 * pressure_pages),
        "checkpoint_dirty_pages": checkpoint_delta(begin, end, "checkpoint_dirty_pages"),
        "checkpoint_dirty_internal_pages": checkpoint_delta(begin, end, "checkpoint_dirty_internal_pages"),
        "pressure_writeback_internal_pages": checkpoint_delta(begin, end, "pressure_writeback_internal_pages"),
        "checkpoint_freelist_pages": checkpoint_delta(begin, end, "freelist_pages"),
        "measurements": len(measurements),
        "snapshot_histograms": state_histograms,
        "rolling_windows": len(metrics),
        "rolling_quantiles": {
            field: quantiles([w.get(field) for w in metrics]) for field in (*fields, "write_outstanding_peak")
        },
        "pearson_vs_write_outstanding_peak": coefficients(metrics, fields),
        "pearson_without_top_two_backlog_windows": coefficients(backlog_rank[2:], fields),
        "deepest_backlog_windows": backlog_rank[:5],
    }
    if include_windows:
        summary["samples"] = metrics
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    parser.add_argument("--include-windows", action="store_true")
    args = parser.parse_args()
    for path in args.captures:
        with path.open("rb") as handle:
            header_line = next(handle)
            header = json.loads(header_line)
            for line in handle:
                if not line.endswith(b"\n"):
                    break  # A running capture may be in the middle of appending a case.
                row = json.loads(line)
                if row["type"] != "mixed" or row["engine"] != "native":
                    continue
                summary = summarize(row, args.include_windows)
                summary.update(capture=str(path), binary_sha256=header["binary_sha256"],
                               source_revision=header["source_revision"],
                               header_sha256=sha256(header_line).hexdigest(), case_sha256=sha256(line).hexdigest())
                print(json.dumps(summary, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
