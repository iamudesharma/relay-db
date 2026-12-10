"""Reduce matched full Native diagnostics and join HTTP requests to shard groups."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import sys

REPO = next(parent for parent in Path(__file__).resolve().parents if (parent / "scripts" / "phase16").is_dir())
sys.path.insert(0, str(REPO / "scripts" / "phase16"))

from analyze_native_writes_i16 import ByStart, load_rows, parse_timing
from capacity import coordinates


GROUP_FIELDS = ("prepare", "stage", "serialize", "checkpoint_wait", "writeback", "publish")
MATCH_FIELDS = ("backend", "rate", "duration_s", "shards", "records_per_write",
                "group_us", "wal_mode", "tenant_policy", "organization_count",
                "user_partition_count", "offered", "early_document_encoding",
                "prepared_compact")
WORKLOAD_FIELDS = (*MATCH_FIELDS, "dispatched", "outcomes", "clock_qualified",
                   "reopened_receipts", "expected_reopened_receipts")
HTTP_FIELDS = ("end_to_end_ns", "after_dispatch_ns", "send_delay_ns", "writer_queue_ns",
               "writer_service_ns", "commit_stage_ns", "commit_publish_ns",
               "commit_wal_inclusive_ns", "wal_physical_sync_ns")


def distribution(values):
    ordered = sorted(values)
    count = len(ordered)
    if count == 0:
        return {"samples": 0}
    result = {"samples": count, "sum_ns": sum(ordered), "max_ns": ordered[-1]}
    for percentile in (50, 95, 99):
        result[f"p{percentile}_ns"] = ordered[math.ceil(count * percentile / 100) - 1]
    return result


def group_row(event, start):
    return {
        "shard": event["shard"],
        "first_sequence": event["first_sequence"],
        "group_start_offset_ns": event["started_ns"] - start,
        "transactions": event["transactions"],
        "staged_pages": event.get("writeback_detail", {}).get("staged_pages"),
        "engine_queue_ns": event["started_ns"] - event["queued_ns"],
        "group_total_ns": event["finished_ns"] - event["started_ns"],
        "commit_wal_inclusive_ns": event["wal_finished_ns"] - event["wal_started_ns"],
        "stage_per_transaction_ns": event["stage_ns"] // event["transactions"],
        **{f"commit_{phase}_ns": event[f"{phase}_ns"] for phase in GROUP_FIELDS},
    }


def host_memory(summary):
    snapshots = []
    for key in ("host_before", "host_after"):
        counters = {}
        for line in summary[key].get("vm_stat", "").splitlines():
            label, separator, value = line.partition(":")
            if separator and value.strip().rstrip(".").isdigit():
                counters[label] = int(value.strip().rstrip("."))
        snapshots.append(counters)
    before, after = snapshots
    vm_deltas = {name: after[name] - before[name] for name in (
        "Pageins", "Pageouts", "Swapins", "Swapouts", "Decompressions", "Compressions",
    ) if name in before and name in after}
    process = {}
    for counter in ("pageins", "faults"):
        deltas = []
        for earlier, later in zip(summary["samples"], summary["samples"][1:]):
            first, second = earlier.get("server_process") or {}, later.get("server_process") or {}
            if counter in first and counter in second:
                deltas.append({
                    "count": second[counter] - first[counter],
                    "sample_end_us": later["issued_us"],
                    "driver_queue_depth": later["queue"],
                })
        process[counter] = {
            "sum_sample_deltas": sum(delta["count"] for delta in deltas),
            "largest_sample_deltas": sorted(deltas, key=lambda delta: -delta["count"])[:5],
        }
    return {"host_vm_stat_deltas": vm_deltas, "fixture_process_sample_deltas": process}


def reduce(capture):
    prefix = capture / "compact"
    summary = json.loads(prefix.with_suffix(".json").read_text())
    start = summary["start_active_ns"]
    stop = start + summary["duration_s"] * 1_000_000_000
    origin = summary["http_origin_active_ns"]
    native = load_rows(prefix.with_suffix(".native-trace.jsonl"))
    if not native or native[-1]["kind"] != "end" or native[-1].get("mode", "full") != "full":
        raise ValueError(f"{capture}: requires a complete Native full trace")

    native_counts = Counter(event["kind"] for event in native[:-1])
    by_shard = defaultdict(list)
    wal_members = defaultdict(list)
    groups = []
    for event in native[:-1]:
        if event["kind"] == "commit":
            by_shard[event["shard"]].append(event)
            if start <= event["started_ns"] < stop:
                groups.append(group_row(event, start))
        elif event["kind"] == "wal":
            for member in event["members"]:
                wal_members[member["shard"]].append({
                    "queued_ns": member["queued_ns"], "group": event,
                })
    group_index = {shard: ByStart(rows) for shard, rows in by_shard.items()}
    member_index = {shard: ByStart(rows, "queued_ns") for shard, rows in wal_members.items()}
    no_rows = ByStart([])

    joins = Counter()
    requests = []
    for event in load_rows(prefix.with_suffix(".http-trace.jsonl")):
        joins["http_trace_records"] += 1
        if event["outcome"] != "OK" or event["done_active_ns"] >= stop:
            continue
        joins["eligible_successful_in_window"] += 1
        request = int(event["request"])
        shard = 1 if summary["shards"] == 1 else coordinates(request)[0] + 1
        due, sent, done = (event[field + "_active_ns"] for field in ("due", "sent", "done"))
        row = {
            "request": request, "shard": shard, "offer_offset_ns": due - start,
            "end_to_end_ns": done - due, "after_dispatch_ns": done - sent,
            "send_delay_ns": sent - due,
        }
        requests.append(row)
        durations, offsets = parse_timing(event.get("server_timing") or "")
        if not {"arrival", "writer_enqueued", "writer_started"} <= offsets.keys() or "writer_service" not in durations:
            joins["missing_writer_offsets"] += 1
            continue
        arrival, enqueued, began = (origin + offsets[field] for field in (
            "arrival", "writer_enqueued", "writer_started",
        ))
        finished = began + durations["writer_service"]
        if not due <= sent <= arrival <= enqueued <= began <= done or finished > done + 1000:
            joins["invalid_writer_order"] += 1
            continue
        joins["valid_writer_span"] += 1
        row.update(writer_queue_ns=began - enqueued, writer_service_ns=finished - began)
        matching = [group for group in group_index.get(shard, no_rows).between(began, finished + 1000)
                    if group["finished_ns"] <= finished + 1000]
        if len(matching) != 1:
            joins["missing_group" if not matching else "ambiguous_group"] += 1
            continue
        joins["matched_group"] += 1
        group, = matching
        row.update(group_row(group, start))
        wal_start, wal_end = group["wal_started_ns"], group["wal_finished_ns"]
        matching = [member["group"] for member in member_index.get(shard, no_rows).between(wal_start, wal_end)
                    if member["group"]["sync_finished_ns"] <= wal_end]
        if len(matching) != 1:
            joins["missing_wal" if not matching else "ambiguous_wal"] += 1
            continue
        joins["matched_wal"] += 1
        wal, = matching
        row.update(wal_start_offset_ns=wal["sync_started_ns"] - start,
                   wal_physical_sync_ns=wal["sync_finished_ns"] - wal["sync_started_ns"])

    def summarize_rows(groups, requests):
        group_fields = ("group_total_ns", "engine_queue_ns", "commit_wal_inclusive_ns",
                        "stage_per_transaction_ns", *(f"commit_{field}_ns" for field in GROUP_FIELDS))
        transaction_count = sum(row["transactions"] for row in groups)
        return {
            "native_groups": len(groups),
            "native_transactions": transaction_count,
            "stage_per_transaction_weighted_ns": (
                sum(row["commit_stage_ns"] for row in groups) // transaction_count
                if transaction_count else None
            ),
            "native_groups_by_transactions": dict(sorted(Counter(row["transactions"] for row in groups).items())),
            "native_metrics": {name: distribution(row[name] for row in groups) for name in group_fields},
            "http_writes": len(requests),
            "http_writes_at_least_50ms": sum(row["end_to_end_ns"] >= 50_000_000 for row in requests),
            "http_metrics": {
                name: distribution(row[name] for row in requests if name in row)
                for name in HTTP_FIELDS
            },
        }

    return {
        "schema_version": 1,
        "workload": {name: summary[name] for name in WORKLOAD_FIELDS},
        "binary_sha256": summary["binary_sha256"],
        "host_memory": host_memory(summary),
        "native_feature_evidence": {
            "adaptive_group_waits": (
                summary["native_after"][0]["group_diagnostics"]["adaptive_waits"]
                - summary["native_before"][0]["group_diagnostics"]["adaptive_waits"]
            ),
            "background_checkpoints": sum(
                event.get("operation") == "background_checkpoint" for event in native
            ),
        },
        "capture_counts": native_counts,
        "trace_dropped": native[-1]["dropped"],
        "joins": joins,
        "scope": {
            "native_groups": "successful traced shard commit groups starting in the offer window",
            "http_writes": "successful traced writes completing inside the offer window",
            "commit_stage": "elapsed Native transaction staging minus receipt preparation callbacks",
            "stage_per_transaction": "group stage divided by committed count; no per-request timing claim",
        },
        "all": summarize_rows(groups, requests),
        "by_shard": {str(shard): summarize_rows(
            [row for row in groups if row["shard"] == shard],
            [row for row in requests if row["shard"] == shard],
        ) for shard in sorted(by_shard)},
        "largest_requests": sorted(requests, key=lambda row: (-row["end_to_end_ns"], row["request"]))[:10],
        "largest_stage_groups": sorted(groups, key=lambda row: (-row["commit_stage_ns"], row["group_start_offset_ns"]))[:10],
        "largest_publication_groups": sorted(groups, key=lambda row: (-row["commit_publish_ns"], row["group_start_offset_ns"]))[:10],
    }


def compare(reference_report, candidate_report):
    arms = [json.loads(report.read_text()) for report in (reference_report, candidate_report)]
    if any(arms[0]["workload"][name] != arms[1]["workload"][name] for name in MATCH_FIELDS):
        raise ValueError("diagnostic workloads differ")
    for arm in arms:
        if not arm["workload"]["clock_qualified"] or arm["trace_dropped"] != 0:
            raise ValueError("candidate and reference must have qualified lossless traces")
        if not all(arm["native_feature_evidence"].values()):
            raise ValueError("expected measured adaptive grouping and background checkpoints")
        if (arm["workload"]["reopened_receipts"] != arm["workload"]["expected_reopened_receipts"]
                or arm["workload"]["reopened_receipts"] != 32):
            raise ValueError("receipt replay incomplete")

    def compare_scope(reference, candidate):
        result = {
            "native_groups": {"reference": reference["native_groups"], "candidate": candidate["native_groups"]},
            "native_transactions": {"reference": reference["native_transactions"], "candidate": candidate["native_transactions"]},
        }
        for kind in ("native_metrics", "http_metrics"):
            result[kind] = {}
            for name, before in reference[kind].items():
                after = candidate[kind][name]
                statistics = ("p50_ns", "p95_ns", "p99_ns", "max_ns")
                result[kind][name] = {
                    field: {"reference": before.get(field), "candidate": after.get(field)}
                    for field in statistics
                }
        return result

    reference, candidate = arms
    return {
        "workload_match": {name: reference["workload"][name] for name in MATCH_FIELDS},
        "reference_binary_sha256": reference["binary_sha256"],
        "candidate_binary_sha256": candidate["binary_sha256"],
        "join_coverage": {"reference": reference["joins"], "candidate": candidate["joins"]},
        "host_memory": {name: arm.get("host_memory") for name, arm in zip(("reference", "candidate"), arms)},
        "all": compare_scope(reference["all"], candidate["all"]),
        "by_shard": {
            shard: compare_scope(reference["by_shard"][shard], candidate["by_shard"][shard])
            for shard in reference["by_shard"]
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture_or_reference_report", type=Path)
    parser.add_argument("--compare-to", type=Path, metavar="CANDIDATE_REPORT")
    args = parser.parse_args()
    if args.compare_to:
        result = compare(args.capture_or_reference_report, args.compare_to)
    else:
        result = reduce(args.capture_or_reference_report)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
