"""Reconcile missed arrivals and admission bursts in captured Phase 15.2 runs."""

import argparse
from collections import Counter
from hashlib import file_digest
from itertools import groupby
import json
from pathlib import Path
import re


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def digest(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def server_arrival(row):
    # Convert the server's wall timestamp to the client monotonic clock using
    # the paired wall and monotonic samples taken just before the request.
    return row["request_started_ns"] + row["arrival_unix_ns"] - row["request_started_unix_ns"]


def interval(rows, start, end, time_field):
    before = max((row for row in rows if row[time_field] <= start), key=lambda r: r[time_field])
    after = min((row for row in rows if row[time_field] >= end), key=lambda r: r[time_field])
    return before, after


def host_interval(samples, start, end, origin):
    before, after = interval(samples, start, end, "sample_ns")
    return {
        "sample_offsets_s": [(row["sample_ns"] - origin) / 1e9 for row in (before, after)],
        "one_minute_load": [row["load"][0] for row in (before, after)],
        "driver_cpu_delta_ms": (sum(after["driver_cpu_s"]) - sum(before["driver_cpu_s"])) * 1e3,
        "server_pageins_delta": after["server"]["pageins"] - before["server"]["pageins"],
        "server_read_bytes_delta": after["server_io"]["read_bytes"] - before["server_io"]["read_bytes"],
    }


def vm_stat(samples):
    points = []
    for row in samples:
        pressure = row["pressure"]
        if not pressure or "vm_stat" not in pressure:
            continue
        counts = {}
        for line in pressure["vm_stat"]:
            match = re.fullmatch(r"(Swapins|Swapouts):\s*(\d+)\.", line)
            if match:
                counts[match[1].lower()] = int(match[2])
        if counts.keys() == {"swapins", "swapouts"}:
            points.append({"sample_ns": row["sample_ns"], **counts})
    return points


def missed_gaps(arrivals, requests, samples, maintenance, pressure, origin):
    offsets = {row["sequence"]: index for index, row in enumerate(arrivals)}
    missed = [row for row in arrivals if row["decision"] == "SCHEDULING_MISS"]
    assert not {row["sequence"] for row in missed}.intersection(row["workflow"][1] for row in requests)
    gaps = []
    for _, run in groupby(enumerate(missed), lambda item: item[1]["sequence"] - item[0]):
        cluster = [row for _, row in run]
        first = cluster[0]
        previous = arrivals[offsets[first["sequence"]] - 1]
        start, end = previous["woke_ns"], first["woke_ns"]
        completed = sorted(
            (row for row in requests if start <= row["body_completed_ns"] <= end),
            key=lambda row: row["client_completed_ns"] - row["body_completed_ns"],
            reverse=True,
        )
        worker = max(
            (row for row in requests if start <= row["client_submitted_ns"] + row["thread_wait_ns"] <= end),
            key=lambda row: row["thread_wait_ns"],
            default=None,
        )
        gap = {
            "first_sequence": first["sequence"],
            "scheduled_offset_s": (first["scheduled_ns"] - origin) / 1e9,
            "consecutive_misses": len(cluster),
            "peak_pending_at_skipped_slots": max(row["pending"] for row in cluster),
            "wake_gap_ms": (end - start) / 1e6,
            "first_wake_lateness_ms": first["generator_late_ns"] / 1e6,
            "host_samples_overlapping": sum(row["sample_ns"] <= end
                                            and row["sample_ns"] + row["sample_cost_ns"] >= start
                                            for row in samples),
            "maintenance_workflows_overlapping": sum(row["dispatched_ns"] <= end
                                                     and row["completed_ns"] >= start
                                                     for row in maintenance),
            "bodies_read_during_gap_client_resume_ms": [
                {"workflow": row["workflow"], "operation": row["operation"],
                 "delay_ms": (row["client_completed_ns"] - row["body_completed_ns"]) / 1e6}
                for row in completed
            ],
            "longest_http_worker_wait_ending_during_gap": {
                "workflow": worker["workflow"], "wait_ms": worker["thread_wait_ns"] / 1e6,
            } if worker else None,
            "enclosing_host_samples": host_interval(samples, start, end, origin),
        }
        if pressure and pressure[0]["sample_ns"] <= start <= end <= pressure[-1]["sample_ns"]:
            before, after = interval(pressure, start, end, "sample_ns")
            gap["enclosing_vm_stat"] = {
                "sample_offsets_s": [(row["sample_ns"] - origin) / 1e9 for row in (before, after)],
                "swapins_delta": after["swapins"] - before["swapins"],
                "swapouts_delta": after["swapouts"] - before["swapouts"],
            }
        gaps.append(gap)
    return gaps


def permit_attribution(row):
    if row["reason"] == "context_slots":
        return "knowledge_context_refused"
    if row["reason"] is None:
        return {
            "search": "retrieval_refused",
            "graph_rag": "retrieval_refused",
            "persistent_memory": "memory_refused",
        }[row["operation"]]
    raise ValueError(f"unexpected overload reason {row['reason']}")


def admission_bursts(requests, arrivals, summary, samples, origin, spacing):
    refused = sorted((row for row in requests if row["status"] == "OVERLOADED"), key=server_arrival)
    attributed = Counter(permit_attribution(row) for row in refused)
    assert attributed == Counter(summary["admission_delta"])
    assert all(row["http_status"] == 503 for row in refused)
    measured = summary["windows"]["measured"]
    assert len(refused) == len({row["workflow"][1] for row in refused}) == measured["error_classes"].get("admission", 0)

    cohorts = []
    for row in refused:
        if not cohorts or server_arrival(row) - server_arrival(cohorts[-1][-1]) > spacing:
            cohorts.append([])
        cohorts[-1].append(row)
    by_sequence = {row["sequence"]: row for row in arrivals}
    output = []
    for group in cohorts:
        first, last = server_arrival(group[0]), server_arrival(group[-1])
        due = [by_sequence[row["workflow"][1]]["scheduled_ns"] for row in group]
        output.append({
            "first_server_arrival_s": (first - origin) / 1e9,
            "server_arrival_span_ms": (last - first) / 1e6,
            "scheduled_span_ms": (max(due) - min(due)) / 1e6,
            "enclosing_host_samples": host_interval(samples, first, last, origin),
            "refusals": [
                {"workflow": row["workflow"], "operation": row["operation"], "suboperation": row["suboperation"],
                 "wire_reason": row["reason"], "permit_attribution": permit_attribution(row),
                 "send_to_handler_ms": (server_arrival(row) - row["request_sent_ns"]) / 1e6}
                for row in group
            ],
        })
    return output


def analyze(directory):
    operations = rows(directory / "operations.jsonl")
    window = next(row for row in operations if row["kind"] == "window_start" and row["window"] == "measured")
    measured = [row for row in operations if row.get("window") == "measured"]
    arrivals = [row for row in measured if row["kind"] == "arrival"]
    samples = [row for row in measured if row["kind"] == "host_sample"]
    maintenance = [row for row in measured if row["kind"] == "operation" and row["lane"] == "maintenance"]
    summary = json.loads((directory / "summary.json").read_text())
    first = window["first_sequence"]
    requests = [row for row in rows(directory / "http.jsonl")
                if row["workflow"][0] != "maintenance" and first <= row["workflow"][1] < first + len(arrivals)]
    assert len(requests) == summary["windows"]["measured"]["http_calls"]
    origin = window["start_ns"]
    pressure = vm_stat(samples)
    return {
        "sha256": {name: digest(directory / name) for name in ("operations.jsonl", "http.jsonl", "summary.json")},
        "missed_arrival_clusters": missed_gaps(arrivals, requests, samples, maintenance, pressure, origin),
        "admission_bursts": admission_bursts(requests, arrivals, summary, samples, origin, 1e9 / window["rate"]),
        "catalog_calls": sum(row["catalog_calls"] for row in requests),
        "max_one_minute_load": max(row["load"][0] for row in samples),
        "vm_stat_swap_delta": {key: pressure[-1][key] - pressure[0][key] for key in ("swapins", "swapouts")},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("controls", type=Path, help="captured Phase 15.2 local-controls directory")
    args = parser.parse_args()
    print(json.dumps({backend: analyze(args.controls / f"1-candidate-{backend}")
                      for backend in ("sqlite", "native")}, indent=2))
