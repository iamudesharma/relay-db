#!/usr/bin/env python3
"""Summarize matched IVF mutation runs and compare unchanged rankings."""

import argparse
import json
import math
from collections import Counter
from pathlib import Path
from statistics import mean, median


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def p(values, percentile):
    if not values:
        return None
    return sorted(values)[math.ceil(percentile * len(values)) - 1]


def control(data):
    return {
        (row["query"], row["disk_probes"]): row.get("ids")
        for row in data
        if row["event"] == "query" and row["codec"] == "disk_ivf_int8"
    }


def concurrent_summary(data):
    groups = {"covered": [], "journal_exhausted": [], "base_released": [], "metadata_control": []}
    for row in data:
        if row["event"] != "mutation_concurrent_query":
            continue
        group = "covered"
        if row["arm"] == "release_then_full":
            group = "base_released"
        elif row["case"] == "mixed-1000":
            group = "journal_exhausted"
        elif row["case"] == "metadata-only":
            group = "metadata_control"
        groups[group].append(row)

    result = {}
    for name, rows in groups.items():
        hits = [row for row in rows if "error" not in row]
        latencies = [row["ms"] for row in hits]
        recall = [row["recall_at_10"] for row in hits if "recall_at_10" in row]
        result[name] = {
            "offered": len(rows),
            "probes": sorted({row.get("query", 0) for row in rows}),
            "returned": len(hits),
            "incomplete": sum(row.get("incomplete", False) for row in hits),
            "complete": sum(row.get("incomplete") is False for row in hits),
            "errors": dict(Counter(row["error"] for row in rows if "error" in row)),
            "journal_overlay_results": sum(
                row.get("plan_details", {}).get("disk", {}).get("overlay", {}).get("journal_entries", 0) > 0
                for row in hits
            ),
            "returned_before_publication_completed": sum(
                row.get("query_end_ms", math.inf) <= row.get("publication_end_ms", -1)
                for row in hits
            ),
            "mean_recall_at_10": mean(recall) if recall else None,
            "query_p50_ms": p(latencies, 0.50),
            "query_p95_ms": p(latencies, 0.95),
            "query_p99_ms": p(latencies, 0.99),
        }
    return result


def report(data, baseline=None):
    actual = control(data)
    report = {
        "unchanged_expected_rankings": len(actual),
        "unchanged_returned_rankings": sum(ids is not None for ids in actual.values()),
        "unchanged_recall_32_probes": mean(
            row["recall_at_10"]
            for row in data
            if row["event"] == "query" and row["disk_probes"] == 32 and "error" not in row
        ),
        "concurrent": concurrent_summary(data),
        "cases": {},
    }
    if baseline is not None:
        ref = control(baseline)
        assert ref.keys() == actual.keys()
        report["unchanged_ordered_rankings"] = sum(
            actual[key] is not None and actual[key] == ref[key] for key in ref
        )
    references = {row["case"]: row["ids"] for row in data if row["event"] == "mutation_reference"}
    comparisons = Counter()
    for row in data:
        if row["event"] not in ("mutation_query", "mutation_concurrent_query") or "error" in row:
            continue
        # The earlier repeated-probe capture did not record its fixed ordinal.
        exact = references[row["case"]][row.get("query", 0)]
        recall = len(set(row["ids"]).intersection(exact)) / 10
        assert math.isclose(recall, row["recall_at_10"])
        comparisons[row["event"]] += 1
    report["updated_exact_reference_comparisons"] = dict(comparisons)
    for row in data:
        event = row["event"]
        if event == "mutation_ack":
            case = report["cases"].setdefault(row["case"], {})
            case["transactions"] = len(row["ack_ms"])
            case["ack_total_ms"] = sum(row["ack_ms"])
            case["ack_p95_ms"] = p(row["ack_ms"], 0.95)
        if event == "mutation_concurrent_query":
            report["cases"][row["case"]].setdefault("concurrent", {})[row["arm"]] = row
        if event == "mutation_reopen":
            report["reopen"] = row
        if event == "native_reservations":
            report["native_reservations"] = row
        if event != "mutation_publish":
            continue
        case_name, arm = row["case"], row["arm"]
        queries = [
            x for x in data
            if x["event"] == "mutation_query" and x["case"] == case_name and x["arm"] == arm
        ]
        successes = [x for x in queries if "error" not in x]
        iq = [x["plan_details"]["disk"] for x in successes if "disk" in x["plan_details"]]
        times = [x["ms"] for x in successes]
        report["cases"][case_name][arm] = {
            "publication_ms": row["ms"],
            "derived_published_bytes": row["derived_published_bytes"],
            "incremental": row["incremental"],
            "offered": len(queries),
            "successful": len(successes),
            "ivf_queries": len(iq),
            "recall_at_10": mean(x["recall_at_10"] for x in successes) if successes else None,
            "query_p50_ms": median(times) if times else None,
            "query_p95_ms": p(times, 0.95),
            "query_p99_ms": p(times, 0.99),
            "p95_logical_candidate_bytes": p([value["bytes_read"] for value in iq], 0.95),
            "p95_scanned_candidates": p([value["rows_scanned"] for value in iq], 0.95),
        }
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("historical", type=Path, nargs="?",
                        help="prior capture with identical query geometry")
    args = parser.parse_args()
    versions = {
        backend: report(
            rows(args.capture / f"ivf-esci-100k-{backend}.jsonl"),
            rows(args.historical / f"esci-100k-{backend}.jsonl") if args.historical else None,
        )
        for backend in ("native", "sqlite")
    }
    print(json.dumps(versions, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
