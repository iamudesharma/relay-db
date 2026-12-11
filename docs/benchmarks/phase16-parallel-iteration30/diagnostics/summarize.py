"""Reconcile frozen Native diagnostics with their HTTP and timing captures."""

from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import re
import sys


HERE = Path(__file__).resolve().parent
BENCHMARKS = HERE.parents[1]
SECOND_NS = 1_000_000_000
WINDOW_S = 10
sys.path.insert(0, str(BENCHMARKS / "phase8-6-native/operations"))
from paced_http import coordinates  # noqa: E402


def read_http(capture):
    outcomes = Counter()
    overloads = {}
    with gzip.open(capture / "compact.csv.gz", "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            outcomes[row["outcome"]] += 1
            if row["outcome"] == "OVERLOADED":
                assert row["write"] == "0" and row["status"] == "503"
                request = int(row["request"])
                assert request not in overloads
                overloads[request] = row
    return outcomes, overloads


def diagnostic(name):
    capture = HERE / name
    fixture = json.loads((capture / "compact.json").read_bytes())
    timing = json.loads((capture / "compact.read-overloads.json").read_bytes())
    outcomes, overloads = read_http(capture)
    assert outcomes == fixture["outcomes"] and sum(outcomes.values()) == fixture["offered"]
    assert len(timing["overloads"]) == len(overloads)
    assert {event["request"] for event in timing["overloads"]} == set(overloads)
    rows = []
    for event in timing["overloads"]:
        request = event["request"]
        assert event["shard"] == coordinates(request)[0] + 1
        assert event["status"] == 503 and event["code"] == "OVERLOADED"
        durations = dict(re.findall(r"\b(\w+);dur=(\d+\.\d+)", event["server_timing"]))
        counters = dict(re.findall(r'\b(\w+);desc="(\d+)"', event["server_timing"]))
        assert event["counters"] == {key: int(counters[key]) for key in event["counters"]}
        rows.append({
            "request": request,
            "shard": event["shard"],
            "offer_us": int(overloads[request]["due_us"]),
            "reader_queue_ms": float(durations["reader_queue"]),
            **event["counters"],
        })
    return {
        **{key: fixture[key] for key in (
            "rate", "duration_s", "offered", "outcomes", "binary_sha256", "clock_qualified",
            "fixture_exit", "reopened_receipts", "expected_reopened_receipts",
        )},
        "timing_coverage": timing["timing_coverage"],
        "read_overloads": sorted(rows, key=lambda row: row["request"]),
    }


def historical():
    prior = BENCHMARKS / "phase16-parallel-iteration29"
    residual = json.loads((prior / "residual.json").read_bytes())
    events = residual["iteration28"]["overload_responses"]
    windows = []
    width = WINDOW_S * SECOND_NS
    for start in sorted({event["offer_offset_ns"] // width * width for event in events}):
        cohort = [event for event in events if start <= event["offer_offset_ns"] < start + width]
        assert all(event["operation"] == "read" and event["status"] == 503 for event in cohort)
        completion_times = [event["response_offset_ns"] for event in cohort]
        elapsed = [event["response_offset_ns"] - event["dispatch_offset_ns"] for event in cohort]
        windows.append({
            "window_start_s": start // SECOND_NS,
            "responses_by_shard": dict(sorted(Counter(event["shard"] for event in cohort).items())),
            "earliest_offer_ns": min(event["offer_offset_ns"] for event in cohort),
            "latest_offer_ns": max(event["offer_offset_ns"] for event in cohort),
            "completion_spread_ns": max(completion_times) - min(completion_times),
            "min_post_dispatch_ns": min(elapsed),
            "max_post_dispatch_ns": max(elapsed),
        })
    return {"read_overloads": len(events), "had_server_timing": False, "windows": windows}


if __name__ == "__main__":
    print(json.dumps({
        "iteration29_iteration28": historical(),
        "frozen_diagnostic_180s": diagnostic("frozen-diagnostic-180s"),
        "frozen_pressure_75s": diagnostic("frozen-pressure-75s"),
    }, indent=2))
