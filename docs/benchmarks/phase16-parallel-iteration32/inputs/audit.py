"""Check all write windows and reconcile every traced point-read 503."""

import argparse
import csv
import gzip
import json
from pathlib import Path
import re
import runpy
import sys


BENCHMARKS = Path("docs/benchmarks")
sys.path.insert(0, str(BENCHMARKS / "phase16-parallel-iteration29/inputs"))
from analyze_residual import intersection, read_native

TIMING_FIELDS = ("reader_calls", "reader_refused", "catalog_refused")


def load(path):
    return json.loads(path.read_bytes())


def trace_failures(arm, fixture):
    timings = load(arm / "compact.read-overloads.json")
    traced = {row["request"]: row for row in timings["overloads"]}
    assert len(traced) == len(timings["overloads"])
    returned_reads, refused = 0, {}
    with gzip.open(arm / "compact.csv.gz", "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["write"] == "0" and int(row["status"]) > 0:
                returned_reads += 1
                if int(row["status"]) == 503:
                    refused[int(row["request"])] = row
    assert traced.keys() == refused.keys()
    coverage = timings["timing_coverage"]
    assert sum(coverage.values()) == returned_reads
    native = read_native(arm, fixture)
    host = [json.loads(line) for line in (arm / "host-samples.jsonl").read_text().splitlines()]
    origin = fixture["start_active_ns"]
    epoch = fixture["start_epoch_us"]
    rows = []
    for request, raw in sorted(refused.items()):
        detail = traced[request]
        assert detail["status"] == 503
        assert detail["code"] == raw["outcome"] or (
            detail["code"] is None and raw["outcome"] == "INVALID_RESPONSE"
        )
        sent, done = [detail[key] for key in ("wire_sent_active_ns", "wire_received_active_ns")]
        assert int(raw["sent_us"]) * 1000 - 1000 <= sent - origin < done - origin
        assert done - origin <= int(raw["done_us"]) * 1000 + 1000
        timing = detail.get("server_timing", "")
        counters = detail["counters"]
        if not all(key in counters for key in TIMING_FIELDS):
            stage = "timing_unavailable"
        elif counters["reader_refused"]:
            stage = "reader_admission"
        elif counters["catalog_refused"]:
            stage = "catalog_admission"
        elif counters["reader_calls"]:
            stage = "after_reader_admission"
        else:
            stage = "no_recorded_reader_or_catalog_call"
        arrival = re.search(r'\barrival_elapsed_ns;desc="(\d+)"', timing)
        elapsed = int(arrival[1]) + fixture["http_origin_active_ns"] - origin if arrival else None
        sent_epoch = epoch + (sent - origin) // 1000
        end_epoch = epoch + (done - origin) // 1000
        prior = next((row for row in reversed(host) if row["epoch_us"] <= sent_epoch), None)
        later = next((row for row in host if row["epoch_us"] >= end_epoch), None)
        rows.append({
            **detail,
            "scheduled_offer_us": int(raw["due_us"]),
            "dispatch_us": int(raw["sent_us"]),
            "response_us": int(raw["done_us"]),
            "server_arrival_offset_ns": elapsed,
            "observed_stage": stage,
            "retained_native_overlaps": {
                kind: [event for event in native[kind]
                       if intersection(sent - origin, done - origin,
                                       event["start_offset_ns"], event["end_offset_ns"])]
                for kind in ("wal", "checkpoints", "groups")
            },
            "host_samples_bracketing_request": [prior, later],
        })
    return {"returned_point_reads": returned_reads, "response_timing_coverage": coverage, "point_read_503s": rows}


def audit(arm):
    fixture = load(arm / "compact.json")
    report = load(arm / "window-report.json")
    assert fixture["binary_sha256"] == report["binary_sha256"]
    assert fixture["clock_qualified"] and fixture["fixture_exit"] == 0
    assert fixture["reopened_receipts"] == fixture["expected_reopened_receipts"] == 32
    assert report["reopened_receipts"] == report["expected_reopened_receipts"] == 32
    verifier = runpy.run_path(str(BENCHMARKS / "phase16-parallel-iteration30/inputs/window-check.py"))
    rows = verifier["windows_from"](arm / "window-report.json")
    evidence = trace_failures(arm, fixture)
    host = load(arm / "host-audit.json")
    result = {
        "binary_sha256": fixture["binary_sha256"],
        "quiet_host_qualified": host["quiet_host_qualified"],
        "outcomes": fixture["outcomes"],
        "outcomes_by_operation": report["outcomes_by_operation"],
        "overall_write_p99_us": report["latency_us"]["write"]["p99"],
        "windows_below_50_ms": len(rows) - len(report["missed_window_indices"]),
        "missed_windows": [
            {"start_s": start, "end_s": end, "write_p99_us": p99}
            for start, end, p99, passed, *_ in rows if passed == "false"
        ],
        "worst_window": dict(zip(("start_s", "end_s", "write_p99_us"), max(rows, key=lambda row: row[2])[:3])),
        "reopened_receipts": fixture["reopened_receipts"],
        **evidence,
    }
    return result, rows, verifier["OUTCOMES"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arm", type=Path)
    args = parser.parse_args()
    result, rows, outcomes = audit(args.arm)
    with (args.arm / "window-check.csv").open("w", newline="") as stream:
        output = csv.writer(stream, lineterminator="\n")
        output.writerow(("start_s", "end_s", "write_p99_us", "below_50000_us", *outcomes, "other_errors"))
        output.writerows(rows)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
