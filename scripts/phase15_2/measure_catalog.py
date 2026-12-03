"""Run serial matched Phase 15.2 controls and attribute opt-in catalog timings."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / "phase15_1"))
import measure
from summarize import digest, rows, stats, summarize


PHASE15_1 = "8d886c4492de4b238b65ad254a5797be497b346c49c9390f85deff02ef1e18c7"
FIELDS = ("catalog_queue_ms", "catalog_service_ms", "catalog_calls", "catalog_refused")


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")


def catalog_statistics(requests):
    timed = [row for row in requests if all(field in row for field in FIELDS)]
    calls = [row for row in timed if row["catalog_calls"] > 0]
    refused = [row for row in timed if row["catalog_refused"] > 0]
    return {
        "http_requests": len(requests),
        "requests_with_catalog_header": len(timed),
        "requests_with_catalog_calls": len(calls),
        "catalog_calls": sum(row["catalog_calls"] for row in timed),
        "catalog_refusals": sum(row["catalog_refused"] for row in timed),
        "catalog_queue_ms_on_call": stats([row["catalog_queue_ms"] for row in calls]),
        "catalog_service_ms_on_call": stats([row["catalog_service_ms"] for row in calls]),
        "catalog_refusal_statuses": dict(Counter(
            f"{row['status']}/{row['reason']}" if row.get("reason") else row["status"] for row in refused)),
    }


def summarize_catalog(directory):
    named_windows = {row["window"]: row for row in rows(directory / "operations.jsonl")
                     if row["kind"] == "window_start"}
    requests = list(rows(directory / "http.jsonl"))
    output = {}
    for name, window in named_windows.items():
        first, offered = window["first_sequence"], window["offered"]
        lanes = defaultdict(list)
        for row in requests:
            lane, sequence = row["workflow"]
            if lane != "maintenance" and first <= sequence < first + offered:
                lanes[lane].append(row)
        foreground = [row for lane_requests in lanes.values() for row in lane_requests]
        output[name] = {**catalog_statistics(foreground),
                        "by_lane": {lane: catalog_statistics(lane_requests) for lane, lane_requests in lanes.items()}}
    output["background_maintenance"] = catalog_statistics(
        [row for row in requests if row["workflow"][0] == "maintenance"])
    return output


def utc():
    return datetime.now(timezone.utc).isoformat()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(args):
    sqlite, native = args.sqlite.resolve(), args.native.resolve()
    fingerprints = {sqlite: digest(sqlite), native: digest(native)}
    if args.reference:
        reference = args.reference.resolve()
        require(digest(reference) == PHASE15_1, "Phase 15.1 reference fingerprint mismatch")
        fingerprints[reference] = PHASE15_1
    args.output.mkdir(parents=True)
    driver = Path(measure.__file__).resolve()
    write(args.output / "series-configuration.json", {
        "host_class": args.host_class, "seconds": args.seconds, "warmup_seconds": args.warmup,
        "repeats": args.repeats, "driver_sha256": digest(driver), "wrapper_sha256": digest(Path(__file__)),
        "binary_sha256": {str(path): sha for path, sha in fingerprints.items()},
    })

    failed = False
    environment = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}
    with (args.output / "processes.jsonl").open("x", buffering=1) as ledger:
        for repeat in range(1, args.repeats + 1):
            arms = [("candidate-sqlite", "sqlite", sqlite), ("candidate-native", "native", native)]
            if args.reference:
                arms = [("reference-native", "native", reference), ("reference-sqlite", "sqlite", reference), *arms]
            if repeat % 2 == 0:
                arms.reverse()
            for label, backend, binary in arms:
                name = f"{repeat}-{label}"
                out = args.output / name
                require(digest(binary) == fingerprints[binary], f"{name} executable changed before launch")
                command = [sys.executable, str(driver), str(out), "--backend", backend, "--binary", str(binary),
                           "--seconds", str(args.seconds), "--warmup", str(args.warmup),
                           "--host-class", args.host_class]
                began = utc()
                print(began, name, flush=True)
                with (args.output / f"{name}.log").open("x") as log:
                    status = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False,
                                            env=environment).returncode
                result = dict(name=name, start=began, end=utc(), exit=status, command=command,
                              binary_sha256=fingerprints[binary], reconciled=False)
                if status == 0:
                    try:
                        summary = summarize(out)
                        require(digest(binary) == summary["config"]["runtime_sha256"] == fingerprints[binary],
                                f"{name} executable changed during measurement")
                        summary["catalog_timing"] = summarize_catalog(out)
                        write(out / "summary.json", summary)
                        result["reconciled"] = True
                        measured, catalog = summary["windows"]["measured"], summary["catalog_timing"]["measured"]
                        result["measured"] = {key: measured[key] for key in (
                            "offered", "completed_in_window", "missed", "drain", "error_classes", "passed")}
                        result["catalog_timing"] = {key: catalog[key] for key in (
                            "http_requests", "requests_with_catalog_header", "catalog_calls", "catalog_refusals")}
                        if label.startswith("candidate"):
                            require(catalog["requests_with_catalog_header"] == measured["http_calls_with_server_arrival"] > 0,
                                    f"{name} missing per-request catalog timing headers")
                    except (AssertionError, KeyError, OSError, ValueError) as error:
                        result["error"] = str(error) or type(error).__name__
                failed |= not (result.get("measured", {}).get("passed", False) and "error" not in result)
                print(json.dumps(result, sort_keys=True), file=ledger)
                print(json.dumps(result, sort_keys=True), flush=True)
    return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new evidence directory")
    parser.add_argument("--sqlite", type=Path, required=True, help="SQLite-default release with graph,studio")
    parser.add_argument("--native", type=Path, required=True, help="Native-only release with graph,studio,shared WAL")
    parser.add_argument("--reference", type=Path, help="preserved Phase 15.1 dual-backend executable")
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--host-class", choices=("shared", "dedicated"), default="shared")
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.seconds <= 7200 or not 0 <= args.warmup <= 180 or args.repeats < 1:
        parser.error("verification needs Python assertions, 1–7200 seconds, 0–180 warmup seconds and at least one repeat")
    sys.exit(run(args))


if __name__ == "__main__":
    main()
