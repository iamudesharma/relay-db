#!/usr/bin/env python3
"""Screen bounded reader queues or derive refusal evidence from runtime JSONL."""

import argparse
from bisect import bisect_right
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path.cwd() / "scripts"))
from benchmark_phase83 import host, inputs, make_sampler, run, utc
from benchmark_phase84 import scenario
from benchmark_phase8_native import probe, sha256
from report_phase83 import validate_window


def capture(args):
    cases = []
    for depth in dict.fromkeys(args.depths):
        config = scenario("native-compact-events", 4, args.seconds, 1300)
        config["name"] = f"native-compact-events-read-{depth}"
        config["environment"].update(PHASE85_READ_DIAGNOSTICS="1", PHASE85_READ_QUEUE=str(depth))
        cases.append(config)
    binary = args.binary.resolve()
    provenance = inputs()
    runner = Path(__file__).resolve()
    if runner.is_relative_to(Path.cwd()):
        runner = runner.relative_to(Path.cwd())
    for script in (Path("scripts/benchmark_phase84.py"), runner):
        provenance[str(script)] = sha256(script)
    root = args.fixtures.resolve()
    root.mkdir(parents=True, exist_ok=True)
    collect = make_sampler()

    def sample(pid):
        return {**collect(pid), "host_load_1_5_15": os.getloadavg()}

    header = {
        "type": "environment", "utc": utc(), "suite": "read-queue",
        "source_revision": probe("git", "rev-parse", "HEAD"),
        "source_files_sha256": provenance, "binary_sha256": sha256(binary),
        "compiler": probe("rustc", "--version", "--verbose"), "build_profile": "release", "host": host(),
        "configuration": cases, "expected_cases": args.repeats * len(cases), "repeats": args.repeats,
    }
    with args.output.open("x", buffering=1) as out:
        print(json.dumps(header), file=out)
        for trial in range(1, args.repeats + 1):
            order = list(enumerate(cases))
            if trial % 2 == 0:
                order.reverse()
            for i, config in order:
                print(trial, config["name"], flush=True)
                result = run(binary, root, config, sample, 2)
                print(json.dumps({
                    **result, "trial": trial, "case_index": i, "configuration": config,
                }), file=out)


def bracket(samples, times, event_ms):
    boundary = bisect_right(times, event_ms)
    previous = samples[boundary - 1] if boundary else None
    following = samples[boundary] if boundary < len(samples) else None
    return previous, following


def correlate(event, shard, sampler, times, processes):
    event_ns = event.get("observed_ns", event.get("finished_ns"))
    event_ms = event_ns / 1_000_000
    a, b = bracket(sampler, times, event_ms)
    detail = {}
    if a is not None and b is not None:
        shard_a = next((row for row in a["shards"] if row["shard"] == shard), None)
        shard_b = next((row for row in b["shards"] if row["shard"] == shard), None)
        domain_a = next((row["stats"] for row in a["domains"] if shard in row["shards"]), None)
        domain_b = next((row["stats"] for row in b["domains"] if shard in row["shards"]), None)
        detail["runtime_sample_elapsed_ms"] = [a["elapsed_ms"], b["elapsed_ms"]]
        if shard_a is not None and shard_b is not None:
            detail["shard_checkpoint_delta"] = {
                k: shard_b["checkpoints"][k] - shard_a["checkpoints"][k]
                for k in ("completed", "forced", "data_sync_ns", "metadata_sync_ns",
                          "pressure_writeback_ns")
            }
            detail["shard_data_io_delta"] = {
                k: shard_b["data"][k] - shard_a["data"][k]
                for k in ("reads", "writes", "read_bytes", "write_bytes", "sync_ns")
            }
            detail["shard_snapshot_and_dirty_counts"] = [
                {k: s["working_set"][k] for k in ("active_snapshots", "dirty_cache_pages")}
                for s in (shard_a, shard_b)
            ]
        if domain_a is not None and domain_b is not None:
            detail["domain_delta"] = {
                k: domain_b[k] - domain_a[k]
                for k in ("barriers", "logical_transactions", "sync_ns", "coordinator_busy_ns")
            }
        detail["native_reservations"] = [
            {k: sample["native_memory_breakdown"][k]
             for k in ("capacity_bytes", "reserved_bytes", "peak_reserved_bytes")}
            if sample.get("native_memory_breakdown") else None
            for sample in (a, b)
        ]
    if processes:
        # The parent sample clock starts before spawning the benchmark binary.
        nearest = min(processes, key=lambda row: abs(row["elapsed_ms"] - event_ms))
        detail["nearest_process_sample_on_parent_clock"] = {
            k: nearest[k]
            for k in ("elapsed_ms", "host_load_1_5_15", "resident_bytes", "running_threads",
                      "context_switches", "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches")
            if k in nearest
        }
    return {**event, "observations": detail}


def latency_gates(reads, writes):
    read_p99 = {"status": "indeterminate", "lower_ns": None, "upper_ns": None}
    rank = (99 * reads["completed"] + 99) // 100
    if rank:
        observed = 0
        for upper, count in reads["scheduled_to_completion"].get("bins_upper_ns_count", []):
            observed += count
            if observed >= rank:
                step = max(1, (1 << (upper.bit_length() - 1)) // 16)
                lower = upper - step + 1
                status = "pass" if upper < 3_000_000 else "miss" if lower >= 3_000_000 else "indeterminate"
                read_p99 = {"status": status, "lower_ns": lower, "upper_ns": upper}
                break
    late = writes["completed_at_or_above_50ms"]
    completed = writes["completed"]
    write_threshold = {
        "status": ("pass" if late * 100 <= completed else "miss") if completed else "indeterminate",
        "completed": completed,
        "completed_at_or_above_50ms": late,
    }
    return {"read_p99_below_3ms": read_p99, "writes_below_50ms": write_threshold}


def report(args):
    for path in args.inputs:
        with path.open() as f:
            for line in f:
                row = json.loads(line)
                if row["type"] == "failure":
                    print(json.dumps({
                        **row, "type": "read_capture_failure", "capture": str(path),
                    }, sort_keys=True))
                    continue
                if row["type"] != "mixed":
                    continue
                validate_window(row)
                result = row["result"]
                diag = result.get("read_diagnostics")
                environment = row["configuration"].get("environment", {})
                if environment.get("PHASE85_READ_DIAGNOSTICS") == "1":
                    expected_depth = int(environment["PHASE85_READ_QUEUE"])
                    if diag is None or diag["read_queue_per_shard"] != expected_depth or diag["write_queue_per_shard"] != 32:
                        raise ValueError(f"{path} trial {row['trial']} case {row['case_index']}: "
                                         "configured read diagnostics or queue depth missing")
                late_by_shard = sum(s["write"]["completed_at_or_above_50ms"] for s in result["shard_results"])
                if late_by_shard != result["write"]["completed_at_or_above_50ms"]:
                    raise ValueError("late write total disagrees with shard counters")
                stats = {
                    "type": "read_refusal_summary", "capture": str(path),
                    "trial": row["trial"], "case_index": row["case_index"],
                    "engine": row["engine"], "profile": row["configuration"]["name"],
                    "duration_seconds": result["seconds"],
                    "read_p99_us": result["read"]["scheduled_to_completion"]["p99_us"],
                    "write_p99_us": result["write"]["scheduled_to_completion"]["p99_us"],
                    "latency_gates": latency_gates(result["read"], result["write"]),
                    "in_window_written_rows_s": result["write"]["records_per_second"],
                    "losses": {
                        lane: {key: result[lane][key]
                               for key in ("queue_refused", "scheduler_expired", "worker_errors")}
                        for lane in ("read", "write")
                    },
                    "read_queue_depth": diag["read_queue_per_shard"] if diag
                    else result.get("read_queue_per_shard", result["queue_per_shard_per_lane"]),
                    "exact_event_timestamps_available": diag is not None,
                    "peak_outstanding_reads_at_second_end": max(
                        b[0] for b in result["outstanding_reads_writes_at_each_second_end"]
                    ),
                    "shards": [{
                        "shard": shard["shard"],
                        "harness_queue_full": shard["read"]["queue_refused"],
                        "generator_expired": shard["read"]["scheduler_expired"],
                        "worker_failure": shard["read"]["worker_errors"],
                        "slow_write_completion": shard["write"]["completed_at_or_above_50ms"],
                    } for shard in result["shard_results"]],
                }
                if diag is not None:
                    sampler = sorted(
                        (s for s in result["phase83_observations"]
                         if "elapsed_ms" in s and "shards" in s and "domains" in s),
                        key=lambda s: s["elapsed_ms"],
                    )
                    times = [s["elapsed_ms"] for s in sampler]
                    processes = row.get("process_samples", [])
                    for totals, trace in zip(stats["shards"], diag["shards"], strict=True):
                        if totals["shard"] != trace["shard"]:
                            raise ValueError("read diagnostic shard ID mismatch")
                        totals["event_groups"] = groups = {}
                        for category in ("harness_queue_full", "generator_expired", "worker_failure",
                                         "slow_completion", "slow_write_completion"):
                            group = trace[category]
                            if category in totals and totals[category] != group["count"]:
                                raise ValueError(f"{category} diagnostic total mismatch")
                            if len(group["samples"]) > min(group["count"], diag["sample_limit_per_shard_per_event_type"]):
                                raise ValueError(f"{category} diagnostic sample limit exceeded")
                            if "reasons" in group and sum(group["reasons"].values()) != group["count"]:
                                raise ValueError(f"{category} diagnostic reasons don't reconcile")
                            groups[category] = {
                                **group, "unretained": group["count"] - len(group["samples"]),
                                "samples": [correlate(event, trace["shard"], sampler, times, processes)
                                            for event in group["samples"]],
                            }
                print(json.dumps(stats, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    screen = commands.add_parser("capture", help="compare 32 and 64 waiting reads per shard")
    screen.add_argument("binary", type=Path)
    screen.add_argument("output", type=Path)
    screen.add_argument("--fixtures", type=Path, required=True)
    screen.add_argument("--seconds", type=int, default=120)
    screen.add_argument("--repeats", type=int, default=2)
    screen.add_argument("--depths", type=int, choices=(32, 64), nargs="+", default=(32, 64))
    screen.set_defaults(handler=capture)
    analyze = commands.add_parser("report", help="validate and correlate archived events")
    analyze.add_argument("inputs", type=Path, nargs="+")
    analyze.set_defaults(handler=report)
    args = parser.parse_args()
    if args.handler is capture and (not 10 <= args.seconds <= 1200 or args.repeats < 1):
        parser.error("require 10–1200 seconds per arm and positive repeats")
    args.handler(args)


if __name__ == "__main__":
    main()
