#!/usr/bin/env python3
"""Build the feature-enabled semantic fixture, then run authenticated controls serially."""
import argparse
import hashlib
import io
import shutil
import tarfile
import tempfile
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts"))
from benchmark_phase83 import host, make_sampler, utc
from benchmark_phase8_native import probe, sha256

EXAMPLE = "phase9_semantic_runtime"
RESEARCH = Path("experiments/native-storage")
PROFILES = ["sqlite-production", "native-compact", "sqlite-device"]


def snapshot(staging, archive):
    paths = {Path("Cargo.toml"), Path("Cargo.lock"), RESEARCH / "Cargo.toml",
             RESEARCH / "Cargo.lock", RESEARCH / "examples" / (EXAMPLE + ".rs"),
             Path(__file__).resolve().relative_to(ROOT), Path("scripts/benchmark_phase83.py"),
             Path("scripts/benchmark_phase8_native.py")}
    for crate in [Path("crates") / name for name in ("relay-core", "relay-storage-native", "relay-server", "relay-client", "relay-protocol")] + [RESEARCH]:
        paths.add(crate / "Cargo.toml")
        paths.update(p for p in (crate / "src").rglob("*") if p.is_file())
        if crate != RESEARCH:
            paths.update(p for p in (crate / "examples").rglob("*") if p.is_file())
        if (crate / "build.rs").exists():
            paths.add(crate / "build.rs")
    paths.update(RESEARCH / "examples/storage_lab" / (name + ".rs")
                 for name in ("io", "native", "phase83", "sqlite_sync", "queue"))
    hashes = {}
    with tarfile.open(archive, "x:gz") as tar:
        for path in sorted(paths):
            data = path.read_bytes()
            target = staging / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            info = tarfile.TarInfo(str(path))
            info.size = len(data)
            info.mtime = 0
            tar.addfile(info, io.BytesIO(data))
            hashes[str(path)] = hashlib.sha256(data).hexdigest()
    return hashes


def save(path, value):
    with path.open("x") as out:
        print(json.dumps(value, indent=2), file=out)


def coordinator_windows(window, output):
    start = window.get("native_runtime_sample_start", {})
    if not start.get("domains"):
        return None
    observations = [start]
    with output.with_suffix(".stderr").open() as stream:
        for line in stream:
            if line.startswith("phase83_sample "):
                observations.append(json.loads(line.split(" ", 1)[1]))
    observations.append(window["native_runtime_sample_end"])
    windows = []
    skipped = 0
    previous = start
    with output.with_suffix(".coordinator.jsonl").open("x") as raw:
        for current in observations[1:]:
            if not current.get("domains"):
                skipped += 1
                continue
            a, b = previous["domains"][0]["stats"], current["domains"][0]["stats"]
            elapsed = current["elapsed_ms"] - previous["elapsed_ms"]
            if elapsed > 0:
                nanos = elapsed * 1_000_000
                item = {"start_ms": previous["elapsed_ms"], "end_ms": current["elapsed_ms"],
                        "sync_occupancy": (b["sync_ns"] - a["sync_ns"]) / nanos,
                        "serialized_occupancy": (b["coordinator_busy_ns"] - a["coordinator_busy_ns"]) / nanos,
                        "barriers": b["barriers"] - a["barriers"],
                        "logical_transactions": b["logical_transactions"] - a["logical_transactions"],
                        "retained_wal_bytes_at_end": b["retained_bytes"]}
                print(json.dumps(item), file=raw)
                windows.append(item)
            previous = current
    return {"intervals": len(windows), "omitted_samples": skipped,
            "peak_interval_sync_occupancy": max((w["sync_occupancy"] for w in windows), default=None),
            "peak_interval_serialized_occupancy": max((w["serialized_occupancy"] for w in windows), default=None)}


def request_accounting(window, args):
    result = window.get("result", {})
    offered = args.rate * args.seconds
    expected_reads = offered * 80 // 100
    for lane, expected in (("read", expected_reads), ("write", offered - expected_reads)):
        stats = result.get(lane, {})
        fields = ("completed", "queue_refused", "scheduler_expired", "worker_errors",
                  "completed_in_window", "completed_during_drain")
        if not all(isinstance(stats.get(k), int) and stats[k] >= 0 for k in fields):
            return False
        if (stats.get("offered") != expected or sum(stats[k] for k in fields[:4]) != expected
                or stats["completed_in_window"] + stats["completed_during_drain"] != stats["completed"]):
            return False
    return True


def run_case(binary, fingerprint, output, profile, args, sample):
    command = [str(binary), profile, str(args.seconds), str(args.rate), str(args.seed)]
    env = {**os.environ, "RELAY_BENCH_STREAM_OBSERVATIONS": "1"}
    if sha256(binary) != fingerprint:
        raise RuntimeError("matched executable was replaced during the series")
    start = utc()
    with output.with_suffix(".jsonl").open("x") as rows, output.with_suffix(".stderr").open("x") as errors, \
            output.with_suffix(".memory.jsonl").open("x", buffering=1) as memory:
        with subprocess.Popen(command, stdout=rows, stderr=errors, env=env) as child:
            began = time.monotonic()
            while child.poll() is None:
                print(json.dumps({"elapsed_s": time.monotonic() - began, "utc": utc(),
                                  "host_load": os.getloadavg(), **sample(child.pid)}), file=memory)
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    pass
    captured = {}
    with output.with_suffix(".jsonl").open() as rows:
        for line in rows:
            item = json.loads(line)
            captured[item["type"]] = item
    window = captured.get("phase9_semantic_window", {})
    checks = captured.get("phase9_semantic_checks", {})
    config = captured.get("phase9_semantic_configuration", {})
    requested_config = {"profile": profile, "binary_sha256": fingerprint, "shards": 4,
                        "requested_seconds": args.seconds, "offered_requests_s": args.rate,
                        "seed": args.seed, "read_percent": 80, "read_queue_slots": 64, "write_queue_slots": 32}
    config_matched = all(config.get(k) == v for k, v in requested_config.items())
    accounting_matched = request_accounting(window, args)
    verified = (child.returncode == 0 and config_matched and accounting_matched
                and window.get("profile") == profile and checks.get("profile") == profile
                and checks.get("all_acknowledged_events_accounted") is True
                and checks.get("recovered_state_compared_with_event_stream") is True
                and checks.get("all_semantic_operations_exercised") is True)
    result = window.get("result", {})
    all_succeeded = (accounting_matched
                     and all(result[lane]["completed"] == result[lane]["offered"]
                             for lane in ("read", "write")))
    verified = verified and checks.get("all_offered_succeeded") == all_succeeded
    below_target = checks.get("write_fraction_below_50ms")
    read_latency = checks.get("read_p99_below_3ms") is True
    write_latency = checks.get("write_p99_below_50ms") is True
    summary = {"profile": profile, "command": command, "started": start, "ended": utc(),
               "exit_code": child.returncode, "verified_capture": verified,
               "configuration_matched": config_matched, "request_counts_reconciled": accounting_matched,
               "all_offered_succeeded": all_succeeded,
               "read_p99_below_3ms": read_latency, "write_p99_below_50ms": write_latency,
               "acceptance_and_latency_pass": (verified and all_succeeded and read_latency
                                               and write_latency and below_target is not None and below_target >= 0.99),
               "events_reconciled": checks.get("all_acknowledged_events_accounted"),
               "all_semantic_operations_exercised": checks.get("all_semantic_operations_exercised"),
               "successful_service_by_read_operation": window.get("service_by_read_operation"),
               "write_fraction_below_50ms": checks.get("write_fraction_below_50ms"),
               "coordinator": window.get("coordinator"),
               "rolling_coordinator": coordinator_windows(window, output),
               "sqlite_sync": window.get("sqlite_vfs")}
    for lane in ("read", "write"):
        data = result.get(lane, {})
        summary[lane] = {k: data.get(k) for k in ("offered", "completed", "completed_in_window",
                         "completed_during_drain", "queue_refused", "scheduler_expired",
                         "worker_errors", "records_per_second")}
        summary[lane]["p99_us"] = data.get("scheduled_to_completion", {}).get("p99_us")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for this series")
    parser.add_argument("--seconds", type=int, default=1200)
    parser.add_argument("--rate", type=int, default=1300)
    parser.add_argument("--seed", type=int, default=7204)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--debug", action="store_true", help="short functional smoke only")
    args = parser.parse_args()
    if args.repeats < 1 or not (1 <= args.seconds <= 7200 and 1 <= args.rate <= 10000 and 0 <= args.seed < 2**64):
        parser.error("invalid duration, repeat count, offered rate or seed")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    os.chdir(ROOT)
    build_profile = "debug" if args.debug else "release"
    manifest = RESEARCH / "Cargo.toml"
    command = ["cargo", "build", "--locked", "--offline", "--jobs", "1",
               "--manifest-path", str(manifest), "--example", EXAMPLE]
    if not args.debug:
        command.append("--release")
    scratch = tempfile.TemporaryDirectory(prefix="relay-semantic-build-")
    staging = Path(scratch.name)
    archive = output / "source.tar.gz"
    before = snapshot(staging, archive)
    target = Path(os.environ.get("CARGO_TARGET_DIR", RESEARCH / "target")).resolve()
    with (output / "build.log").open("x") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True, cwd=staging,
                       env={**os.environ, "CARGO_TARGET_DIR": str(target)})
    binary = staging / EXAMPLE
    shutil.copy2(target / build_profile / "examples" / EXAMPLE, binary)
    fingerprint = sha256(binary)
    environment = {"type": "environment", "utc": utc(), "git_head": probe("git", "rev-parse", "HEAD"),
                   "source_sha256": before, "source_archive_sha256": sha256(archive), "executable_name": EXAMPLE, "binary_sha256": fingerprint,
                   "source_manifest_sha256": hashlib.sha256(json.dumps(before, sort_keys=True).encode()).hexdigest(),
                   "build_command": command, "compiler": probe("rustc", "-vV"), "host": host(),
                   "fixture": "Fresh seeded data root per profile. Host filesystem page caches are uncontrolled.",
                   "seconds": args.seconds, "rate": args.rate, "seed": args.seed, "repeats": args.repeats}
    environment["host"]["page_cache"] = environment["fixture"]
    save(output / "environment.json", environment)
    sample = make_sampler()
    failed = False
    with (output / "summary.jsonl").open("x", buffering=1) as log:
        for trial in range(1, args.repeats + 1):
            order = PROFILES if trial % 2 else reversed(PROFILES)
            for profile in order:
                print(utc(), trial, profile, flush=True)
                summary = run_case(binary, fingerprint, output / f"trial-{trial}-{profile}", profile, args, sample)
                print(json.dumps({"trial": trial, **summary}), file=log)
                failed |= not summary["verified_capture"]
    scratch.cleanup()
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
