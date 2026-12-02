#!/usr/bin/env python3
"""Capture matched Phase 8.2 embedded document workloads as JSON Lines."""

import argparse
import datetime
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile

from benchmark_phase8_native import probe, sha256


def cases(suite):
    if suite == "exact":
        return [("runtime", engine, 4, 20, 1300) for engine in ("sqlite", "native")]
    if suite == "qualification":
        return [("runtime-concurrent", engine, 4, 20, 1300) for engine in ("sqlite", "native")]
    if suite == "barrier-control":
        return [("runtime-fullfsync", "sqlite", 4, 60, 1300),
                ("runtime-concurrent", "native", 4, 60, 1300)]
    if suite == "audited-runtime":
        return [("runtime-concurrent", "sqlite", 4, 60, 1300),
                ("runtime-concurrent", "native", 4, 60, 1300),
                ("runtime-fullfsync", "sqlite", 4, 60, 1300)]
    if suite == "audited-sustained":
        return [("runtime-concurrent", engine, 4, 300, 1300) for engine in ("sqlite", "native")]
    if suite == "best-shard":
        return [("runtime-concurrent", "sqlite", 8, 60, 1300),
                ("runtime-concurrent", "native", 8, 60, 1300),
                ("runtime-concurrent", "native", 8, 600, 1300)]
    if suite == "rates":
        return [
            ("runtime-concurrent", engine, 4, 3, rate)
            for rate in (160, 400, 600, 800, 1000, 1300, 1600, 2000, 2500)
            for engine in ("sqlite", "native")
        ]
    if suite == "soak":
        return [("runtime-concurrent", engine, 4, 600, 800) for engine in ("native", "sqlite")]
    if suite == "reader-phases":
        return [(path, "native", 4, 10, 1300) for path in
                ("runtime", "runtime-concurrent", "runtime-checkpoint", "runtime-overflow")]
    if suite == "sustained-rates":
        # 1000 and 1300 already have 60-second pairs in refine and sustained.
        return [("runtime-concurrent", engine, 4, 60, rate)
                for rate in (160, 400, 600, 800, 1600, 2000, 2500)
                for engine in ("sqlite", "native")]
    if suite == "refine":
        return [("runtime-concurrent", engine, 4, 60, rate)
                for rate in (1000, 1400, 1500) for engine in ("sqlite", "native")]
    if suite == "sustained":
        return [
            ("runtime-concurrent", engine, 4, seconds, 1300)
            for seconds, engines in [(60, ("sqlite", "native")), (300, ("native", "sqlite"))]
            for engine in engines
        ]
    if suite == "shards":
        return [
            ("runtime-concurrent", "native", shards, 3, 1300)
            for shards in (1, 2, 4, 8, 16, 32)
        ]
    return [
        ("runtime-concurrent", engine, 4, 10, 1300)
        for engine in ("sqlite", "native")
    ]


def run(binary, command):
    with tempfile.TemporaryFile() as output:
        with subprocess.Popen([binary, *command], stdout=output) as child:
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, child.args)
        output.seek(0)
        result = json.load(output)
    return {
        **result,
        "command": command,
        "load_average_at_end": os.getloadavg(),
        "completed_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "process_peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "cpu_user_seconds": usage.ru_utime,
        "cpu_system_seconds": usage.ru_stime,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--suite", choices=("exact", "rates", "sustained", "shards", "followup", "read-only", "soak", "reader-phases", "refine", "fixed-total", "fixed-shard", "qualification", "voice", "sustained-rates", "barrier-control", "audited-runtime", "audited-sustained", "best-shard"), required=True)
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    binary = args.binary.resolve()
    files = [Path("Cargo.toml"), Path("Cargo.lock")]
    files.extend(Path("crates").glob("*/Cargo.toml"))
    files.extend(Path("crates").glob("*/src/**/*.rs"))
    experiment = Path("experiments/native-storage")
    files.extend([experiment / "Cargo.toml", experiment / "Cargo.lock"])
    files.extend(experiment.glob("src/**/*.rs"))
    files.extend(experiment.glob("examples/storage_lab/**/*.rs"))
    files.extend([Path("scripts/benchmark_phase82.py"), Path("scripts/benchmark_phase8_native.py")])
    scratch = tempfile.gettempdir()
    metadata = {
        "type": "environment",
        "suite": args.suite,
        "repeats": args.repeats,
        "fixture_cache": bool(os.environ.get("RELAY_BENCH_FIXTURES")),
        "captured_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "head": probe("git", "rev-parse", "HEAD"),
        "dirty": bool(probe("git", "status", "--porcelain")),
        "source_sha256": {str(path): sha256(path) for path in sorted(files)},
        "binary_sha256": sha256(binary),
        "compiler_on_path": probe("rustc", "--version"),
        "model": probe("sysctl", "-n", "hw.model"),
        "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
        "logical_cpus": os.cpu_count(),
        "ram_bytes": probe("sysctl", "-n", "hw.memsize"),
        "os": probe("uname", "-srv"),
        "scratch": scratch,
        "mount": probe("df", "-P", scratch),
        "load_average_at_start": os.getloadavg(),
        "cpu_soft_limit": resource.getrlimit(resource.RLIMIT_CPU)[0],
    }
    with args.output.open("x", buffering=1) as target:
        target.write(json.dumps(metadata) + "\n")
        for trial in range(1, args.repeats + 1):
            if args.suite == "voice":
                engines = ("sqlite", "native") if trial % 2 else ("native", "sqlite")
                for engine in engines:
                    for command in (["voice", engine, "100"],
                                    ["phase72", "isolation", "4", "4", "1", "1", "60", engine]):
                        print(trial, *command, flush=True)
                        target.write(json.dumps({**run(binary, command), "trial": trial}) + "\n")
                continue
            if args.suite in ("fixed-total", "fixed-shard"):
                for shards in (1, 2, 4, 8, 16, 32):
                    clients = 32 if args.suite == "fixed-total" else 2 * shards
                    command = ["phase72", "native-concurrency", str(shards), str(clients), "3", "80", "1", "16", "4"]
                    target.write(json.dumps({**run(binary, command), "trial": trial}) + "\n")
                continue
            matrix = cases(args.suite)
            if trial % 2 == 0:
                matrix.reverse()
            for path, engine, shards, seconds, rate in matrix:
                ratio = "100" if args.suite == "read-only" else "80"
                command = ["mixed", path, engine, str(shards), str(seconds), "0",
                           str(rate), ratio, "uniform", "4" if path == "runtime-overflow" else "32", "7204"]
                print(trial, *command, flush=True)
                result = run(binary, command)
                target.write(json.dumps({**result, "trial": trial}) + "\n")


if __name__ == "__main__":
    main()
