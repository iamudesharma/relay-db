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
    if suite == "rates":
        return [
            ("runtime-concurrent", engine, 4, 3, rate)
            for rate in (160, 400, 600, 800, 1000, 1300, 1600, 2000, 2500)
            for engine in ("sqlite", "native")
        ]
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
        "process_peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "cpu_user_seconds": usage.ru_utime,
        "cpu_system_seconds": usage.ru_stime,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--suite", choices=("exact", "rates", "sustained", "shards", "followup", "read-only"), required=True)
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
    scratch = tempfile.gettempdir()
    metadata = {
        "type": "environment",
        "suite": args.suite,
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
            matrix = cases(args.suite)
            if trial % 2 == 0:
                matrix.reverse()
            for path, engine, shards, seconds, rate in matrix:
                ratio = "100" if args.suite == "read-only" else "80"
                command = ["mixed", path, engine, str(shards), str(seconds), "0",
                           str(rate), ratio, "uniform", "32", "7204"]
                print(trial, *command, flush=True)
                result = run(binary, command)
                target.write(json.dumps({**result, "trial": trial}) + "\n")


if __name__ == "__main__":
    main()
