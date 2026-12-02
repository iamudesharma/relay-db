#!/usr/bin/env python3
"""Capture authenticated graph fixtures from one release and preserve each experiment."""

import argparse
import datetime
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time

from benchmark_phase83 import host, make_sampler
from benchmark_phase8_native import probe, sha256


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def inputs():
    paths = [Path("Cargo.toml"), Path("Cargo.lock"), Path("rust-toolchain.toml"),
             Path("scripts/benchmark_phase83.py"), Path("scripts/benchmark_phase8_native.py")]
    for crate in ("relay-core", "relay-storage-native"):
        root = Path("crates", crate)
        paths.extend([root / "Cargo.toml", *sorted((root / "src").rglob("*.rs"))])
    paths.extend(sorted(Path("experiments/native-storage/examples/phase9_graph").glob("*.rs")))
    lab = Path("experiments/native-storage")
    paths.extend([lab / "Cargo.toml", lab / "Cargo.lock", lab / "examples/storage_lab/sqlite_sync.rs"])
    return {str(path): sha256(path) for path in paths}


def build():
    before = inputs()
    command = ["cargo", "build", "--release", "--offline", "--locked", "--jobs", "1", "--manifest-path", "experiments/native-storage/Cargo.toml", "--example", "phase9_graph"]
    subprocess.run(command, check=True)
    if before != inputs():
        raise RuntimeError("graph source changed during compilation")
    return before, command


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("cases", nargs="+", help="backend/mode/nodes/edges")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("choose a new capture path")
    source, build_command = build()
    binary = Path(os.environ.get("CARGO_TARGET_DIR", "experiments/native-storage/target")) / "release/examples/phase9_graph"
    executable_hash = sha256(binary)
    sample = make_sampler()
    with tempfile.TemporaryDirectory(prefix="relaydb-graph-bench-") as staging, args.output.open("x", buffering=1) as out:
        binary = Path(shutil.copy2(binary, Path(staging) / binary.name))
        if sha256(binary) != executable_hash:
            raise RuntimeError("graph executable changed while being copied")
        def record(data):
            print(json.dumps(data, separators=(",", ":")), file=out)
        record({"type": "environment", "utc": now(), "binary_sha256": executable_hash, "host": host(),
                "compiler": probe("rustc", "--version", "--verbose"), "build_command": build_command,
                "source_revision": probe("git", "rev-parse", "HEAD"), "input_sha256": source,
                "driver_sha256": sha256(Path(__file__)), "workloads": args.cases})
        failures = []
        for case in args.cases:
            backend, mode, nodes, edges = case.split("/")
            command = [str(binary), backend, mode, nodes, edges]
            record({"type": "start", "case": case, "command": command, "utc": now()})
            start = time.monotonic()
            with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
                with subprocess.Popen(command, stdout=stdout, stderr=stderr) as child:
                    while True:
                        pid, status, usage = os.wait4(child.pid, os.WNOHANG)
                        if pid:
                            child.returncode = os.waitstatus_to_exitcode(status)
                            break
                        record({"type": "process", "case": case, "elapsed_s": time.monotonic()-start,
                                **sample(child.pid)})
                        time.sleep(1)
                stdout.seek(0)
                for line in stdout:
                    record({**json.loads(line), "workload": case})
                stderr.seek(0)
                record({"type": "exit", "case": case, "utc": now(), "status": child.returncode,
                        "duration_s": time.monotonic()-start, "stderr": stderr.read().decode(errors="replace"),
                        "process_peak_rss_bytes": usage.ru_maxrss * (1 if platform.system()=="Darwin" else 1024),
                        "process_user_s": usage.ru_utime, "process_system_s": usage.ru_stime})
                print(now(), case, "exit", child.returncode, flush=True)
                if child.returncode:
                    failures.append(case)
        if failures:
            sys.exit("failed graph fixtures: " + ", ".join(failures))


if __name__ == "__main__":
    main()
