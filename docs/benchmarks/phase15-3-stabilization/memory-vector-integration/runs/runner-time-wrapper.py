"""Capture one authenticated embedded memory qualification arm with its host evidence."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def probe(command):
    try:
        return subprocess.check_output(command, timeout=3, text=True, stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None


def host():
    compilers = {"cargo", "rustc", "clang", "clang++", "cc1", "cc1plus", "ld"}
    processes = probe(["ps", "-axo", "comm="])
    pressure = probe(["vm_stat"])
    return {
        "time_utc": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "load": os.getloadavg(),
        "vm_stat": pressure.splitlines() if pressure is not None else None,
        "compiler_processes": sum(Path(name.strip()).name in compilers
                                  for name in processes.splitlines()) if processes is not None else None,
        "filesystem_free_bytes": shutil.disk_usage(Path.cwd()).free,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("case")
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--rows", type=int, choices=(10000, 100000), default=100000)
    parser.add_argument("--repeats", type=int, choices=range(1, 6), default=1)
    parser.add_argument("--control", action="store_true", help="run the existing path without a disk artifact")
    args = parser.parse_args()
    if not args.case or args.case in (".", "..") or Path(args.case).name != args.case:
        parser.error("case must be a single filename component")
    args.capture.mkdir(parents=True, exist_ok=True)
    command = [
        "/usr/bin/time", "-l" if sys.platform == "darwin" else "-v",
        str(args.binary.resolve()), "--qualification", args.backend, str(args.fixture.resolve()),
        str(args.rows), str(args.repeats),
    ]
    if not args.control:
        command.append("linear")
    vectors = Path(json.loads(args.fixture.read_text())["vectors"])
    binary_sha256 = digest(args.binary)
    fixture_sha256 = digest(args.fixture)
    vectors_sha256 = digest(vectors)
    before = host()
    with (args.capture / f"{args.case}.jsonl").open("x") as stdout:
        with (args.capture / f"{args.case}.time.log").open("x") as stderr:
            result = subprocess.run(command, stdout=stdout, stderr=stderr, check=False)
    after = host()
    unchanged = (digest(args.binary) == binary_sha256
                 and digest(args.fixture) == fixture_sha256
                 and digest(vectors) == vectors_sha256)
    row = {
        "case": args.case,
        "command": command,
        "binary_sha256": binary_sha256,
        "fixture_sha256": fixture_sha256,
        "vectors_sha256": vectors_sha256,
        "fingerprints_unchanged": unchanged,
        "exit": result.returncode,
        "host_before": before,
        "host_after": after,
    }
    with (args.capture / "processes.jsonl").open("a") as ledger:
        print(json.dumps(row, sort_keys=True), file=ledger)
    if not unchanged:
        sys.exit("frozen benchmark input changed during execution")
    return result.returncode if result.returncode >= 0 else 128 - result.returncode


if __name__ == "__main__":
    sys.exit(main())
