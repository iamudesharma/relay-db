#!/usr/bin/env python3
"""Capture serial native lab cases with source fingerprints and raw results."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def probe(*args):
    try:
        return subprocess.check_output(args, text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--suite", choices=("reference", "final"), default="reference")
    options = parser.parse_args()
    binary = options.binary.resolve()
    source = list(Path("crates/relay-storage-native/src").rglob("*.rs"))
    source += list(map(Path, [
        "Cargo.lock", "crates/relay-storage-native/Cargo.toml",
        "experiments/native-storage/Cargo.lock",
        "experiments/native-storage/examples/native_lab.rs",
    ]))
    metadata = {
        "type": "environment",
        "captured_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "checkout_head": probe("git", "rev-parse", "HEAD"),
        "worktree_dirty": bool(probe("git", "status", "--porcelain")),
        "source_sha256": {str(path): sha256(path) for path in sorted(source)},
        "binary_sha256": sha256(binary),
        "compiler_on_path": probe("rustc", "--version"),
        "os_version": probe("sw_vers", "-productVersion"),
        "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
        "model": probe("sysctl", "-n", "hw.model"),
        "ram_bytes": probe("sysctl", "-n", "hw.memsize"),
        "logical_cpus": os.cpu_count(),
        "filesystem_mount": probe("df", "-P", os.environ.get("TMPDIR", "/tmp")),
        "page_cache_target_bytes": 8 * 1024 * 1024,
        "value_bytes": 384,
        "durability": {
            "sqlite": "WAL/FULL, fullfsync and checkpoint_fullfsync",
            "redb": "Immediate and two-phase commit",
            "native": "sync_all for framed WAL group",
        },
    }
    with options.output.open("x", buffering=1) as target:
        target.write(json.dumps(metadata) + "\n")
        for trial, engines in enumerate(
            (("sqlite", "redb", "native"), ("native", "redb", "sqlite")), start=1
        ):
            if options.suite == "reference":
                cases = [("compare", engine, 100_000, 512) for engine in engines]
                groups = [1, 2, 4, 8, 16, 32, 64, 128]
                if trial == 2:
                    groups.reverse()
                cases += [("group", "native", 8, 96, limit) for limit in groups]
                cases += [("recover", engine, 1000) for engine in engines]
            else:
                groups = (1, 8) if trial == 1 else (8, 1)
                cases = [("group", "native", 8, 96, limit) for limit in groups]
                cases += [("recover", "native", 1000)]
                if trial == 1:
                    cases += [("compare", "native", 1_000_000, 512)]
            for case in cases:
                arguments = list(map(str, case))
                stats = json.loads(subprocess.check_output([str(binary), *arguments], text=True))
                stats.update({"trial": trial, "command": arguments})
                target.write(json.dumps(stats) + "\n")
                print(trial, *arguments, flush=True)


if __name__ == "__main__":
    main()
