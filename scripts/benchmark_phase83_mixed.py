#!/usr/bin/env python3
"""Capture authenticated native voice and model interference cases serially."""

import argparse
import datetime
import json
import os
from pathlib import Path
import subprocess

from benchmark_phase82 import run
from benchmark_phase8_native import probe, sha256


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument(
        "--modes", nargs="+", choices=("sqlite", "sqlite-fullfsync", "independent", "grouped", "global"),
        default=["independent", "grouped", "global"],
    )
    parser.add_argument(
        "--profile", choices=("both", "mixed", "voice-only"), default="both",
    )
    parser.add_argument("--phase84", action="store_true")
    parser.add_argument("--phase85-retrieval", action="store_true")
    parser.add_argument("--event-encodings", nargs="+", choices=("json", "compact"), default=["json"])
    for flag in ("wal-pipeline", "compact-wal", "coalesced-checkpoints", "adaptive-groups"):
        parser.add_argument(f"--{flag}", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.seconds <= 1800 or args.repeats < 1:
        parser.error("expected 1–1800 seconds and at least one repetition")
    if args.phase85_retrieval and not args.phase84:
        parser.error("--phase85-retrieval requires --phase84")
    binary = args.binary.resolve()
    source = {
        Path("Cargo.toml"), Path("Cargo.lock"), Path("rust-toolchain.toml"),
        Path("experiments/native-storage/Cargo.toml"),
        Path("experiments/native-storage/Cargo.lock"),
        Path("experiments/native-storage/examples/phase83_mixed_models.rs"),
        Path("scripts/benchmark_phase83_mixed.py"),
        Path("scripts/benchmark_phase82.py"),
        Path("scripts/benchmark_phase8_native.py"),
    }
    for crate in ("relay-core", "relay-storage-native"):
        root = Path("crates") / crate
        source.add(root / "Cargo.toml")
        source.update((root / "src").rglob("*.rs"))
    meta = {
        "type": "environment",
        "captured_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "head": probe("git", "rev-parse", "HEAD"),
        "dirty": bool(probe("git", "status", "--porcelain")),
        "binary_sha256": sha256(binary),
        "source_sha256": {str(p): sha256(p) for p in sorted(source)},
        "compiler": probe("rustc", "--version"),
        "profile": "release",
        "host": probe("uname", "-srv"),
        "ram_bytes": probe("sysctl", "-n", "hw.memsize"),
        "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
        "logical_cpus": os.cpu_count(),
        "load_average_at_start": os.getloadavg(),
        "background_control": "serial benchmark cases, filesystem and other host activity uncontrolled",
    }
    profiles = ["voice-only", "mixed"] if args.profile == "both" else [args.profile]
    cases = []
    for mode in dict.fromkeys(args.modes):
        if mode.startswith("sqlite"):
            if "voice-only" in profiles:
                cases.append((mode, "voice-only", "json"))
        else:
            for profile in profiles:
                cases.extend((mode, profile, encoding) for encoding in dict.fromkeys(args.event_encodings))
    if not cases:
        parser.error("SQLite controls require the voice-only profile")
    with args.output.open("x", buffering=1) as output:
        output.write(json.dumps(meta) + "\n")
        for trial in range(1, args.repeats + 1):
            order = cases if trial % 2 else reversed(cases)
            for mode, profile, encoding in order:
                command = [mode, str(args.seconds)]
                if profile == "voice-only":
                    command.append("voice-only")
                if args.phase84:
                    command.append("phase84")
                if args.phase85_retrieval:
                    command.append("phase85-retrieval")
                if encoding == "compact":
                    command.append("compact-events")
                if not mode.startswith("sqlite"):
                    if args.coalesced_checkpoints:
                        command.append("coalesced-checkpoints")
                    if mode in ("grouped", "global"):
                        if args.wal_pipeline:
                            command.append("wal-pipeline")
                        if args.compact_wal:
                            command.append("compact-wal")
                        if args.adaptive_groups:
                            command.append("adaptive-groups")
                print(trial, *command, flush=True)
                start_load = os.getloadavg()
                try:
                    result = {"type": "run", **run(binary, command)}
                except subprocess.CalledProcessError as failure:
                    result = {"type": "failure", "command": command, "exit_code": failure.returncode}
                output.write(json.dumps({"trial": trial, "load_average_at_start": start_load, **result}) + "\n")


if __name__ == "__main__":
    main()
