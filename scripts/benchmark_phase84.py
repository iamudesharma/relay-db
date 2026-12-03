#!/usr/bin/env python3
"""Capture Phase 8.4 runtime comparisons without changing historical matrices."""

import argparse
import json
from pathlib import Path

from benchmark_phase83 import ARMS, case, host, inputs, make_sampler, run, utc
from benchmark_phase8_native import probe, sha256


PROFILES = (
    "sqlite-production", "sqlite-device", "native-full", "native-coalesced",
    "native-pipeline", "native-compact", "native-compact-events", "native-adaptive",
)
RATES = (400, 800, 1300, 1600, 2000, 2500)


def scenario(profile, shards, seconds, rate, varied=False, overflow=False):
    if profile in PROFILES[:2]:
        arm = ARMS[PROFILES.index(profile)]
    else:
        arm = (profile, "runtime83-global", "native", 0)
    rank = PROFILES.index(profile)
    config = case(arm, shards, seconds, rate, dwell=1000, cache=1024, dirty=1024,
                  batch=4 if overflow else 32)
    config.update(segment_mib=64, checkpoint_mib=48, background_sync=1, stream_observations=1)
    config["environment"] = {
        "PHASE84_COALESCE_DIRTY": str(int(rank >= 3)),
        "PHASE84_PREPARE_WAL": str(int(rank >= 4)),
        "PHASE84_COMPACT_WAL": str(int(rank >= 5)),
        "RELAY_BENCH_COMPACT_EVENTS": str(int(rank >= 6)),
        "PHASE84_ADAPTIVE_GROUPS": str(int(rank >= 7)),
        "PHASE84_VARIED_PAYLOAD": str(int(varied)),
        "PHASE84_VALUE_BYTES": "16384" if overflow else "384",
    }
    return config


def matrix(suite, profile):
    if suite == "screen":
        return [scenario(mode, 4, 60, 1300) for mode in PROFILES[:-1]]
    if suite == "grouping":
        return [scenario(mode, 4, 60, 1300) for mode in PROFILES[-2:]]
    if suite == "controls":
        return [scenario(mode, 4, 60, 1300) for mode in (*PROFILES[:3], profile)]
    if suite == "rates":
        return [scenario(mode, 4, 15, rate) for index, rate in enumerate(RATES)
                for mode in (PROFILES if index % 2 == 0 else reversed(PROFILES))]
    if suite == "shards":
        return [scenario(mode, shards, 20, 1300) for shards in (8, 16)
                for mode in (PROFILES if shards == 8 else reversed(PROFILES))]
    if suite == "payloads":
        return [scenario(mode, 4, 60, 1300, varied=True, overflow=overflow)
                for overflow in (False, True)
                for mode in ((profile, "native-full") if overflow else ("native-full", profile))]
    duration = {"qualification": 1200, "soak": 7200}[suite]
    return [scenario(profile, 4, duration, 1300)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fixtures", type=Path, required=True)
    parser.add_argument("--suite", choices=("screen", "grouping", "controls", "rates", "shards", "payloads", "qualification", "soak"), required=True)
    parser.add_argument("--profile", choices=PROFILES[2:], default="native-compact-events")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    cases = matrix(args.suite, args.profile)
    binary = args.binary.resolve()
    inputs_sha256 = inputs()
    inputs_sha256["scripts/benchmark_phase84.py"] = sha256(Path(__file__))
    header = {
        "type": "environment", "utc": utc(), "suite": args.suite, "profile": args.profile,
        "repeats": args.repeats, "expected_cases": args.repeats * len(cases),
        "configuration": cases, "source_revision": probe("git", "rev-parse", "HEAD"),
        "source_files_sha256": inputs_sha256, "binary_sha256": sha256(binary),
        "compiler": probe("rustc", "--version", "--verbose"), "build_profile": "release", "host": host(),
    }
    complete = set()
    if args.resume:
        with args.output.open() as handle:
            previous = json.loads(handle.readline())
            for field in ("suite", "repeats", "profile", "configuration", "source_files_sha256", "binary_sha256"):
                if previous[field] != header[field]:
                    parser.error(f"resume would mix {field}")
            for line in handle:
                row = json.loads(line)
                if row["type"] == "mixed":
                    complete.add((row["trial"], row["case_index"]))
    args.fixtures.mkdir(parents=True, exist_ok=True)
    sample = make_sampler()
    with args.output.open("a" if args.resume else "x", buffering=1) as output:
        print(json.dumps({**header, "type": "resume"} if args.resume else header), file=output)
        for trial in range(1, args.repeats + 1):
            order = list(enumerate(cases))
            if trial % 2 == 0:
                order.reverse()
            for index, config in order:
                if (trial, index) in complete:
                    continue
                print(trial, config["name"], *config["command"], flush=True)
                result = run(binary, args.fixtures.resolve(), config, sample, 2)
                row = {**result, "trial": trial, "case_index": index, "configuration": config}
                print(json.dumps(row), file=output)
                if result["type"] == "failure":
                    print(f"case {index} exited {result['exit_code']}", flush=True)


if __name__ == "__main__":
    main()
