#!/usr/bin/env python3
"""Run from the frozen Phase 8.5 checkout, using the already qualified release."""

import argparse
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path.cwd() / "scripts"))
from benchmark_phase83 import host, inputs, make_sampler, run, utc
from benchmark_phase84 import scenario
from benchmark_phase8_native import probe, sha256
from report_phase83 import validate_window

EXPECTED = "e320bf23046f63752f1c83d9a8e0906f4efe8a214784dcce85a44158085b43c4"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("soak", "matched"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fixtures", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    if sha256(binary) != EXPECTED:
        parser.error("executable differs from the accepted Phase 8.5 release")
    fixture = args.fixtures.resolve()
    fixture.mkdir(parents=True, exist_ok=True)
    soak = args.suite == "soak"
    profiles = ("native-compact-events",) if soak else (
        "sqlite-production", "native-compact-events", "sqlite-device")
    repeats = 1 if soak else 2
    cases = []
    for profile in profiles:
        config = scenario(profile, 4, 7200 if soak else 1200, 1300)
        config["environment"].update(PHASE85_READ_DIAGNOSTICS="1", PHASE85_READ_QUEUE="64")
        cases.append(config)
    source = inputs()
    for name in ("scripts/benchmark_phase84.py", "docs/benchmarks/phase8-5-native/read_refusals.py"):
        source[name] = sha256(Path(name))
    reference = Path(__file__).resolve().parent.parent / "phase8-5-native/read-queue-candidate-1200s.jsonl"
    with reference.open() as previous:
        if source != json.loads(next(previous))["source_files_sha256"]:
            parser.error("source inputs differ from the accepted Phase 8.5 release")
    sample_process = make_sampler()

    def sample(pid):
        return {**sample_process(pid), "host_load_1_5_15": os.getloadavg()}

    with args.output.open("x", buffering=1) as output:
        header = {
            "type": "environment", "utc": utc(), "suite": args.suite, "repeats": repeats,
            "configuration": cases, "expected_cases": len(cases) * repeats,
            "source_revision": probe("git", "rev-parse", "HEAD"), "source_files_sha256": source,
            "driver_sha256": sha256(Path(__file__)), "binary_sha256": EXPECTED,
            "compiler": probe("rustc", "--version", "--verbose"), "build_profile": "release", "host": host(),
        }
        print(json.dumps(header), file=output)
        for trial in range(1, repeats + 1):
            order = list(enumerate(cases))
            if trial % 2 == 0:
                order.reverse()
            for index, config in order:
                print(utc(), trial, config["name"], flush=True)
                row = {**run(binary, fixture, config, sample, 2), "trial": trial, "case_index": index,
                       "configuration": config}
                print(json.dumps(row), file=output)
                if row["type"] != "mixed":
                    raise RuntimeError(f"{config['name']} failed; see raw capture")
                validate_window(row)
                if row["result"]["read_diagnostics"]["read_queue_per_shard"] != 64:
                    raise ValueError("unexpected live read capacity")


if __name__ == "__main__":
    main()
