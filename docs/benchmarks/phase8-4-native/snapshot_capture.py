#!/usr/bin/env python3
"""Capture the pinned overflow probe with the runtime process sampler."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd() / "scripts"))
from benchmark_phase83 import host, inputs, make_sampler, run, utc
from benchmark_phase8_native import probe, sha256


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--pinned", type=int, default=60)
    parser.add_argument("--released", type=int, default=60)
    parser.add_argument("--rate", type=int, default=24)
    args = parser.parse_args()
    source = Path("experiments/native-storage/examples/phase84_snapshot_retention.rs")
    config = {"group_width": 1, "dwell_us": 0, "writers_per_shard": 1, "checkpoint_schedule": 1,
              "clean_cache_pages": 256, "dirty_cache_pages": 256, "segment_mib": 4, "checkpoint_mib": 8,
              "background_sync": 1, "command": list(map(str, (args.pinned, args.released, args.rate)))}
    binary = args.binary.resolve()
    meta = {"type": "environment", "utc": utc(), "host": host(), "binary_sha256": sha256(binary),
            "source_revision": probe("git", "rev-parse", "HEAD"),
            "compiler": probe("rustc", "--version", "--verbose"),
            "source_files_sha256": {**inputs(), str(source): sha256(source),
                                    Path(__file__).name: sha256(Path(__file__))},
            "configuration": config}
    with args.output.open("x", buffering=1) as handle:
        print(json.dumps(meta), file=handle)
        result = run(binary, Path.cwd(), config, make_sampler(), 2)
        print(json.dumps(result), file=handle)
        if result["type"] == "failure":
            raise SystemExit(result["exit_code"])


if __name__ == "__main__":
    main()
