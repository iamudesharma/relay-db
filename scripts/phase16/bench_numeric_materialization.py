"""Measure pinned local numeric materialization arms without concurrent runs."""

import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path

from bench_job_batches import execute, host


def p95(values):
    values = sorted(values)
    return values[math.ceil(len(values) * 0.95) - 1]


def summarize(capture, adaptive):
    rows = [json.loads(line) for line in capture.read_text().splitlines()]
    summaries = {}
    for file_info in (row for row in rows if row["stage"] == "files"):
        mode = file_info["mode"]
        samples = [
            row for row in rows
            if row["stage"] == "sample" and row["mode"] == mode and not row["warmup"]
        ]
        assert len(samples) == 20
        metrics = ("mutation_us", "refresh_us", "lookup_us", "foreground_us")
        summaries[mode] = {
            "samples": len(samples),
            "p95_us": {
                metric: p95([sample[metric] for sample in samples])
                for metric in metrics if samples[0][metric] is not None
            },
            "logical_file_growth_bytes": file_info["after"] - file_info["before"],
        }
        if mode == "adaptive":
            summaries[mode]["refresh_paths"] = dict(Counter(
                sample["refresh_path"]["kind"] for sample in samples
            ))
    assert len(summaries) == (4 if adaptive else 3)
    return summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--adaptive", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=True)
    with binary.open("rb") as artifact:
        digest = hashlib.file_digest(artifact, "sha256").hexdigest()
    arms = [("sqlite", 1024, 1), ("native", 1024, 1),
            ("native", 10_000, 16), ("sqlite", 10_000, 16)]
    summary = {}
    with (args.output / "processes.jsonl").open("x", buffering=1) as ledger:
        for backend, size, mutations in arms:
            case = f"{backend}-{size}-{mutations}"
            command = [str(binary), backend, "numeric", str(size), str(mutations)]
            if args.adaptive:
                command.append("adaptive")
            capture = args.output / f"{case}.jsonl"
            before = host()
            if any(
                process in {"cargo", "rustc", "clang", "cc", "ld"}
                for process in before["known_processes"] or []
            ):
                raise SystemExit(f"compiler still active before {case}")
            result = execute(command, capture, args.output / f"{case}.stderr")
            print(json.dumps({
                "case": case, "command": command, "binary_sha256": digest,
                "host_before": before, "host_after": host(), **result,
            }), file=ledger)
            print(case, result["exit"], flush=True)
            if result["exit"] == 0:
                summary[case] = summarize(capture, args.adaptive)
    with (args.output / "summary.json").open("x") as output:
        json.dump(summary, output, indent=2)
        output.write("\n")
    with binary.open("rb") as artifact:
        assert hashlib.file_digest(artifact, "sha256").hexdigest() == digest
    return 0 if len(summary) == len(arms) else 1


if __name__ == "__main__":
    raise SystemExit(main())
