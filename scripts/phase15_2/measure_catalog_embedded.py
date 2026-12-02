"""Capture one side of the matched embedded catalog benchmark."""

import argparse
from collections import defaultdict
from hashlib import file_digest
import json
import math
from pathlib import Path
import resource
import subprocess
import sys


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def run(output, binary, backend):
    output.mkdir(parents=True, exist_ok=True)
    capture = output / f"{backend}.jsonl"
    command = [str(binary.resolve()), backend]
    with capture.open("xb") as raw, (output / f"{backend}.stderr.log").open("xb") as log:
        completed = subprocess.run(command, stdout=raw, stderr=log, check=False)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    summary = {
        "command": command,
        "exit": completed.returncode,
        "executable_sha256": digest(binary),
        "capture_sha256": digest(capture),
        "process_peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "process_cpu_seconds": {"user": usage.ru_utime, "system": usage.ru_stime},
    }
    metadata = defaultdict(list)
    samples = defaultdict(list)
    with capture.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row["kind"] == "sample":
                if row["ok"]:
                    samples[row["operation"]].append(row["elapsed_ns"])
                else:
                    metadata["failed_samples"].append(row)
            else:
                metadata[row["kind"]].append(row)
    summary.update(metadata)
    stats = {}
    for operation, values in samples.items():
        values.sort()
        stats[operation] = {
            "count": len(values),
            **{
                f"p{p}_ms": values[math.ceil(len(values) * p / 100) - 1] / 1e6
                for p in (50, 95, 99)
            },
        }
    summary["timing"] = stats
    with (output / f"{backend}-summary.json").open("x") as report:
        json.dump(summary, report, indent=2)
        report.write("\n")
    return completed.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    args = parser.parse_args()
    sys.exit(run(args.output, args.binary, args.backend))
