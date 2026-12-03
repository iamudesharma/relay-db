"""Run one disk index comparison and record the actual process exit and rusage."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import resource
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("case")
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("rows", type=int)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("holdouts", type=Path)
    parser.add_argument("model")
    parser.add_argument("--mode", choices=("ivf-compare", "ivf-only"), default="ivf-compare")
    parser.add_argument("--dimensions", type=int, choices=(100, 384, 768, 1536, 3072), default=384)
    maintenance = parser.add_mutually_exclusive_group()
    maintenance.add_argument("--measure-maintenance", action="store_true")
    maintenance.add_argument("--measure-mutations", action="store_true")
    args = parser.parse_args()
    args.capture.mkdir(parents=True, exist_ok=True)
    command = [
        str(args.binary.resolve()), args.backend, str(args.rows), str(args.corpus.resolve()),
        str(args.holdouts.resolve()), "24", str(args.dimensions), args.model, args.mode,
    ]
    if args.measure_maintenance:
        command.append("measure-maintenance")
    if args.measure_mutations:
        command.append("measure-mutations")
    started = datetime.now(timezone.utc)
    with (args.capture / f"{args.case}.jsonl").open("x") as stdout:
        with (args.capture / f"{args.case}.stderr.log").open("x") as stderr:
            proc = subprocess.run(command, stdout=stdout, stderr=stderr, check=False)
    metrics = resource.getrusage(resource.RUSAGE_CHILDREN)
    with args.binary.open("rb") as binary:
        sha = hashlib.file_digest(binary, "sha256").hexdigest()
    row = {
        "case": args.case,
        "command": command,
        "binary_sha256": sha,
        "started": started.isoformat(),
        "finished": datetime.now(timezone.utc).isoformat(),
        "exit": proc.returncode,
        "max_rss_bytes": metrics.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "user_cpu_seconds": metrics.ru_utime,
        "system_cpu_seconds": metrics.ru_stime,
        "block_inputs": metrics.ru_inblock,
        "block_outputs": metrics.ru_oublock,
    }
    with (args.capture / "processes.jsonl").open("a") as ledger:
        print(json.dumps(row, sort_keys=True), file=ledger)
    print(json.dumps(row, sort_keys=True))
    return proc.returncode if proc.returncode >= 0 else 128 - proc.returncode


if __name__ == "__main__":
    sys.exit(main())
