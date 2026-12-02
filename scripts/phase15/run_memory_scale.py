"""Run one pinned memory scale arm and reconcile full child and query results."""

import argparse
from hashlib import file_digest
import json
import math
from pathlib import Path
import resource
import subprocess
import sys
import time


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def summarize(raw):
    rows = list(map(json.loads, raw.read_text().splitlines()))
    groups = {}
    for row in rows:
        if row["event"] == "query":
            groups.setdefault((row["rows"], row["kind"]), []).append(row)
    result = []
    for (size, kind), queries in groups.items():
        times = sorted(row["ms"] for row in queries)
        result.append(dict(rows=size, kind=kind, queries=len(times),
                           exact_top1=sum(row["position"] == 0 for row in queries),
                           complete=sum(row["complete"] for row in queries),
                           p95_ms=times[math.ceil(len(times)*.95)-1],
                           max_bytes=max(row["context_bytes"] for row in queries)))
    return dict(plans=result, seed=[row for row in rows if row["event"] == "insert"],
                recovery=next((row for row in rows if row["event"] == "recovery"), None))


def run(directory, binary, backend, rows):
    directory.mkdir(parents=True, exist_ok=True)
    output = directory / f"{backend}.jsonl"
    command = [str(binary.resolve()), backend, str(rows)]
    started = time.monotonic()
    with output.open("x") as raw, (directory/f"{backend}.stderr.log").open("x") as errors:
        result = subprocess.run(command, stdout=raw, stderr=errors, check=False)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    report = dict(command=command, exit=result.returncode, seconds=time.monotonic()-started,
                  binary_sha256=digest(binary), capture_sha256=digest(output),
                  driver_sha256=digest(Path(__file__)),
                  max_rss_bytes=usage.ru_maxrss*(1 if sys.platform == "darwin" else 1024),
                  cpu_user=usage.ru_utime, cpu_system=usage.ru_stime,
                  block_reads=usage.ru_inblock, block_writes=usage.ru_oublock)
    report.update(summarize(output))
    with (directory/f"{backend}-summary.json").open("x") as summary:
        json.dump(report, summary, indent=2)
        summary.write("\n")
    return result.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("rows", type=int, choices=(1000, 10000, 100000))
    args = parser.parse_args()
    sys.exit(run(args.directory, args.binary, args.backend, args.rows))
