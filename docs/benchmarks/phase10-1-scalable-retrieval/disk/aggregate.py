"""Summarize accepted and refused queries using nearest-rank p95."""
import argparse
import itertools
import json
import math
from pathlib import Path
import re
import statistics


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    queries = [row for row in rows if row["event"] == "query"]
    group = lambda row: (row["codec"], row["ef"])
    reports = []
    for (codec, ef), selected in itertools.groupby(sorted(queries, key=group), key=group):
        trials = list(selected)
        successful = [row for row in trials if "error" not in row]
        timings = sorted(row["ms"] for row in successful)
        reports.append(dict(
            codec=codec,
            ef=ef,
            offered=len(trials),
            accepted=len(successful),
            p50_ms=statistics.median(timings) if timings else None,
            p95_ms=timings[math.ceil(len(timings) * .95) - 1] if timings else None,
            recall_at_10=statistics.mean(row["recall_at_10"] for row in successful) if successful else None,
            errors=[row["error"] for row in trials if "error" in row],
        ))
    counters = path.with_suffix(".time.log").read_text()
    rss = re.search(r"(\d+)\s+maximum resident set size", counters)
    return {
        "capture": path.name,
        "reference": rows[0],
        "process_peak_rss_bytes": int(rss[1]) if rss else None,
        "query_arms": reports,
        "operations": [row for row in rows if row["event"] not in {"query", "reference"}],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path, nargs="+")
    args = parser.parse_args()
    for capture in args.captures:
        print(json.dumps(summarize(capture)))
