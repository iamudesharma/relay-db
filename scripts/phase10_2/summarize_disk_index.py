"""Summarize separate disk plans and probes without counting fallback as ANN."""

import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import statistics


PLANS = {"disk_int8": "disk_int8_rerank", "disk_ivf_int8": "disk_ivf_int8_rerank"}


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1] if values else None


def median(values):
    return statistics.median(values) if values else None


def summarize(path):
    captures = [json.loads(line) for line in path.read_text().splitlines()]
    groups = defaultdict(list)
    artifact_bytes = {x["codec"]: x["state"]["persistent_bytes"] for x in captures
                      if x["event"] == "build"}
    for x in captures:
        if x["event"] == "query":
            groups[x["codec"], x["disk_probes"]].append(x)
        elif x["event"] not in ("reference", "reopen_ready"):
            print(json.dumps({"capture": path.name, **x}, sort_keys=True))
    for (codec, probes), queries in groups.items():
        used = [x for x in queries if x.get("plan") == PLANS[codec]]
        disk = [x["plan_details"]["disk"] for x in used if "disk" in x["plan_details"]]
        bytes_read = [x["bytes_read"] for x in disk] if disk else [artifact_bytes[codec]] * len(used)
        print(json.dumps({
            "capture": path.name,
            "event": "query_summary",
            "codec": codec,
            "disk_probes": probes,
            "offered": len(queries),
            "plan_results": len(used),
            "errors": sum("error" in x for x in queries),
            "fallbacks": sum("error" not in x and x.get("plan") != PLANS[codec] for x in queries),
            "recall_at_10": statistics.mean(x["recall_at_10"] for x in used) if used else None,
            "min_recall_at_10": min((x["recall_at_10"] for x in used), default=None),
            "p50_ms": median([x["ms"] for x in used]),
            "p95_ms": p95([x["ms"] for x in used]),
            "p95_logical_bytes": p95(bytes_read),
            "p95_fraction_artifact": p95(bytes_read) / artifact_bytes[codec] if bytes_read else None,
            "max_rows_scanned": max((x["rows_scanned"] for x in disk), default=None),
            "min_lists_scanned": min((x["lists_scanned"] for x in disk), default=None),
            "lists_total": disk[0]["lists_total"] if disk else None,
        }, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path, nargs="+")
    for capture in parser.parse_args().captures:
        summarize(capture)
