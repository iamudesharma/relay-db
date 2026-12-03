"""Verify matched GloVe exact IDs and summarize IVF arms from raw JSONL."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import statistics


TOP_K = 10
IVF_PLAN = "disk_ivf_int8_rerank"
PROBE_MATRIX = {1, 4, 8, 16, 32, 64}


def read_capture(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    refs = [row for row in rows if row["event"] == "reference"]
    if len(refs) != 1:
        raise ValueError(f"{path}: expected exactly one exact reference")
    reference = refs[0]
    ids = reference["ids"]
    if len(ids) != reference["queries"] or any(
        len(group) != TOP_K or len(set(group)) != TOP_K for group in ids
    ):
        raise ValueError(f"{path}: expected {TOP_K} distinct exact IDs for every holdout")
    return reference, rows


def percentiles(values):
    if not values:
        return None
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(p * len(ordered) / 100) - 1] for p in (50, 95, 99)}


def summarize_group(rows, reference_ids):
    seen = set()
    errors = Counter()
    fallbacks = Counter()
    used = []
    recall = []
    for row in rows:
        query = row["query"]
        if not 0 <= query < len(reference_ids) or query in seen:
            raise ValueError(f"unexpected or duplicate holdout index {query}")
        seen.add(query)
        if "error" in row:
            errors[row["error"]] += 1
            continue
        if row["plan"] != IVF_PLAN:
            fallbacks[row["plan"]] += 1
            continue
        ids = row["ids"]
        if not row["approximate"] or len(ids) > TOP_K or len(set(ids)) != len(ids):
            raise ValueError(f"invalid IVF result for holdout {query}")
        score = len(set(ids).intersection(reference_ids[query])) / TOP_K
        if not math.isclose(score, row["recall_at_10"]):
            raise ValueError(f"reported recall differs from exact-ID recall for holdout {query}")
        recall.append(score)
        used.append(row)
    disk = [row["plan_details"]["disk"] for row in used]
    return {
        "offered": len(rows),
        "ivf_results": len(used),
        "missing_holdouts": sorted(set(range(len(reference_ids))) - seen),
        "errors": dict(errors),
        "error_count": sum(errors.values()),
        "fallbacks": dict(fallbacks),
        "fallback_count": sum(fallbacks.values()),
        "recall_at_10": statistics.mean(recall) if recall else None,
        "min_recall_at_10": min(recall, default=None),
        "ms": percentiles([row["ms"] for row in used]),
        "logical_candidate_bytes": percentiles([row["bytes_read"] for row in disk]),
        "candidate_rows": percentiles([row["rows_scanned"] for row in disk]),
    }


def summarize(path, padded):
    reference, rows = read_capture(path)
    if (reference["rows"], reference["queries"]) != (padded["rows"], padded["queries"]):
        raise ValueError(f"{path}: corpus and holdout counts differ from the padded reference")

    distinct_order = []
    distinct_set = []
    for i, (actual, original) in enumerate(zip(reference["ids"], padded["ids"], strict=True)):
        if actual != original:
            distinct_order.append(i)
        if set(actual) != set(original):
            distinct_set.append(i)

    groups = defaultdict(list)
    for row in rows:
        if row["event"] == "query" and row["codec"] == "disk_ivf_int8":
            groups[row["disk_probes"], row["ef"]].append(row)
    if not groups:
        raise ValueError(f"{path}: no IVF queries")
    return {
        "capture": str(path),
        "backend": reference["backend"],
        "dimensions": reference["dimensions"],
        "rows": reference["rows"],
        "queries": reference["queries"],
        "exact_reference_seconds": reference["seconds"],
        "ordered_exact_matches": reference["queries"] - len(distinct_order),
        "exact_membership_matches": reference["queries"] - len(distinct_set),
        "different_exact_order_holdouts": distinct_order,
        "different_exact_membership_holdouts": distinct_set,
        "missing_probe_counts": sorted(PROBE_MATRIX - {probes for probes, _ in groups}),
        "unbuilt_exact_control": [row for row in rows if row["event"] == "unbuilt_exact"],
        "arms": [
            {"probes": probes, "ef": ef, **summarize_group(arm, reference["ids"])}
            for (probes, ef), arm in sorted(
                groups.items(), key=lambda item: (item[0][0] or 0, item[0][1])
            )
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--padded-reference", type=Path, required=True)
    parser.add_argument("captures", type=Path, nargs="+")
    args = parser.parse_args()
    padded, _ = read_capture(args.padded_reference)
    print(json.dumps({
        "padded_reference": str(args.padded_reference),
        "captures": [summarize(path, padded) for path in args.captures],
    }, indent=2))
