#!/usr/bin/env python3
"""Compute per-scenario and macro metrics from labeled graph engine output."""
import argparse
import collections
import json
import math
import statistics
from pathlib import Path


def score(row):
    ids = row["ranked_ids"]
    k = row["k"]
    good = set(row["labels_relevant"])
    if not good or len(ids) > k or len(ids) != len(set(ids)):
        raise ValueError("invalid labeled ranking")
    ranks = [rank for rank, candidate in enumerate(ids, 1) if candidate in good]
    discounts = lambda rank: 1 / math.log2(rank + 1)
    return {
        "recall_at_k": len(ranks) / len(good),
        "precision_at_k": len(ranks) / k,
        "mrr": 1 / min(ranks) if ranks else 0,
        "ndcg_at_k": sum(map(discounts, ranks)) / sum(map(discounts, range(1, min(k, len(good)) + 1))),
        "constraint_violation_fraction": len(set(ids) & set(row["labels_forbidden"])) / max(len(ids), 1),
        "stale_preference_violation_fraction": len(set(ids) & set(row["labels_stale"])) / max(len(ids), 1),
        "stale_fact_fraction": (len(row["returned_stale_fact_ids"]) / len(row["returned_fact_ids"])
                                if row["returned_fact_ids"] else None),
        "graph_evidence_fraction": len(set(ids) & set(row["graph_evidence_ids"])) / max(len(ids), 1),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", nargs="+", type=Path)
    args = parser.parse_args()
    rows = [json.loads(line) for path in args.captures for line in path.open()]
    groups = collections.defaultdict(list)
    for row in rows:
        if row.get("type") == "quality":
            result = score(row)
            print(json.dumps({"fixture": row["workload"], "case": row["case"], "method": row["method"], **result}))
            groups[row["workload"],row["method"]].append(result)
    for (fixture,method), cases in sorted(groups.items()):
        print(json.dumps({"fixture": fixture, "method": method, "scenarios": len(cases),
                          "macro": {key: statistics.mean(values) if (values := [c[key] for c in cases if c[key] is not None]) else None
                                    for key in cases[0]}}))


if __name__ == "__main__":
    main()
