#!/usr/bin/env python3
"""Add the Iteration 12 control queries to the separately labeled hybrid cohorts."""
import argparse
import json
from pathlib import Path

from prepare_passage_iteration12 import sha


def read_source(plan_path, encoded_path, manifest_path):
    plan = json.loads(plan_path.read_text())
    manifest = json.loads(manifest_path.read_text())
    if manifest["sha256"] != {"plan": sha(plan_path), "hotpot-encoded.jsonl": sha(encoded_path)}:
        raise ValueError("planned and encoded source differ from their manifest")
    return plan, manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", nargs=3, type=Path, required=True)
    parser.add_argument("--fresh", nargs=3, type=Path, required=True)
    parser.add_argument("--output", nargs=3, type=Path, required=True)
    args = parser.parse_args()
    old_plan, old = read_source(*args.baseline)
    plan, fresh = read_source(*args.fresh)
    if (old_plan["documents"] != plan["documents"] or old["model"] != fresh["model"]
            or old["revision"] != fresh["revision"]):
        raise ValueError("holdout cohorts must use a single passage corpus and pinned model")
    if set(old["selected_ids"]) & set(fresh["selected_ids"]):
        raise ValueError("baseline already overlaps the independent cohorts")
    plan_path, encoded_path, manifest_path = args.output
    queries = plan["queries"] + [{**query, "cohort": "iteration12"} for query in old_plan["queries"]]
    with plan_path.open("x") as stream:
        json.dump({**plan, "queries": queries, "cohort_sources": [old["sha256"], fresh["sha256"]]},
                  stream, separators=(",", ":"))
    with encoded_path.open("x") as stream, args.fresh[1].open() as new, args.baseline[1].open() as previous:
        for line in new:
            stream.write(line)
        for line in previous:
            query = json.loads(line)
            query["articles"] = []
            print(json.dumps(query, separators=(",", ":")), file=stream)
    with manifest_path.open("x") as stream:
        json.dump({**fresh, "selected_ids": fresh["selected_ids"] + old["selected_ids"],
                   "sha256": {"plan": sha(plan_path), "hotpot-encoded.jsonl": sha(encoded_path)}},
                  stream, indent=2)


if __name__ == "__main__":
    main()
