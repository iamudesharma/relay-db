"""Classify archived I9 source omissions at the preserved policy and model boundaries."""

import argparse
import hashlib
import json
from pathlib import Path

from postcall_extraction_evaluation import module, scoped_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=lambda x: Path(x).resolve(), required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    args = parser.parse_args()

    worker = module(args.worker)
    fixture = json.loads(args.fixture.read_text())["holdout"]
    fixture_digest = hashlib.sha256(args.fixture.read_bytes()).hexdigest()
    archive = {}
    for line in args.archive.read_text().splitlines():
        row = json.loads(line)
        if row["type"] == "case" and row["arm"] == "grounded":
            if row["fixture_sha256"] != fixture_digest or row["case"] in archive:
                raise ValueError("archive does not match the supplied fixture")
            archive[row["case"]] = row
    if archive.keys() != {case["case"] for case in fixture}:
        raise ValueError("archive is missing fixture cases")

    for case in fixture:
        measured = archive[case["case"]]
        rows = scoped_rows(case, worker)
        by_id = {row["evidence"]["id"]: row for row in rows}
        candidates, _ = worker.worklist(rows)
        eligible = {item["evidence"]["id"] for item in candidates.values()}
        if len(eligible) != measured["eligible"]:
            raise ValueError(f"candidate count differs from archived case {case['case']}")
        for source, label in case["gold"].items():
            if source in measured["selected_ids"]:
                continue
            row = by_id.get(source)
            item, reason = worker.excerpt(row) if row else (None, "source_scope")
            if source in eligible:
                reason = "eligible_model_omission"
            elif item:
                reason = "candidate_budget"
            print(json.dumps({
                "case": case["case"], "source_id": source, "category": label[0],
                "polarity": label[1], "classification": label[2], "reason": reason,
                "candidate_count": len(candidates), "selected_ids": measured["selected_ids"],
                "finish_reason": measured["finish_reason"],
                "structured_valid": measured["structured_valid"],
                "prompt_tokens": measured["prompt_tokens"],
                "completion_tokens": measured["completion_tokens"],
            }))


if __name__ == "__main__":
    main()
