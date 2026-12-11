"""Evaluate the external Voice Duplex extractor on synthetic development and holdout turns."""

import argparse
from collections import Counter
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time


def module(path):
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location("postcall_worker", path)
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    return worker


def legacy(worker, rows, model):
    response = worker.infer(worker.legacy_payload("candidates", rows, model))
    text = response["choices"][0]["message"].get("content")
    proposals, conflicts, duplicates = worker.candidate_review(text, rows)
    try:
        result = json.loads(text)
    except (ValueError, TypeError):
        reasons = {"invalid_json": 1}
        if isinstance(text, str):
            reasons["starts_code_fence"] = int(text.lstrip().startswith("```"))
    else:
        reasons = {} if isinstance(result, list) else {"wrong_top_level": 1}
        if isinstance(result, list) and len(result) > 8:
            reasons["over_item_limit"] = 1
        elif isinstance(result, list):
            reasons["items_excluded"] = len(result) - len(proposals)
    usage = response.get("usage", {})
    metrics = {
        "model_called": True,
        "structured_valid": not any(reasons.values()),
        "accepted": len(proposals),
        "rejected": reasons,
        "finish_reason": response["choices"][0].get("finish_reason"),
        "prompt_tokens": usage.get("prompt_tokens"),
        "completion_tokens": usage.get("completion_tokens"),
    }
    return proposals, conflicts, duplicates, metrics


def rss(pid):
    if pid is None:
        return None
    output = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True)
    return int(output.strip()) * 1024


def scoped_rows(case, worker):
    """Use the application source predicate with a fixed synthetic clock."""
    now = 2_000_000_000_000
    cutoff = now - worker.retention_ms()
    ages = {"retained": now - 1, "expired": cutoff, "future": now + 1}
    rows = []
    for index, item in enumerate(case["rows"]):
        source = {"text": item} if isinstance(item, str) else item
        row = {
            "text": source["text"], "role": source.get("role", "user"),
            "final_chunk": source.get("final", True),
            "ts_ms": ages[source.get("age", "retained")],
            "evidence": {"id": str(index), "version": index + 1, "collection": "duplex_transcripts"},
        }
        if case.get("consent", True) and worker.retained_final_user(row, cutoff, now):
            rows.append(row)
    return rows


def expected_attributes(case, name, by_id, worker):
    expected = []
    for attribute in case.get(name, []):
        if attribute.startswith("derived:"):
            item, _ = worker.excerpt(by_id[attribute.removeprefix("derived:")])
            expected.append(item["attribute"])
        else:
            expected.append(attribute)
    return sorted(expected)


def quote_matches(item, row, *, exact):
    text = row["text"]
    return item["quote"] == text.strip() if exact else item["quote"] in text


def measure(arms, cases, worker, model, pid, *, alternate=False):
    for case_index, case in enumerate(cases):
        rows = scoped_rows(case, worker)
        by_id = {row["evidence"]["id"]: row for row in rows}
        gold = case["gold"]
        if not gold.keys() <= by_id.keys():
            raise ValueError(f"gold source outside the consented, finalized scope in {case['case']}")
        present = {source for source, row in by_id.items() if worker.excerpt(row)[0] is not None}
        eligible_gold = present.intersection(gold)
        worklist, _ = worker.worklist(rows)
        candidate_ids = {item["evidence"]["id"] for item in worklist.values()}
        order = reversed(arms) if alternate and case_index % 2 else arms
        for arm in order:
            start = time.perf_counter()
            if arm == "legacy":
                if rows:
                    proposals, conflicts, duplicates, metrics = legacy(worker, rows, model)
                else:
                    proposals, conflicts, duplicates = [], [], []
                    metrics = {"model_called": False, "accepted": 0, "rejected": {}}
            else:
                proposals, conflicts, duplicates, metrics = worker.grounded_payload(
                    rows, model, adaptive=arm in ("adaptive", "screened"),
                    **({"screen": True} if arm == "screened" else {}),
                )
            elapsed_ms = (time.perf_counter() - start) * 1000
            found = {item["evidence"]["id"] for item in proposals}
            typed_mismatches = None if arm == "legacy" else sum(
                [item["category"], item["polarity"], item["classification"]] != gold[item["evidence"]["id"]]
                for item in proposals if item["evidence"]["id"] in gold
            )
            yield {
                "arm": arm,
                "case": case["case"],
                "duration_ms": round(elapsed_ms, 3),
                "model_rss_bytes_after": rss(pid),
                "selected_ids": sorted(found),
                "gold": len(gold),
                "correct": len(found.intersection(gold)),
                "eligible_gold": len(eligible_gold),
                "eligible_correct": len(found.intersection(eligible_gold)),
                "eligible_omitted_ids": sorted(eligible_gold - found),
                "policy_excluded_gold_ids": sorted(gold.keys() - present),
                "budget_excluded_gold_ids": sorted(eligible_gold - candidate_ids),
                "scope_excluded_rows": len(case["rows"]) - len(rows),
                "unsupported": len(found.difference(gold)),
                "typed_mismatches": typed_mismatches,
                "invalid_quotes": sum(
                    not quote_matches(item, by_id[item["evidence"]["id"]], exact=arm != "legacy")
                    for item in proposals
                ),
                "invalid_source_revisions": sum(item["evidence"] != by_id[item["evidence"]["id"]]["evidence"]
                                                for item in proposals),
                "non_extractive_values": sum(item["value"].casefold() not in item["quote"].casefold()
                                             for item in proposals),
                "conflicts": conflicts,
                "expected_conflicts": expected_attributes(case, "conflicts", by_id, worker),
                "duplicates": duplicates,
                "expected_duplicates": expected_attributes(case, "duplicates", by_id, worker),
                **metrics,
            }


def summarize(result):
    by_arm = Counter(row["arm"] for row in result)
    for arm, cases in by_arm.items():
        records = [row for row in result if row["arm"] == arm]
        actual = sum(row["correct"] + row["unsupported"] for row in records)
        correct = sum(row["correct"] for row in records)
        gold = sum(row["gold"] for row in records)
        eligible_gold = sum(row["eligible_gold"] for row in records)
        eligible_correct = sum(row["eligible_correct"] for row in records)
        durations = sorted(row["duration_ms"] for row in records)
        yield {
            "arm": arm,
            "cases": cases,
            "gold": gold,
            "precision": correct / actual if actual else None,
            "recall": correct / gold if gold else None,
            "eligible_gold": eligible_gold,
            "eligible_correct": eligible_correct,
            "eligible_source_recall": eligible_correct / eligible_gold if eligible_gold else None,
            "policy_excluded_gold": sum(len(row["policy_excluded_gold_ids"]) for row in records),
            "budget_excluded_gold": sum(len(row["budget_excluded_gold_ids"]) for row in records),
            "scope_excluded_rows": sum(row["scope_excluded_rows"] for row in records),
            "accepted": sum(row["accepted"] for row in records),
            "unsupported": actual - correct,
            "invalid_quotes": sum(row["invalid_quotes"] for row in records),
            "invalid_source_revisions": sum(row["invalid_source_revisions"] for row in records),
            "non_extractive_values": sum(row["non_extractive_values"] for row in records),
            "typed_mismatches": None if arm == "legacy" else sum(row["typed_mismatches"] for row in records),
            "valid_model_outputs": sum(row.get("structured_valid") is True and row["model_called"]
                                       for row in records),
            "valid_followup_outputs": sum(row.get("followup_structured_valid") is True
                                          for row in records),
            "conflict_matches": sum(row["conflicts"] == row["expected_conflicts"] for row in records),
            "duplicate_matches": sum(row["duplicates"] == row["expected_duplicates"] for row in records),
            "labeled_conflict_cases": sum(bool(row["expected_conflicts"]) for row in records),
            "labeled_conflict_matches": sum(bool(row["expected_conflicts"]) and
                                            row["conflicts"] == row["expected_conflicts"] for row in records),
            "labeled_duplicate_cases": sum(bool(row["expected_duplicates"]) for row in records),
            "labeled_duplicate_matches": sum(bool(row["expected_duplicates"]) and
                                             row["duplicates"] == row["expected_duplicates"] for row in records),
            "model_calls": sum(row.get("model_calls", row["model_called"]) for row in records),
            "prompt_tokens": sum((row.get("prompt_tokens") or 0) +
                                 (row.get("followup_prompt_tokens") or 0) for row in records),
            "completion_tokens": sum((row.get("completion_tokens") or 0) +
                                     (row.get("followup_completion_tokens") or 0) for row in records),
            "latency_p50_ms": durations[math.ceil(len(durations) * .50) - 1],
            "latency_p95_ms": durations[math.ceil(len(durations) * .95) - 1],
            "sum_duration_ms": round(sum(row["duration_ms"] for row in records), 3),
            "max_sampled_model_rss_bytes": max((row["model_rss_bytes_after"] or 0 for row in records), default=0),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=lambda x: Path(x).resolve(), required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--split", choices=["development", "holdout"], required=True)
    parser.add_argument(
        "--arm", choices=["grounded", "adaptive", "screened", "adaptive-vs-screened",
                          "grounded-vs-adaptive", "legacy", "both"],
        default="both",
    )
    parser.add_argument("--model-pid", type=int)
    parser.add_argument("--model", default="local")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--capture-followup", action="store_true",
                        help="capture bounded follow-up model text from a synthetic pilot")
    args = parser.parse_args()
    os.environ["VOICE_DUPLEX_LOCAL_LLM_URL"] = args.endpoint
    os.environ.pop("VOICE_DUPLEX_RELAYDB_SCREEN_POSTCALL", None)
    records = []
    comparisons = {"both": ["legacy", "grounded"], "grounded-vs-adaptive": ["grounded", "adaptive"],
                   "adaptive-vs-screened": ["adaptive", "screened"]}
    arms = comparisons.get(args.arm, [args.arm])
    fixture = json.loads(args.fixture.read_text())
    ident = {"split": args.split, "fixture_sha256": hashlib.sha256(args.fixture.read_bytes()).hexdigest()}
    worker = module(args.worker)
    if args.capture_followup:
        infer = worker.infer

        def capture(payload):
            result = infer(payload)
            wrapper = payload.get("response_format", {}).get("json_schema", {})
            if wrapper.get("name") == "grounded_eligibility":
                content = result["choices"][0]["message"].get("content")
                print(json.dumps({"followup": content[:1024] if isinstance(content, str) else None}),
                      file=sys.stderr, flush=True)
            return result

        worker.infer = capture
    for row in measure(
        arms, fixture[args.split], worker, args.model, args.model_pid,
        alternate=args.arm in ("grounded-vs-adaptive", "adaptive-vs-screened"),
    ):
        records.append(row)
        print(json.dumps({"type": "case", **ident, **row}), flush=True)
    for summary in summarize(records):
        print(json.dumps({"type": "summary", **ident, **summary}), flush=True)


if __name__ == "__main__":
    main()
