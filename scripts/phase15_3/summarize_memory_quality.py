"""Summarize fixture-matched independent memory quality and runtime costs."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from statistics import mean, median


def p(values, fraction):
    if not values:
        return None
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def timing(values):
    return {"p50": median(values), "p95": p(values, .95), "p99": p(values, .99)} if values else None


def row_id(record):
    return int(record["id"].removeprefix("memory-"))


def candidate_reason(candidate):
    if candidate is None:
        return "not_materialized_or_authoritatively_filtered"
    return candidate.get("fate", "after_authoritative_verification")


def summarize(path):
    events = [json.loads(line) for line in path.read_text().splitlines()]
    configuration, = (row for row in events if row["event"] == "configuration")
    groups = defaultdict(list)
    failures = []
    reasons = []
    for row in events:
        if row["event"] != "query":
            continue
        for family in (row["family"], "all"):
            groups[row["rows"], row["phase"], row["mode"], family].append(row)
        if "error" in row:
            failures.append({key: row[key] for key in ("rows", "case", "phase", "mode", "round", "error")})
            continue
        verified = {row_id(candidate): candidate for candidate in row["diagnostics"].get("candidates", [])}
        expected = set(row["ground_truth"])
        result = {record["row"] for record in row["returned"]}
        row["candidate_recall_before_ranking"] = len(expected.intersection(verified)) / len(expected)
        misses = {str(expected_row): candidate_reason(verified.get(expected_row))
                  for expected_row in sorted(expected - result)}
        if misses and row["round"] == 0 and row["phase"] == "warm":
            reasons.append(dict(rows=row["rows"], case=row["case"], family=row["family"],
                                mode=row["mode"], missing=misses))
    results = []
    for key, rows in sorted(groups.items()):
        size, phase, mode, family = key
        good = [row for row in rows if "error" not in row]
        metrics = defaultdict(list)
        stage = defaultdict(list)
        plan = Counter()
        disk_status = Counter()
        for row in good:
            metrics["exact_recall_at_10"].append(row["exact_recall_at_10"])
            metrics["candidate_recall_before_ranking"].append(row["candidate_recall_before_ranking"])
            for name, value in row["labels"].items():
                if value is not None:
                    metrics[name].append(value)
            diagnostics = row["diagnostics"]
            for source in (diagnostics, diagnostics.get("discovery", {})):
                for name, value in source.items():
                    if isinstance(value, (float, int)) and not isinstance(value, bool):
                        stage[name].append(value)
            plan[diagnostics.get("discovery", {}).get("plan", "unknown")] += 1
            disk_status[diagnostics.get("discovery", {}).get("disk_index") or "not_attempted"] += 1
        results.append(dict(rows=size, phase=phase, mode=mode, family=family,
                            attempts=len(rows), cases=len({row["case"] for row in rows}),
                            returned=len(good), complete=sum(row["complete"] for row in good),
                            incomplete=sum(not row["complete"] for row in good),
                            empty=sum(row["empty"] for row in good),
                            status=Counter(row.get("error", "returned") for row in rows),
                            query_ms=timing([row["elapsed_ms"] for row in good]),
                            stage_work_and_ms={key: timing(values) for key, values in sorted(stage.items())},
                            plans=dict(plan), disk_status=dict(disk_status),
                            statistics={key: mean(values) for key, values in metrics.items()}))
    recovery = [row for row in events if row["event"] == "recovery"]
    return dict(
        configuration=configuration, results=results, failures=failures, first_round_misses=reasons,
        stages=[row for row in events if row["event"] == "stage"],
        inserts=[row for row in events if row["event"] == "insert"],
        reopen=[row for row in events if row["event"] == "reopen"],
        artifacts=[row for row in events if row["event"] == "artifact"],
        history=[row for row in events if row["event"] == "history_query"],
        storage=[row for row in events if row["event"] == "storage"],
        recovery=recovery,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("summary", type=Path)
    args = parser.parse_args()
    result = summarize(args.capture)
    with args.summary.open("x") as stream:
        json.dump(result, stream, indent=2, allow_nan=False)
        stream.write("\n")


if __name__ == "__main__":
    main()
