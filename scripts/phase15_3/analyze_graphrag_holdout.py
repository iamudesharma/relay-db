"""Attribute top-three evidence displacement on frozen GraphRAG captures."""

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CAPTURES = ROOT / "docs/benchmarks"
FIXED = CAPTURES / "phase10-2-retrieval-performance/hybrid"
SHARED = CAPTURES / "phase15-stabilization/graphrag"
TOP = 3


def rows(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def profiles(path, kind, wanted, evidence_field):
    profile_rows = defaultdict(dict)
    for row in rows(path):
        if row["kind"] != kind or row["profile"] not in wanted:
            continue
        case, profile = row["case"], row["profile"]
        evidence = row[evidence_field]
        assert profile not in profile_rows[case], (path, case, profile)
        assert len({hit["source_id"] for hit in evidence}) == len(evidence), (path, case, profile)
        profile_rows[case][profile] = evidence
    assert all(profile_rows[case].keys() == set(wanted) for case in profile_rows), path
    return profile_rows


def identity(ranking):
    return [(entry["source_id"], entry["chunk_id"], entry.get("quote_sha256")) for entry in ranking]


def analyze(pair, labels, kind, wanted, evidence_field):
    left, right = [profiles(path, kind, wanted, evidence_field) for path in pair]
    assert set(left) == set(right) == set(labels)
    cases = []
    totals = Counter()
    for case, gold in labels.items():
        assert all(identity(left[case][name]) == identity(right[case][name]) for name in wanted), case
        rankings = {name: [entry["source_id"] for entry in left[case][name]] for name in wanted}
        v_ids, hybrid_ids, lexical_ids = [rankings[name] for name in wanted]
        v_gold, hybrid_gold = set(v_ids[:TOP]) & gold, set(hybrid_ids[:TOP]) & gold
        dropped, gained = sorted(v_gold - hybrid_gold), sorted(hybrid_gold - v_gold)
        direction = "same"
        if len(dropped) > len(gained):
            direction = "fewer"
        elif len(gained) > len(dropped):
            direction = "more"
        totals[direction + "_cases"] += 1
        totals["changed_top_three_order"] += v_ids[:TOP] != hybrid_ids[:TOP]
        totals["changed_top_three_set"] += set(v_ids[:TOP]) != set(hybrid_ids[:TOP])
        totals["labeled_sources"] += len(gold)
        totals["vector_hits"] += len(v_gold)
        totals["hybrid_hits"] += len(hybrid_gold)
        totals["lost_labeled_sources"] += len(dropped)
        totals["gained_labeled_sources"] += len(gained)
        totals["lost_sources_in_lexical_capture"] += sum(source in lexical_ids for source in dropped)
        cases.append({"case": case, "labeled": sorted(gold), "vector_top_three": v_ids[:TOP],
                      "hybrid_top_three": hybrid_ids[:TOP], "lost": dropped, "gained": gained,
                      "lost_lexical_ranks": {source: lexical_ids.index(source) + 1 if source in lexical_ids else None
                                             for source in dropped}})
    return {"sqlite_native_order_and_evidence_identity_match": True, "totals": dict(totals),
            "cases": cases, "captures": {str(path.relative_to(ROOT)): digest(path) for path in pair}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    labels = {row["id"]: {source for source, _ in row["gold"]} for row in rows(args.corpus)}
    assert len(labels) == 64
    fixed = tuple(FIXED / f"fixed-holdout-{backend}.jsonl" for backend in ("sqlite", "native"))
    shared = tuple(SHARED / f"qualification-{backend}" / "requests.jsonl" for backend in ("sqlite", "native"))
    fixture_sha256 = digest(args.corpus)
    assert all(rows(path)[0]["fixture_sha256"] == fixture_sha256 for path in fixed)
    assert all(rows(path)[0]["corpus_sha256"] == fixture_sha256 for path in shared)
    result = {"fixture_sha256": fixture_sha256,
              "fixed": analyze(fixed, labels, "ranking", ("vector", "control_rrf", "text"), "hits"),
              "shared": analyze(shared, labels, "query", ("vector", "hybrid", "bm25"), "evidence")}
    with args.output.open("x") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
