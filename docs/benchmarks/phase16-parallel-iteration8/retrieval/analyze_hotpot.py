"""Reconcile archived fixture rankings separately from HotpotQA source labels."""

import argparse
from hashlib import file_digest, sha256
import json
from math import ceil, sqrt
from operator import mul
from pathlib import Path
from statistics import mean
import struct


DIMENSIONS = 384
PROBES = (1, 4, 8, 16, 32, 64)
K = 10
BACKENDS = ("sqlite", "native")


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def jsonl(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def p95(values):
    return sorted(values)[ceil(len(values) * 0.95) - 1]


def packed_vectors(encoded, source):
    if digest(encoded) != source["sha256"][encoded.name]:
        raise ValueError("encoded HotpotQA fixture does not match the archived manifest")
    queries = jsonl(encoded)
    if [query["id"] for query in queries] != source["selected_ids"]:
        raise ValueError("query identity or order differs from the archived manifest")
    vector = struct.Struct(f"<{DIMENSIONS}f")
    documents = {}
    for query in queries:
        for article in query["articles"]:
            source_id = article["source_id"]
            values = vector.pack(*article["embedding"])
            if documents.setdefault(source_id, values) != values:
                raise ValueError(f"inconsistent vector for source {source_id}")
    source_ids = sorted(documents)
    query_bytes = [vector.pack(*query["embedding"]) for query in queries]
    rows = [documents[source_id] for source_id in source_ids]
    row_for = {source_id: f"v{index:07}" for index, source_id in enumerate(source_ids)}
    gold = [sorted({row_for[source_id] for source_id, _ in query["gold"]}) for query in queries]
    return queries, gold, vector, rows, query_bytes


def exact_scores(vector, rows, queries):
    documents = [vector.unpack(row) for row in rows]
    norms = [sum(map(mul, row, row)) for row in documents]
    results = []
    for values in queries:
        query = vector.unpack(values)
        q_norm = sum(map(mul, query, query))
        scores = {
            f"v{index:07}": sum(map(mul, query, row)) / sqrt(q_norm * norm)
            for index, (row, norm) in enumerate(zip(documents, norms, strict=True))
        }
        results.append(scores)
    return results


def ranking(ids, scores):
    return sorted(ids, key=lambda row: (-scores[row], row))


def load_run(directory, backend, exact, expected_hashes, rows_count):
    capture = directory / f"{backend}.jsonl"
    summary = directory / f"{backend}.json"
    info = json.loads(summary.read_text())
    if info["exit"] or any(info[key] != value for key, value in expected_hashes.items()):
        raise ValueError(f"{backend} capture has a failed exit or mismatched inputs")
    events = jsonl(capture)
    reference, = [row for row in events if row["event"] == "reference"]
    if reference["ids"] != exact or (reference["rows"], reference["queries"], reference["dimensions"]) != (
        rows_count, len(exact), DIMENSIONS
    ):
        raise ValueError(f"{backend} archived reference differs from independent Float32 exact order")
    records = {}
    for row in events:
        if row["event"] != "query":
            continue
        key = row["disk_probes"], row["query"]
        if key in records or row.get("plan") != "disk_ivf_int8_rerank" or "error" in row:
            raise ValueError(f"unexpected {backend} query outcome for {key}")
        records[key] = row
    if records.keys() != {(probe, query) for probe in PROBES for query in range(len(exact))}:
        raise ValueError(f"incomplete set of {backend} query outcomes")
    build, = [row["state"] for row in events if row["event"] == "build"]
    if build["source_watermark"] != build["indexed_watermark"] or not build["ready"]:
        raise ValueError(f"{backend} archive does not have a current ready generation")
    return records, {
        "capture_sha256": digest(capture),
        "capture_summary_sha256": digest(summary),
        "binary_sha256": info["binary_sha256"],
        "artifact_bytes": build["persistent_bytes"],
        "recorded_process_peak_rss_bytes": info["peak_rss_bytes"],
    }


def compare(records, queries, gold, rankings, scores, rows_count):
    cases = []
    for index, query in enumerate(queries):
        exact = rankings[index][:K]
        reference = set(exact)
        labels = set(gold[index])
        result = {
            "query_id": query["id"],
            "gold": gold[index],
            "gold_exact_ranks": {label: rankings[index].index(label) + 1 for label in gold[index]},
            "exact_top_10": exact,
            "per_probe": {},
        }
        for probe in PROBES:
            runs = [records[backend][probe, index] for backend in BACKENDS]
            hits = runs[0]["ids"]
            disk = runs[0]["plan_details"]["disk"]
            if len(set(hits)) != len(hits) or len(hits) > K or ranking(hits, scores[index]) != hits:
                raise ValueError(f"invalid or non-exact final order for query {index}, {probe} probes")
            routed = disk["rows_scanned"]
            eligible = runs[0]["eligible"]
            reranked = runs[0]["plan_details"]["vector_candidates"]
            if disk["rows_total"] != rows_count or not (0 <= len(hits) <= reranked <= eligible == routed <= rows_count):
                raise ValueError("fixture requires a stable, fully eligible posting corpus")
            for row in runs:
                stats = row["plan_details"]["disk"]
                paired = (
                    row["ids"], row["eligible"], row["plan_details"]["vector_candidates"],
                    stats["rows_scanned"], stats["rows_total"], stats["lists_scanned"], stats["lists_total"]
                )
                if paired != (hits, eligible, reranked, routed, rows_count, disk["lists_scanned"], disk["lists_total"]):
                    raise ValueError(f"backend results differ for query {index}, {probe} probes")
                if row["recall_at_10"] != len(reference & set(hits)) / K:
                    raise ValueError(f"archived recall differs for query {index}, {probe} probes")
            missing = reference - set(hits)
            result["per_probe"][str(probe)] = {
                "returned": hits,
                "rows_routed": routed,
                "lists_routed": disk["lists_scanned"],
                "rows_float32_reranked": reranked,
                "missing_exact_neighbors": len(missing),
                "routing_only_missing_exact_neighbors": len(missing) if eligible == reranked else 0,
                "routing_lower_bound": max(0, len(missing) - (eligible - reranked)),
                "retrieved_gold": sorted(labels & set(hits)),
                "lost_gold_vs_exact": sorted((labels & reference) - set(hits)),
                "gained_gold_vs_exact": sorted((labels & set(hits)) - reference),
            }
        cases.append(result)
    return cases


def summarize(cases, records):
    summary = {}
    for probe in PROBES:
        rows = [case["per_probe"][str(probe)] for case in cases]
        summary[str(probe)] = {
            "queries": len(rows),
            "exact_neighbor_recall_at_10": 1 - mean(row["missing_exact_neighbors"] / K for row in rows),
            "gold_source_macro_recall_at_10": mean(
                len(row["retrieved_gold"]) / len(case["gold"])
                for case, row in zip(cases, rows, strict=True)
            ),
            "queries_with_all_gold": sum(
                len(row["retrieved_gold"]) == len(case["gold"])
                for case, row in zip(cases, rows, strict=True)
            ),
            "gold_labels_lost_vs_exact": sum(len(row["lost_gold_vs_exact"]) for row in rows),
            "gold_labels_gained_vs_exact": sum(len(row["gained_gold_vs_exact"]) for row in rows),
            "missing_exact_neighbors": sum(row["missing_exact_neighbors"] for row in rows),
            "queries_without_candidate_pruning": sum(
                row["rows_routed"] == row["rows_float32_reranked"] for row in rows
            ),
            "routing_only_missing_exact_neighbors": sum(
                row["routing_only_missing_exact_neighbors"] for row in rows
            ),
            "routing_lower_bound": sum(row["routing_lower_bound"] for row in rows),
            "p95_routed_rows": p95([row["rows_routed"] for row in rows]),
            "archived_profiles": {
                backend: {
                    "p95_query_ms": p95([records[backend][probe, q]["ms"] for q in range(len(cases))]),
                    "p95_rerank_ms": p95([
                        records[backend][probe, q]["plan_details"]["disk"]["timing"]["authoritative_rerank_ms"]
                        for q in range(len(cases))
                    ]),
                    "p95_logical_bytes_read": p95([
                        records[backend][probe, q]["plan_details"]["disk"]["bytes_read"]
                        for q in range(len(cases))
                    ]),
                }
                for backend in BACKENDS
            },
        }
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("encoded", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("captures", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    source = json.loads(args.manifest.read_text())
    queries, gold, vector, rows, query_bytes = packed_vectors(args.encoded, source)
    scores = exact_scores(vector, rows, query_bytes)
    rankings = [ranking(score, score) for score in scores]
    exact = [ranked[:K] for ranked in rankings]
    hashes = {
        "input_sha256": digest(args.encoded),
        "corpus_sha256": sha256(b"".join(rows)).hexdigest(),
        "holdout_sha256": sha256(b"".join(query_bytes)).hexdigest(),
    }
    records = {}
    runs = {}
    for backend in BACKENDS:
        records[backend], runs[backend] = load_run(args.captures, backend, exact, hashes, len(rows))
    if len({run["binary_sha256"] for run in runs.values()}) != 1:
        raise ValueError("capture backends need the same executable")
    cases = compare(records, queries, gold, rankings, scores, len(rows))
    result = {
        "analysis_source_sha256": digest(Path(__file__)),
        "source_manifest_sha256": digest(args.manifest),
        "input_sha256": hashes,
        "model": source["model"],
        "model_revision": source["revision"],
        "model_onnx_sha256": source["sha256"]["e5-model.onnx"],
        "tokenizer_sha256": source["sha256"]["e5-tokenizer.json"],
        "dataset_file_sha256": source["sha256"]["hotpot-validation.parquet"],
        "selection": {"salt": source["salt"], "criterion": source["criterion"]},
        "rows": len(rows),
        "dimensions": DIMENSIONS,
        "queries": len(queries),
        "gold_labels": sum(map(len, gold)),
        "exact_gold_labels": sum(len(set(r) & set(labels)) for r, labels in zip(exact, gold, strict=True)),
        "gold_outside_exact_top_10": [
            {"query_id": case["query_id"], "label": label, "exact_rank": rank}
            for case in cases for label, rank in case["gold_exact_ranks"].items() if rank > K
        ],
        "exact_gold_source_macro_recall_at_10": mean(
            len(set(r) & set(labels)) / len(labels) for r, labels in zip(exact, gold, strict=True)
        ),
        "ordered_rankings_verified": len(queries) * len(PROBES) * len(BACKENDS),
        "captures": runs,
        "probes": summarize(cases, records),
        "cases": cases,
    }
    with args.output.open("x") as stream:
        json.dump(result, stream, indent=2, sort_keys=True)
        stream.write("\n")


if __name__ == "__main__":
    main()
