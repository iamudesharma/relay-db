"""Measure HotpotQA passage retrieval separately from exact-neighbor agreement."""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
from hashlib import file_digest
import json
import math
import os
from pathlib import Path
import resource
import statistics
import struct
import subprocess
import sys


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] if values else None


def fixture(encoded, destination):
    destination.mkdir(parents=True, exist_ok=True)
    with encoded.open() as stream:
        questions = [json.loads(line) for line in stream]
    documents = {}
    for question in questions:
        for article in question["articles"]:
            vector = struct.pack("<384f", *article["embedding"])
            key = article["source_id"]
            if documents.setdefault(key, vector) != vector:
                raise ValueError(f"inconsistent embedding for source {key}")
    ids = sorted(documents)
    truth = [{source for source, _ in q["gold"]} for q in questions]
    if any(not gold or not gold <= documents.keys() for gold in truth):
        raise ValueError("evaluation requires eligible gold source IDs")
    corpus, holdout = destination / "corpus.f32", destination / "holdout.f32"
    corpus.write_bytes(b"".join(documents[key] for key in ids))
    holdout.write_bytes(b"".join(struct.pack("<384f", *q["embedding"]) for q in questions))
    return corpus, holdout, ids, truth


def metrics(capture, ids, truth):
    with capture.open() as stream:
        events = [json.loads(line) for line in stream]
    ref = next(event for event in events if event["event"] == "reference")
    groups = defaultdict(list)
    for record in events:
        if record["event"] == "query":
            groups[record["disk_probes"]].append(record)

    def gold_recall(ranked, query):
        relevant = {ids[int(id_[1:])] for id_ in ranked}
        return len(relevant & truth[query]) / len(truth[query])

    summary = {}
    for probes, records in sorted(groups.items()):
        accepted = [r for r in records if r.get("plan") == "disk_ivf_int8_rerank"]
        summary[probes] = {
            "offered": len(records), "assigned_route": len(accepted),
            "errors": sum("error" in r for r in records),
            "fallbacks": len(records) - len(accepted) - sum("error" in r for r in records),
            "exact_neighbor_recall_at_10": sum(r["recall_at_10"] for r in accepted) / len(records),
            "gold_source_recall_at_10": sum(gold_recall(r["ids"], r["query"]) for r in accepted) / len(records),
            "p95_ms": percentile([r["ms"] for r in accepted], .95),
        }
    return {
        "exact_gold_source_recall_at_10": statistics.mean(gold_recall(ranked, i) for i, ranked in enumerate(ref["ids"])),
        "probes": summary,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("encoded", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    corpus, holdout, ids, truth = fixture(args.encoded, args.fixture)
    binary = args.binary.resolve()
    command = [str(binary), args.backend, str(len(ids)), str(corpus.resolve()), str(holdout.resolve()),
               str(len(truth)), "384", "hotpotqa-multilingual-e5-small", "ivf-only"]
    case = args.output / args.backend
    raw = case.with_suffix(".jsonl")
    started = datetime.now(timezone.utc).isoformat()
    with raw.open("x") as capture, case.with_suffix(".stderr.log").open("x") as error:
        proc = subprocess.run(command, stdout=capture, stderr=error, env={**os.environ, "RELAYDB_VECTOR_PROFILE": "1"})
    resources = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = {"command": command, "started": started, "finished": datetime.now(timezone.utc).isoformat(),
              "binary_sha256": sha(binary), "input_sha256": sha(args.encoded),
              "corpus_sha256": sha(corpus), "holdout_sha256": sha(holdout), "exit": proc.returncode,
              "peak_rss_bytes": resources.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
              "rows": len(ids), "queries": len(truth)}
    if proc.returncode == 0:
        result.update(metrics(raw, ids, truth))
    with case.with_suffix(".json").open("x") as stream:
        json.dump(result, stream, indent=2)
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
