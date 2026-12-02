"""Attribute recall loss and screen a bounded IVF list-order alternative offline."""

from argparse import ArgumentParser
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import sys
from time import perf_counter_ns

import numpy as np


HOLDOUT_SEED = 202612027683
DIMENSIONS = 768
ROW_COUNT = 10_000
PROBES = 64
HOLDOUT_QUERIES = 48
PENALTIES = (0.0, 0.0025, 0.005, 0.01, 0.02)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def percentile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def unit(rows):
    norm = np.linalg.norm(rows.astype(np.float64), axis=1)
    if not np.all(norm > 0):
        raise ValueError("expected nonzero corpus and query vectors")
    return (rows / norm[:, None]).astype(np.float32)


def fit(points, maximum):
    """RelayDB-style farthest-first spherical fit with four refinement rounds."""
    centers = [points[0]]
    similarity = np.full(len(points), -np.inf, dtype=np.float32)
    while len(centers) < maximum:
        np.maximum(similarity, points @ centers[-1], out=similarity)
        position = int(similarity.argmin())
        if similarity[position] >= 0.999999:
            break
        centers.append(points[position])
    centers = np.array(centers)
    for _ in range(4):
        labels = np.argmax(points @ centers.T, axis=1)
        totals = np.zeros_like(centers)
        np.add.at(totals, labels, points)
        present = np.any(totals != 0, axis=1)
        centers[present] = unit(totals[present])
    return centers


def route(points):
    """Use the product's sample, parent count, and per-parent leaf limit."""
    sample_limit = min(len(points), 8192, (16 << 20) // (DIMENSIONS * 4))
    def sample_key(i):
        key = f"v{i:07}".encode("ascii")
        return int.from_bytes(hashlib.sha256(key).digest()[:8], "little"), i

    sample_ids = sorted(range(len(points)), key=sample_key)[:sample_limit]
    sample = points[sample_ids]
    parents = fit(sample, min(16, math.ceil(sample_limit / 16)))
    sample_labels = np.argmax(sample @ parents.T, axis=1)
    labels = np.argmax(points @ parents.T, axis=1)
    centers, postings = [], []
    for parent in range(len(parents)):
        bucket = sample[sample_labels == parent]
        leaves = fit(bucket, min(32, math.ceil(len(bucket) / 16))) if len(bucket) else parents[parent:parent+1]
        doc_ids = np.flatnonzero(labels == parent)
        leaf_labels = np.argmax(points[doc_ids] @ leaves.T, axis=1)
        for leaf, center in enumerate(leaves):
            members = doc_ids[leaf_labels == leaf]
            if len(members):
                centers.append(center)
                postings.append(members)
    return np.array(centers), postings, sample_limit


def exact_top(document_rows, query):
    values = np.empty(len(document_rows))
    for i in range(0, len(document_rows), 256):
        rows = document_rows[i:i+256].astype(np.float64)
        values[i:i+len(rows)] = (rows @ query) / np.linalg.norm(rows, axis=1)
    # Implement an ID tie-break without perturbing the scores.
    return np.lexsort((np.arange(len(values)), -values))[:10], values


def encode(corpus):
    codes = np.empty(corpus.shape, dtype=np.int8)
    norms = np.empty(len(corpus), dtype=np.float64)
    for i in range(0, len(corpus), 256):
        rows = corpus[i:i+256].astype(np.float64)
        block = np.rint(rows / np.max(np.abs(rows), axis=1)[:, None] * 127.0).astype(np.int8)
        codes[i:i+len(rows)] = block
        norms[i:i+len(rows)] = np.linalg.norm(block.astype(np.float64), axis=1)
    return codes, norms


def select(scores, sizes, postings, row_limit, alternative=None):
    adjusted = scores if alternative is None else scores - alternative * (sizes / np.median(sizes) - 1)
    ranked = np.lexsort((np.arange(len(scores)), -adjusted))
    used = 0
    selected = []
    for pos in ranked:
        if used + sizes[pos] > row_limit:
            if alternative is None:
                break
            continue
        selected.append(postings[pos])
        used += sizes[pos]
        if len(selected) == PROBES:
            break
    return np.concatenate(selected), len(selected)


def coverage(exact, found):
    return np.intersect1d(exact, found, assume_unique=True).size / len(exact)


def evaluate(query, scores, exact, value, codes, norms, sizes, postings, budget, alternative=None):
    started = perf_counter_ns()
    ids, probes = select(scores, sizes, postings, budget, alternative)
    selected = perf_counter_ns()
    approximate = (codes[ids].astype(np.float64) @ query) / norms[ids]
    ranked = ids[np.lexsort((ids, -approximate))[:32]]
    scored = perf_counter_ns()
    reranked = ranked[np.lexsort((ranked, -value[ranked]))[:10]]
    return {
        "routing_recall_at_10": coverage(exact, ids),
        "int8_top_10_recall": coverage(exact, ranked[:10]),
        "int8_window_32_reranked_recall": coverage(exact, reranked),
        "int8_top_10_ids": ranked[:10].tolist(),
        "int8_window_32_reranked_ids": reranked.tolist(),
        "rows": len(ids),
        "probes": probes,
        "selection_ms": (selected-started) / 1e6,
        "int8_scoring_ms": (scored-selected) / 1e6,
    }


def mean(values):
    return sum(values) / len(values)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("output", type=Path)
    arguments = parser.parse_args()
    corpus_path = arguments.fixture / "corpus.f32"
    dev_path = arguments.fixture / "heldout.f32"
    corpus = np.memmap(corpus_path, dtype="<f4", mode="r", shape=(ROW_COUNT, DIMENSIONS))
    development = np.fromfile(dev_path, dtype="<f4").reshape((-1, DIMENSIONS))
    if development.shape != (24, DIMENSIONS):
        raise ValueError("need the archived 24-query development fixture")

    centers, postings, trained = route(unit(corpus))
    sizes = np.array([len(rows) for rows in postings])
    dev_queries = unit(development)
    dev_scores = dev_queries @ centers.T
    dev_exact = [exact_top(corpus, query.astype(np.float64))[0] for query in dev_queries]
    development_default = [select(scores, sizes, postings, ROW_COUNT)[0] for scores in dev_scores]
    row_budget = percentile([len(rows) for rows in development_default], 0.95)
    fixed_development = {
        "default_64_probe_coverage": mean([
            coverage(exact, ids) for exact, ids in zip(dev_exact, development_default, strict=True)
        ]),
        "row_capped_64_probe_coverage": mean([
            coverage(exact, select(scores, sizes, postings, row_budget)[0])
            for exact, scores in zip(dev_exact, dev_scores, strict=True)
        ]),
    }
    trials = [{"penalty": penalty, "mean_development_coverage": mean([
        coverage(exact, select(scores, sizes, postings, row_budget, penalty)[0])
        for scores, exact in zip(dev_scores, dev_exact, strict=True)
    ])} for penalty in PENALTIES]
    choice = max(trials, key=lambda trial: (trial["mean_development_coverage"], -trial["penalty"]))
    # The independently seeded holdout is generated after tuning is frozen.
    holdout = unit(np.random.default_rng(HOLDOUT_SEED).standard_normal((HOLDOUT_QUERIES,DIMENSIONS)).astype(np.float32))
    codes, norms = encode(corpus)
    outcomes = []
    strategies = (("fixed", None), ("size_aware", choice["penalty"]))
    for ordinal, query in enumerate(holdout):
        exact, values = exact_top(corpus, query.astype(np.float64))
        scores = centers @ query
        evals = {}
        for strategy, alternative in strategies if ordinal % 2 == 0 else reversed(strategies):
            evals[strategy] = evaluate(query, scores, exact, values, codes, norms, sizes, postings, row_budget, alternative)
        outcomes.append({"holdout": ordinal, "exact_top_10_ids": exact.tolist(), **evals})

    def summary(name):
        rows = [row[name] for row in outcomes]
        result = {key: mean([row[key] for row in rows]) for key in (
            "routing_recall_at_10", "int8_top_10_recall", "int8_window_32_reranked_recall",
        )}
        result.update({f"p95_{key}": percentile([row[key] for row in rows], 0.95) for key in (
            "rows", "probes", "selection_ms", "int8_scoring_ms",
        )})
        return result

    report = {
        "script_sha256": digest(Path(__file__)),
        "source_sha256": {p.name: digest(p) for p in (corpus_path, dev_path)},
        "platform": platform.platform(), "numpy": np.__version__, "python": sys.version,
        "blas_threads_env": {name: os.environ.get(name) for name in ("OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS")},
        "rows": ROW_COUNT, "dimensions": DIMENSIONS, "training_rows": trained,
        "lists": len(postings), "list_min": int(sizes.min()), "list_max": int(sizes.max()),
        "list_size_cv": float(sizes.std() / sizes.mean()),
        "row_budget": row_budget, "probe_limit": PROBES,
        "development_baseline": fixed_development,
        "development_trials": trials, "selected_penalty": choice["penalty"],
        "holdout_seed": HOLDOUT_SEED, "holdout_sha256": hashlib.sha256(holdout.astype("<f4").tobytes()).hexdigest(),
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "summary": {strategy: summary(strategy) for strategy in ("fixed", "size_aware")},
        "queries": outcomes,
    }
    with arguments.output.open("x") as stream:
        json.dump(report, stream, indent=2)


if __name__ == "__main__":
    main()
