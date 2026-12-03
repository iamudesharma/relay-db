"""Compare two bounded IVF posting assignments with reopened Int8 artifacts."""

from argparse import ArgumentParser
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import struct
import subprocess
import sys
import tempfile
from time import perf_counter_ns

import numpy as np

from ivf_routing_diagnostic import (
    DIMENSIONS,
    PROBES,
    ROW_COUNT,
    coverage,
    digest,
    encode,
    exact_top,
    mean,
    percentile,
    route,
    unit,
)


HOLDOUT_SEED = 202612027684
HOLDOUT_QUERIES = 96
MINIMUM_GAINS = (0.0, 0.01, 0.025, 0.05)
OVERLAP_FRACTIONS = (0.05, 0.10, 0.20, 0.30)
SHORTLIST = 32
MAGIC = b"RDB6ANN1"
HEADER = struct.Struct("<8sII")
REGION = struct.Struct("<QI32s")
RECORD = np.dtype([("id", "<u4"), ("norm", "<f4"), ("code", "i1", (DIMENSIONS,))])


def elapsed(start):
    return (perf_counter_ns() - start) / 1e6


def best_other_route(points, centers, primary):
    """Find one alternate without retaining a corpus-by-centroid score matrix."""
    neighbors = np.empty(len(points), dtype=np.intp)
    gain = np.empty(len(points), dtype=np.float32)
    for start in range(0, len(points), 256):
        end = min(start + 256, len(points))
        scores = points[start:end] @ centers.T
        block = np.arange(end - start)
        best_primary = primary[start:end]
        primary_score = scores[block, best_primary].copy()
        scores[block, best_primary] = -np.inf
        best_other = np.argmax(scores, axis=1)
        neighbors[start:end] = best_other
        gain[start:end] = scores[block, best_other] - primary_score
    return neighbors, gain


def assigned_postings(labels, count):
    return [np.flatnonzero(labels == leaf) for leaf in range(count)]


def overlap_postings(primary, alternate, priority, fraction, count):
    selected = priority[:math.floor(len(primary) * fraction)]
    return [
        np.sort(np.concatenate((np.flatnonzero(primary == leaf), selected[alternate[selected] == leaf])))
        for leaf in range(count)
    ]


def directory_size(count):
    return HEADER.size + count * (DIMENSIONS * 4 + REGION.size)


def select(scores, sizes, row_limit, byte_limit, prefix):
    ranked = np.lexsort((np.arange(len(scores)), -scores))
    positions = []
    rows = 0
    for pos in ranked:
        if sizes[pos] == 0:
            continue
        next_rows = rows + sizes[pos]
        if next_rows > row_limit or prefix + next_rows * RECORD.itemsize > byte_limit:
            break
        positions.append(pos)
        rows = next_rows
        if len(positions) == PROBES:
            break
    return positions


def development_control(queries, exact, centers, postings, row_limit, byte_limit):
    prefix = directory_size(len(centers))
    sizes = np.array([len(posting) for posting in postings])
    recall, visited = [], []
    for query, truth in zip(queries, exact, strict=True):
        chosen = select(centers @ query, sizes, row_limit, byte_limit, prefix)
        ids = np.concatenate([postings[i] for i in chosen])
        recall.append(coverage(truth, np.unique(ids)))
        visited.append(len(ids))
    return {
        "routing_recall_at_10": mean(recall),
        "p95_candidate_rows": percentile(visited, 0.95),
        "postings": int(sizes.sum()),
    }


def write_index(path, centers, postings, records):
    started = perf_counter_ns()
    regions = []
    with path.open("xb") as stream:
        stream.seek(directory_size(len(centers)))
        for posting in postings:
            data = records[posting].tobytes()
            regions.append(REGION.pack(stream.tell(), len(posting), hashlib.sha256(data).digest()))
            stream.write(data)
        stream.seek(0)
        prefix = HEADER.pack(MAGIC, DIMENSIONS, len(centers))
        prefix += centers.astype("<f4").tobytes() + b"".join(regions)
        stream.write(prefix)
        stream.flush()
        os.fsync(stream.fileno())
    built_ms = elapsed(started)
    sizes = np.array([len(posting) for posting in postings])
    expected = len(prefix) + int(sizes.sum()) * RECORD.itemsize
    if path.stat().st_size != expected:
        raise ValueError("unexpected persisted posting artifact size")
    metadata = {
        "persist_and_sync_ms": built_ms,
        "artifact_size_bytes": expected,
        "artifact_sha256": digest(path),
        "posting_rows": int(sizes.sum()),
        "min_nonempty_posting": int(sizes[sizes > 0].min()),
        "max_posting": int(sizes.max()),
    }
    return len(prefix), hashlib.sha256(prefix).digest(), metadata


def checked_read(stream, offset, length, checksum):
    data = os.pread(stream.fileno(), length, offset)
    if len(data) != length or hashlib.sha256(data).digest() != checksum:
        raise ValueError("persisted posting checksum or length mismatch")
    return data


def read_directory(stream, length, digest_expected):
    prefix = checked_read(stream, 0, length, digest_expected)
    magic, dimensions, count = HEADER.unpack_from(prefix)
    if magic != MAGIC or dimensions != DIMENSIONS or length != directory_size(count):
        raise ValueError("unexpected persisted posting format")
    centers = np.frombuffer(
        prefix, count=count * dimensions, offset=HEADER.size, dtype="<f4"
    ).reshape(count, dimensions)
    start = HEADER.size + count * dimensions * 4
    directory = list(REGION.iter_unpack(prefix[start:]))
    return centers, directory


def execute(stream, descriptor, query, truth, authority, row_limit, byte_limit):
    started = perf_counter_ns()
    prefix_length, prefix_digest, _ = descriptor
    centers, directory = read_directory(stream, prefix_length, prefix_digest)
    directory_ms = elapsed(started)
    stage = perf_counter_ns()
    sizes = np.array([entry[1] for entry in directory])
    chosen = select(centers @ query, sizes, row_limit, byte_limit, prefix_length)
    route_ms = elapsed(stage)
    stage = perf_counter_ns()
    blocks = []
    total_bytes = prefix_length
    for i in chosen:
        offset, count, checksum = directory[i]
        length = count * RECORD.itemsize
        blocks.append(np.frombuffer(checked_read(stream, offset, length, checksum), dtype=RECORD))
        total_bytes += length
    candidate_read_and_verify_ms = elapsed(stage)
    stage = perf_counter_ns()
    candidates = np.concatenate(blocks)
    ids = candidates["id"]
    # A repeated posting consumes scan and score work. Deduplication precedes the
    # shortlist cutoff, so it cannot suppress a different ID within the top K.
    scores = (candidates["code"].astype(np.float32) @ query) / candidates["norm"]
    ranked = np.lexsort((ids, -scores))
    seen, shortlist = set(), []
    for index in ranked:
        identity = int(ids[index])
        if identity not in seen:
            seen.add(identity)
            shortlist.append(identity)
            if len(shortlist) == SHORTLIST:
                break
    int8_ms = elapsed(stage)
    stage = perf_counter_ns()
    exact_candidates = authority[shortlist].astype(np.float64)
    exact_scores = (exact_candidates @ query.astype(np.float64)) / np.linalg.norm(exact_candidates, axis=1)
    selected = np.lexsort((shortlist, -exact_scores))[:10]
    results = np.asarray(shortlist)[selected]
    rerank_ms = elapsed(stage)
    total_ms = elapsed(started)
    unique = np.unique(ids)
    if len(ids) > row_limit or total_bytes > byte_limit or len(chosen) > PROBES:
        raise ValueError("posting execution exceeded its configured budget")
    if len(results) != 10 or len(set(results)) != 10:
        raise ValueError("expected ten unique result IDs")
    routed_recall = coverage(truth, unique)
    reranked_recall = coverage(truth, results)
    if reranked_recall > routed_recall or len(shortlist) > SHORTLIST:
        raise ValueError("reranking exceeded the routed candidate set")
    return {
        "routing_recall_at_10": routed_recall,
        "int8_recall_at_10": coverage(truth, np.asarray(shortlist[:10])),
        "reranked_recall_at_10": reranked_recall,
        "result_ids": results.tolist(),
        "index_bytes_read": total_bytes,
        "authority_payload_bytes": len(shortlist) * DIMENSIONS * 4,
        "candidate_rows": len(ids),
        "unique_candidates": len(unique),
        "probes": len(chosen),
        "directory_ms": directory_ms,
        "routing_ms": route_ms,
        "candidate_read_and_verify_ms": candidate_read_and_verify_ms,
        "int8_ms": int8_ms,
        "rerank_ms": rerank_ms,
        "total_ms": total_ms,
    }


def verify_corruption_rejected(path, descriptor):
    length, checksum, _ = descriptor
    with path.open("r+b", buffering=0) as stream:
        _, directory = read_directory(stream, length, checksum)
        offset, rows, expected = next(entry for entry in directory if entry[1])
        stream.seek(offset)
        original = stream.read(1)
        stream.seek(offset)
        stream.write(bytes([original[0] ^ 1]))
        try:
            checked_read(stream, offset, rows * RECORD.itemsize, expected)
        except ValueError:
            pass
        else:
            raise ValueError("corrupt posting was accepted")
        finally:
            stream.seek(offset)
            stream.write(original)
    if digest(path) != descriptor[2]["artifact_sha256"]:
        raise ValueError("corruption exercise did not restore the original artifact")
    return True


def summarize(observations, name):
    values = [row[name] for row in observations]
    summary = {key: mean([row[key] for row in values]) for key in (
        "routing_recall_at_10", "int8_recall_at_10", "reranked_recall_at_10",
    )}
    for key in (
        "candidate_rows", "unique_candidates", "index_bytes_read", "authority_payload_bytes",
        "probes", "directory_ms", "routing_ms", "candidate_read_and_verify_ms", "int8_ms",
        "rerank_ms", "total_ms",
    ):
        summary[f"p95_{key}"] = percentile([row[key] for row in values], 0.95)
    for label, fraction in (("p50", 0.50), ("p99", 0.99)):
        summary[f"{label}_total_ms"] = percentile([row["total_ms"] for row in values], fraction)
    differences = [row[name]["reranked_recall_at_10"] - row["fixed"]["reranked_recall_at_10"]
                   for row in observations]
    summary["paired_wins_ties_losses"] = [
        sum(value > 0 for value in differences),
        sum(value == 0 for value in differences),
        sum(value < 0 for value in differences),
    ]
    return summary


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    corpus_path = args.fixture / "corpus.f32"
    dev_path = args.fixture / "heldout.f32"
    corpus = np.memmap(corpus_path, dtype="<f4", mode="r", shape=(ROW_COUNT, DIMENSIONS))
    development = unit(np.fromfile(dev_path, dtype="<f4").reshape((-1, DIMENSIONS)))
    if development.shape != (24, DIMENSIONS):
        raise ValueError("need the archived 24-query development fixture")
    exact = [exact_top(corpus, query.astype(np.float64))[0] for query in development]
    points = unit(corpus)
    started = perf_counter_ns()
    centers, fixed, training_rows = route(points)
    fit_ms = elapsed(started)
    all_prefix = directory_size(len(centers))
    uncapped = development_control(development, exact, centers, fixed, ROW_COUNT,
                                  all_prefix + ROW_COUNT * RECORD.itemsize)
    budget = uncapped["p95_candidate_rows"]
    byte_limit = all_prefix + budget * RECORD.itemsize
    capped = development_control(development, exact, centers, fixed, budget, byte_limit)
    primary = np.full(ROW_COUNT, -1, dtype=np.intp)
    for leaf, indices in enumerate(fixed):
        primary[indices] = leaf
    if np.any(primary < 0) or sum(map(len, fixed)) != ROW_COUNT:
        raise ValueError("fixed postings must partition the corpus")
    started = perf_counter_ns()
    alternate, gain = best_other_route(points, centers, primary)
    priority = np.lexsort((np.arange(ROW_COUNT), -gain))
    alternate_assignment_ms = elapsed(started)

    def global_map(minimum):
        return assigned_postings(np.where(gain > minimum, alternate, primary), len(centers))

    def overlap_map(fraction):
        return overlap_postings(primary, alternate, priority, fraction, len(centers))

    def choose(values, make):
        trials = [{"setting": value, **development_control(
            development, exact, centers, make(value), budget, byte_limit
        )} for value in values]
        best = max(trials, key=lambda trial: (trial["routing_recall_at_10"], -trial["setting"]))
        stage = perf_counter_ns()
        final = make(best["setting"])
        return final, {"trials": trials, "selected": best, "partition_ms": elapsed(stage)}

    reassigned, global_dev = choose(MINIMUM_GAINS, global_map)
    overlapped, overlap_dev = choose(OVERLAP_FRACTIONS, overlap_map)
    if sum(map(len, reassigned)) != ROW_COUNT or sum(map(len, overlapped)) > ROW_COUNT * 1.30:
        raise ValueError("invalid experimental posting expansion")
    # Selection is frozen before generating the separately seeded holdout.
    holdout = unit(np.random.default_rng(HOLDOUT_SEED)
                   .standard_normal((HOLDOUT_QUERIES, DIMENSIONS)).astype(np.float32))
    started = perf_counter_ns()
    codes, norms = encode(corpus)
    encoded = np.empty(ROW_COUNT, dtype=RECORD)
    encoded["id"] = np.arange(ROW_COUNT)
    encoded["norm"] = norms
    encoded["code"] = codes
    encoding_ms = elapsed(started)
    del codes, norms, points
    strategies = {"fixed": fixed, "global_leaf": reassigned, "bounded_overlap": overlapped}
    observations = []
    with tempfile.TemporaryDirectory(prefix="relaydb-i6-ann-") as temp:
        paths = {name: Path(temp) / (name + ".ivf") for name in strategies}
        indexes = {name: write_index(paths[name], centers, postings, encoded)
                   for name, postings in strategies.items()}
        del encoded
        names = list(strategies)
        with ExitStack() as stack:
            files = {name: stack.enter_context(paths[name].open("rb")) for name in names}
            for ordinal, query in enumerate(holdout):
                truth, _ = exact_top(corpus, query.astype(np.float64))
                arms = names[ordinal % len(names):] + names[:ordinal % len(names)]
                readings = {name: execute(files[name], indexes[name], query, truth, corpus, budget, byte_limit)
                            for name in arms}
                observations.append({"ordinal": ordinal, "exact_top_10_ids": truth.tolist(), **readings})
        integrity = {name: verify_corruption_rejected(paths[name], indexes[name]) for name in names}
    report = {
        "git_base": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "source_sha256": {path.name: digest(path) for path in (
            Path(__file__), Path(__file__).with_name("ivf_routing_diagnostic.py"), corpus_path, dev_path,
        )},
        "python": sys.version,
        "python_executable_sha256": digest(Path(sys.executable)),
        "numpy": np.__version__,
        "platform": platform.platform(),
        "blas_threads_env": {name: os.environ.get(name) for name in (
            "OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
        )},
        "fitness": {"training_rows": training_rows, "centers": len(centers), "fit_ms": fit_ms,
                    "alternate_assignment_ms": alternate_assignment_ms, "int8_encoding_ms": encoding_ms},
        "limits": {"rows": budget, "index_bytes": byte_limit, "probes": PROBES,
                   "authority_candidates": SHORTLIST, "bytes_per_posting_row": RECORD.itemsize,
                   "directory_bytes": all_prefix},
        "development": {"uncapped_fixed": uncapped, "capped_fixed": capped,
                        "global_leaf": global_dev, "bounded_overlap": overlap_dev},
        "holdout": {"seed": HOLDOUT_SEED, "count": HOLDOUT_QUERIES,
                    "sha256": hashlib.sha256(holdout.astype("<f4").tobytes()).hexdigest()},
        "builds": {name: indexes[name][2] for name in strategies},
        "corrupt_posting_rejected": integrity,
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "summary": {name: summarize(observations, name) for name in strategies},
        "queries": observations,
    }
    with args.output.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
