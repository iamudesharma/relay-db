"""Compare bounded checksummed proximity walks with the frozen IVF geometry."""

from argparse import ArgumentParser
from contextlib import ExitStack
import hashlib
import heapq
import json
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

from ivf_navigation_persisted import (
    RECORD, SHORTLIST, directory_size, execute as ivf_execute,
    verify_corruption_rejected, write_index,
)
from ivf_routing_diagnostic import (
    DIMENSIONS, PROBES, ROW_COUNT, coverage, digest, encode, exact_top,
    mean, percentile, route, unit,
)


ROW_LIMIT = 1940
INDEX_LIMIT = 2_586_708
DEGREE = 32
ENTRY_POINTS = 64
ENTRY_TRIALS = (8, 32, 64)
FAISS_EFFORT_TRIALS = (4, 8, 16, 32, 64)
HOLDOUT_SEED = 202612037701
HOLDOUT_QUERIES = 96
GRAPH_MAGIC = b"RDB7PCG1"
GRAPH_HEADER = struct.Struct("<8sIIII32s")
GRAPH_FRAME = np.dtype([
    ("id", "<u4"), ("norm", "<f4"), ("code", "i1", (DIMENSIONS,)),
    ("neighbors", "<u4", (DEGREE,)),
])
HEADER_BYTES = GRAPH_HEADER.size + ENTRY_POINTS * 4
FRAME_BYTES = GRAPH_FRAME.itemsize + 32


def elapsed(start):
    return (perf_counter_ns() - start) / 1e6


def exact_edges(points):
    """Build the small fixture graph from bounded batches of pairwise scores."""
    edges = np.empty((len(points), DEGREE), dtype="<u4")
    for lo in range(0, len(points), 64):
        hi = min(len(points), lo + 64)
        scores = points[lo:hi] @ points.T
        row = np.arange(hi - lo)
        scores[row, np.arange(lo, hi)] = -np.inf
        candidates = np.argpartition(scores, -DEGREE, axis=1)[:, -DEGREE:]
        ranked = np.lexsort((candidates, -scores[row[:, None], candidates]), axis=1)
        edges[lo:hi] = candidates[row[:, None], ranked]
    return edges


def source_digest(corpus):
    return hashlib.sha256(memoryview(corpus)).digest()


def write_graph(path, corpus, codes, norms, edges, entries):
    started = perf_counter_ns()
    bound_source = source_digest(corpus)
    header = GRAPH_HEADER.pack(
        GRAPH_MAGIC, DIMENSIONS, len(corpus), DEGREE, len(entries), bound_source,
    ) + np.asarray(entries, dtype="<u4").tobytes()
    frames = np.empty(64, dtype=GRAPH_FRAME)
    with path.open("xb") as stream:
        stream.write(header)
        for lo in range(0, len(corpus), len(frames)):
            hi = min(len(corpus), lo + len(frames))
            chunk = frames[:hi - lo]
            chunk["id"] = np.arange(lo, hi)
            chunk["norm"] = norms[lo:hi]
            chunk["code"] = codes[lo:hi]
            chunk["neighbors"] = edges[lo:hi]
            for frame in chunk:
                body = frame.tobytes()
                stream.write(body + hashlib.sha256(body).digest())
        stream.flush()
        os.fsync(stream.fileno())
    size = HEADER_BYTES + len(corpus) * FRAME_BYTES
    if path.stat().st_size != size or len(header) != HEADER_BYTES:
        raise ValueError("unexpected graph artifact size")
    return {
        "artifact_size_bytes": size,
        "artifact_sha256": digest(path),
        "header_sha256": hashlib.sha256(header).hexdigest(),
        "source_sha256": bound_source.hex(),
        "persist_and_sync_ms": elapsed(started),
    }


def read_header(stream, header_sha, source_sha):
    header = os.pread(stream.fileno(), HEADER_BYTES, 0)
    if len(header) != HEADER_BYTES or hashlib.sha256(header).hexdigest() != header_sha:
        raise ValueError("graph header checksum or length mismatch")
    magic, dimensions, rows, degree, count, source = GRAPH_HEADER.unpack_from(header)
    if (magic, dimensions, degree, count) != (GRAPH_MAGIC, DIMENSIONS, DEGREE, ENTRY_POINTS):
        raise ValueError("unexpected graph header layout")
    if source.hex() != source_sha:
        raise ValueError("graph source snapshot changed")
    if os.fstat(stream.fileno()).st_size != HEADER_BYTES + rows * FRAME_BYTES:
        raise ValueError("graph file length mismatch")
    entries = np.frombuffer(header, dtype="<u4", offset=GRAPH_HEADER.size)
    if len(set(entries)) != count or np.any(entries >= rows):
        raise ValueError("invalid graph entry points")
    return rows, entries


def read_frame(stream, node, rows):
    if not 0 <= node < rows:
        raise ValueError("graph edge outside source range")
    data = os.pread(stream.fileno(), FRAME_BYTES, HEADER_BYTES + node * FRAME_BYTES)
    body, seal = data[:-32], data[-32:]
    if len(data) != FRAME_BYTES or hashlib.sha256(body).digest() != seal:
        raise ValueError("graph frame checksum or length mismatch")
    entry = np.frombuffer(body, dtype=GRAPH_FRAME)[0]
    if (entry["id"] != node or not np.isfinite(entry["norm"]) or entry["norm"] <= 0
            or np.any(entry["neighbors"] >= rows)):
        raise ValueError("graph frame has invalid index coordinates")
    return entry


def graph_query(stream, descriptor, query, truth, corpus, entries_used):
    started = perf_counter_ns()
    rows, entries = read_header(stream, descriptor["header_sha256"], descriptor["source_sha256"])
    row_limit = min(ROW_LIMIT, (INDEX_LIMIT - HEADER_BYTES) // FRAME_BYTES)
    frontier, visited, reached = [], set(), {}

    def load(ids):
        nodes = []
        for raw in ids:
            if len(visited) == row_limit:
                break
            node = int(raw)
            if node not in visited:
                visited.add(node)
                nodes.append(read_frame(stream, node, rows))
        if nodes:
            block = np.asarray(nodes, dtype=GRAPH_FRAME)
            scores = (block["code"].astype(np.float32) @ query) / block["norm"]
            for entry, score in zip(block, scores, strict=True):
                node = int(entry["id"])
                reached[node] = entry["neighbors"].copy()
                heapq.heappush(frontier, (-float(score), node))

    load(entries[:entries_used])
    ordered = []
    expansions = 0
    while frontier and expansions < PROBES and len(visited) < row_limit:
        score, node = heapq.heappop(frontier)
        ordered.append((score, node))
        load(reached[node])
        expansions += 1
    # Keep the best score over all evaluated candidates, even if an expansion
    # stopped at its limit before those candidates could be walked.
    shortlist = [node for _, node in heapq.nsmallest(SHORTLIST, ordered + frontier)]
    rerank_started = perf_counter_ns()
    selected = rerank(corpus, shortlist, query)
    rerank_ms = elapsed(rerank_started)
    total_ms = elapsed(started)
    logical_bytes = HEADER_BYTES + len(visited) * FRAME_BYTES
    if (len(visited) > ROW_LIMIT or logical_bytes > INDEX_LIMIT
            or len(shortlist) > SHORTLIST or len(set(selected)) != 10):
        raise ValueError("graph query exceeded its budget or lost result identity")
    return {
        "routing_recall_at_10": coverage(truth, np.array(sorted(visited))),
        "int8_recall_at_10": coverage(truth, np.array(shortlist[:10])),
        "reranked_recall_at_10": coverage(truth, selected),
        "candidate_rows": len(visited),
        "index_bytes_read": logical_bytes,
        "authority_payload_bytes": len(shortlist) * DIMENSIONS * 4,
        "expansions": expansions,
        "result_ids": selected.tolist(),
        "total_ms": total_ms,
        "rerank_ms": rerank_ms,
    }


def rerank(corpus, shortlist, query):
    records = corpus[shortlist].astype(np.float64)
    scores = (records @ query.astype(np.float64)) / np.linalg.norm(records, axis=1)
    selected = np.lexsort((shortlist, -scores))[:10]
    return np.asarray(shortlist)[selected]


def open_graph(path, descriptor, corpus):
    if digest(path) != descriptor["artifact_sha256"]:
        raise ValueError("graph artifact checksum mismatch")
    stream = path.open("rb")
    try:
        read_header(stream, descriptor["header_sha256"], source_digest(corpus).hex())
    except BaseException:
        stream.close()
        raise
    return stream


def must_reject(action, expected):
    try:
        action()
    except ValueError as error:
        if expected not in str(error):
            raise
        return True
    raise AssertionError(f"corruption or mutation was accepted: {expected}")


def graph_controls(path, descriptor, corpus, seed):
    with path.open("r+b", buffering=0) as stream:
        offset = HEADER_BYTES + int(seed) * FRAME_BYTES + 8
        original = os.pread(stream.fileno(), 1, offset)
        os.pwrite(stream.fileno(), bytes([original[0] ^ 1]), offset)
        try:
            frame = must_reject(lambda: read_frame(stream, int(seed), len(corpus)), "frame checksum")
            artifact = must_reject(lambda: open_graph(path, descriptor, corpus), "artifact checksum")
        finally:
            os.pwrite(stream.fileno(), original, offset)
    modified = corpus.copy()
    modified[0, 0] += 1.0
    changed = must_reject(lambda: open_graph(path, descriptor, modified), "source snapshot changed")
    with open_graph(path, descriptor, corpus) as stream:
        read_frame(stream, int(seed), len(corpus))
    return {"corrupt_frame_rejected": frame, "corrupt_reopen_rejected": artifact,
            "changed_source_rejected": changed, "recovery_reopened": True}


def resident_hnsw(faiss, points, path):
    faiss.omp_set_num_threads(1)
    started = perf_counter_ns()
    index = faiss.IndexHNSWFlat(DIMENSIONS, 16, faiss.METRIC_INNER_PRODUCT)
    index.hnsw.efConstruction = 64
    index.add(points)
    build_ms = elapsed(started)
    started = perf_counter_ns()
    faiss.write_index(index, str(path))
    with path.open("r+b") as stream:
        os.fsync(stream.fileno())
    opened = faiss.read_index(str(path))
    return opened, {
        "version": faiss.__version__, "build_ms": build_ms, "persist_and_reopen_ms": elapsed(started),
        "artifact_size_bytes": path.stat().st_size, "artifact_sha256": digest(path),
        "floats_payload_bytes": points.nbytes,
    }


def hnsw_query(faiss, index, query, truth, corpus, effort):
    params = faiss.SearchParametersHNSW()
    params.efSearch = effort
    stats = faiss.cvar.hnsw_stats
    stats.reset()
    started = perf_counter_ns()
    _, retrieved = index.search(query.reshape(1, -1), SHORTLIST, params=params)
    shortlist = retrieved[0][retrieved[0] >= 0]
    comparisons = int(stats.ndis)
    logical_lower_bound = comparisons * DIMENSIONS * 4
    selected = rerank(corpus, shortlist, query)
    total_ms = elapsed(started)
    return {
        "reranked_recall_at_10": coverage(truth, selected),
        "result_ids": selected.tolist(),
        "candidate_rows": comparisons,
        "resident_vector_bytes_lower_bound": logical_lower_bound,
        "authority_payload_bytes": len(shortlist) * DIMENSIONS * 4,
        "within_limits": comparisons <= ROW_LIMIT and logical_lower_bound <= INDEX_LIMIT,
        "total_ms": total_ms,
    }


def summarize(values):
    numeric = [key for key, value in values[0].items()
               if isinstance(value, (float, int)) and key != "within_limits"]
    out = {f"p95_{key}": percentile([row[key] for row in values], .95) for key in numeric}
    for key in numeric:
        if key.endswith("_recall_at_10"):
            out[key] = mean([row[key] for row in values])
    out["p50_total_ms"] = percentile([row["total_ms"] for row in values], .50)
    out["p99_total_ms"] = percentile([row["total_ms"] for row in values], .99)
    if "within_limits" in values[0]:
        admitted = [row for row in values if row["within_limits"]]
        out["within_limits"] = len(admitted)
        out["within_limits_recall_at_10"] = mean([
            row["reranked_recall_at_10"] for row in admitted
        ]) if admitted else None
    return out


def smoke():
    points = unit(np.random.default_rng(19).standard_normal((96, DIMENSIONS)).astype("<f4"))
    with tempfile.TemporaryDirectory(prefix="relaydb-i7-ann-smoke-") as root:
        path = Path(root) / "graph"
        codes, norms = encode(points)
        entries = np.arange(ENTRY_POINTS)
        graph = write_graph(path, points, codes, norms, exact_edges(points), entries)
        truth, _ = exact_top(points, points[0].astype(np.float64))
        with open_graph(path, graph, points) as stream:
            result = graph_query(stream, graph, points[0], truth, points, 8)
        assert result["reranked_recall_at_10"] == 1.0
        assert all(graph_controls(path, graph, points, entries[0]).values())
    print("Bounded persisted graph, exact rerank, corruption, source binding and reopen verified.")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path, nargs="?")
    parser.add_argument("output", type=Path, nargs="?")
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        smoke()
        return
    if args.fixture is None or args.output is None:
        parser.error("provide the archived fixture and a new output path")
    try:
        import faiss
    except ImportError:
        faiss = None
    corpus_path = args.fixture / "corpus.f32"
    dev_path = args.fixture / "heldout.f32"
    corpus = np.memmap(corpus_path, dtype="<f4", mode="r", shape=(ROW_COUNT, DIMENSIONS))
    development = unit(np.fromfile(dev_path, dtype="<f4").reshape((-1, DIMENSIONS)))
    if development.shape != (24, DIMENSIONS):
        raise ValueError("expected the archived 24-query development set")
    truths = [exact_top(corpus, query.astype(np.float64))[0] for query in development]
    points = unit(corpus)
    started = perf_counter_ns()
    centers, postings, training_rows = route(points)
    ivf_training_ms = elapsed(started)
    if directory_size(len(centers)) + ROW_LIMIT * RECORD.itemsize != INDEX_LIMIT:
        raise ValueError("fixed IVF budget diverged from the frozen architecture control")
    started = perf_counter_ns()
    adjacency = exact_edges(points)
    graph_build_ms = elapsed(started)
    entries = np.random.default_rng(711).permutation(ROW_COUNT)[:ENTRY_POINTS]
    started = perf_counter_ns()
    codes, norms = encode(corpus)
    ivf_records = np.empty(ROW_COUNT, dtype=RECORD)
    ivf_records["id"], ivf_records["code"], ivf_records["norm"] = np.arange(ROW_COUNT), codes, norms
    encoding_ms = elapsed(started)
    rows = []
    with tempfile.TemporaryDirectory(prefix="relaydb-i7-ann-") as root:
        graph_path, ivf_path, hnsw_path = (Path(root) / name for name in ("graph", "ivf", "hnsw"))
        graph = write_graph(graph_path, corpus, codes, norms, adjacency, entries)
        ivf = write_index(ivf_path, centers, postings, ivf_records)
        hnsw, hmeta = resident_hnsw(faiss, points, hnsw_path) if faiss else (None, None)
        del codes, norms, adjacency, ivf_records, points, centers, postings
        with ExitStack() as stack:
            started = perf_counter_ns()
            graph_file = stack.enter_context(open_graph(graph_path, graph, corpus))
            graph["validated_reopen_ms"] = elapsed(started)
            ivf_file = stack.enter_context(ivf_path.open("rb"))
            dev_graph = {size: summarize([
                graph_query(graph_file, graph, query, truth, corpus, size)
                for query, truth in zip(development, truths, strict=True)
            ]) for size in ENTRY_TRIALS}
            chosen = max(dev_graph, key=lambda k: (dev_graph[k]["reranked_recall_at_10"], -k))
            dev_hnsw = {ef: summarize([
                hnsw_query(faiss, hnsw, query, truth, corpus, ef)
                for query, truth in zip(development, truths, strict=True)
            ]) for ef in FAISS_EFFORT_TRIALS} if hnsw else {}
            selected_ef = max(dev_hnsw, key=lambda k: (
                dev_hnsw[k]["within_limits"], dev_hnsw[k]["reranked_recall_at_10"], -k,
            )) if hnsw else None

            # Freeze the development choices before constructing any holdout query.
            holdout = unit(np.random.default_rng(HOLDOUT_SEED)
                           .standard_normal((HOLDOUT_QUERIES, DIMENSIONS)).astype("<f4"))
            for position, query in enumerate(holdout):
                started = perf_counter_ns()
                truth, _ = exact_top(corpus, query.astype(np.float64))
                exact_ms = elapsed(started)
                query_arms = {
                    "fixed_ivf": lambda: ivf_execute(ivf_file, ivf, query, truth, corpus, ROW_LIMIT, INDEX_LIMIT),
                    "disk_graph": lambda: graph_query(graph_file, graph, query, truth, corpus, chosen),
                }
                if hnsw:
                    query_arms["resident_hnsw"] = lambda: hnsw_query(
                        faiss, hnsw, query, truth, corpus, selected_ef,
                    )
                names = list(query_arms)
                rotation = position % len(names)
                readings = {name: query_arms[name]() for name in names[rotation:] + names[:rotation]}
                rows.append({"ordinal": position, "exact_top_10_ids": truth.tolist(),
                             "exact": {"total_ms": exact_ms, "candidate_rows": len(corpus),
                                       "authority_payload_bytes": corpus.nbytes, "reranked_recall_at_10": 1.0},
                             **readings})
        controls = graph_controls(graph_path, graph, corpus, entries[0])
        controls["corrupt_ivf_posting_rejected"] = verify_corruption_rejected(ivf_path, ivf)
    source_files = [Path(__file__), Path(__file__).with_name("ivf_navigation_persisted.py"),
                    Path(__file__).with_name("ivf_routing_diagnostic.py"), corpus_path, dev_path]
    report = {
        "git_base": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "source_sha256": {path.name: digest(path) for path in source_files},
        "python": sys.version, "numpy": np.__version__, "platform": platform.platform(),
        "python_executable_sha256": digest(Path(sys.executable)),
        "blas_threads_env": {key: os.environ.get(key) for key in ("OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS")},
        "limits": {"candidate_rows": ROW_LIMIT, "index_bytes": INDEX_LIMIT,
                   "probes_or_graph_expansions": PROBES, "authority_candidates": SHORTLIST},
        "holdout": {"seed": HOLDOUT_SEED, "queries": len(holdout), "sha256": source_digest(holdout).hex()},
        "development": {"graph_seed_trials": dev_graph, "graph_seeds": chosen,
                        "hnsw_effort_trials": dev_hnsw, "hnsw_effort": selected_ef},
        "build": {"graph": graph, "fixed_ivf": ivf[2], "resident_hnsw": hmeta,
                  "ivf_center_fit_ms": ivf_training_ms, "ivf_training_rows": training_rows,
                  "graph_adjacency_fit_ms": graph_build_ms, "shared_int8_encoding_ms": encoding_ms,
                  "graph_frame_bytes": FRAME_BYTES, "graph_neighborhood_degree": DEGREE},
        "controls": controls,
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                          * (1 if sys.platform == "darwin" else 1024),
        "summary": {name: summarize([row[name] for row in rows])
                    for name in ("exact", "fixed_ivf", "disk_graph")
                    + (("resident_hnsw",) if hnsw else ())},
        "queries": rows,
    }
    with args.output.open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
