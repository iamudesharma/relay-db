"""Compare a resident Float32 IVF reference on the frozen uniform vector fixture."""

import argparse
from hashlib import file_digest, sha256
import json
import math
from pathlib import Path
import platform
import resource
import time

import faiss
import numpy as np


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def nearest_rank(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def read_fixture(fixture, relay_capture):
    metadata = json.loads((fixture / "fixture.json").read_text())
    corpus_path = fixture / "corpus.f32"
    query_path = fixture / "heldout.f32"
    rows = [json.loads(line) for line in relay_capture.read_text().splitlines()]
    reference = next(row for row in rows if row["event"] == "reference")
    count, dimensions = reference["rows"], reference["dimensions"]
    corpus = np.memmap(corpus_path, dtype="<f4", mode="r", shape=(count, dimensions))
    queries = np.fromfile(query_path, dtype="<f4").reshape(reference["queries"], dimensions)
    assigned = {}
    for row in rows:
        if row["event"] != "query" or row.get("codec") != "disk_ivf_int8" or "error" in row:
            continue
        detail = row["plan_details"]["disk"]
        assigned[row["disk_probes"], row["query"]] = detail
    assert len({entry["lists_total"] for entry in assigned.values()}) == 1
    return metadata, corpus_path, query_path, corpus, queries, reference, assigned


def evaluate(fixture, relay_capture, output):
    faiss.omp_set_num_threads(1)
    metadata, corpus_path, query_path, corpus, queries, reference, assigned = read_fixture(
        fixture, relay_capture
    )
    count, dimensions = corpus.shape
    assert all(((p, i) in assigned for p, _ in assigned for i in range(len(queries))))
    probes = sorted({p for p, _ in assigned})
    nlist = next(iter(assigned.values()))["lists_total"]
    sample_count = min(count, 8192, (16 << 20) // (dimensions * 4))
    sample = sorted(
        range(count), key=lambda i: (int.from_bytes(sha256(f"v{i:07}".encode()).digest()[:8], "little"), i)
    )[:sample_count]

    with output.open("x", buffering=1) as stream:
        def emit(**row):
            print(json.dumps(row, sort_keys=True), file=stream)

        emit(event="configuration", versions={"faiss": faiss.__version__, "numpy": np.__version__},
             platform=platform.platform(), count=count, dimensions=dimensions, lists=nlist,
             train_size=sample_count, train_rounds=4, omp_threads=1, fixture=metadata,
             corpus_sha256=digest(corpus_path), queries_sha256=digest(query_path),
             relay_capture_sha256=digest(relay_capture), driver_sha256=digest(Path(__file__)))
        index = faiss.IndexIVFFlat(faiss.IndexFlatIP(dimensions), dimensions, nlist, faiss.METRIC_INNER_PRODUCT)
        index.cp.spherical = True
        index.cp.niter = 4
        index.cp.min_points_per_centroid = 1
        started = time.perf_counter()
        index.train(np.asarray(corpus[sample], dtype=np.float32))
        trained = time.perf_counter()
        index.add(corpus)
        built = time.perf_counter()
        sizes = [index.invlists.list_size(i) for i in range(nlist)]
        emit(event="build", train_s=trained-started, add_s=built-trained, min_list=min(sizes),
             median_list=nearest_rank(sizes, .5), max_list=max(sizes),
             posting_bytes=index.ntotal*(index.code_size+8), centroid_bytes=nlist*dimensions*4)

        for bounded in (False, True):
            observed = {p: [] for p in probes}
            for i, query in enumerate(queries):
                rotated = probes[i % len(probes):]+probes[:i % len(probes)]
                for p in rotated:
                    limit = assigned[p, i]["rows_scanned"] if bounded else 0
                    params = faiss.SearchParametersIVF(nprobe=p, max_codes=limit)
                    faiss.cvar.indexIVF_stats.reset()
                    started = time.perf_counter_ns()
                    _, labels = index.search(query.reshape(1, -1), 10, params=params)
                    latency = (time.perf_counter_ns()-started)/1e6
                    scanned = faiss.cvar.indexIVF_stats.ndis
                    ids = [f"v{label:07}" for label in labels[0] if label >= 0]
                    recall = len(set(ids).intersection(reference["ids"][i]))/10
                    emit(event="query", i=i, probes=p, row_budget=limit, scanned=scanned,
                         bounded=bounded, ms=latency, recall=recall, ids=ids)
                    observed[p].append((recall, latency, scanned))
            for p, rows in observed.items():
                recall, latency, scans = zip(*rows)
                emit(event="summary", bounded=bounded, probes=p, queries=len(rows),
                     recall=sum(recall)/len(recall), min_recall=min(recall),
                     p50_ms=nearest_rank(latency, .5), p95_ms=nearest_rank(latency, .95),
                     p99_ms=nearest_rank(latency, .99), p95_rows=nearest_rank(scans, .95))
        emit(event="process", max_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("relay_capture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    evaluate(args.fixture, args.relay_capture, args.output)
