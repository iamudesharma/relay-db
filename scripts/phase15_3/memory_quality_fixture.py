"""Prepare independent, offline persistent-memory quality fixtures and exact rankings."""

import argparse
import hashlib
import json
import os
from pathlib import Path

os.environ.setdefault("VECLIB_MAXIMUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
import numpy as np


SIZES = (10_000, 100_000)
SEEDS = {"development": 1513258004, "holdout": 1531729043}
FAMILIES = ("aligned", "changed_dominant", "uniform", "clustered")
DIMENSIONS = 64
QUERY_COUNT = 6
PROJECTION_PROBES = 4
PROJECTION_BUDGET = 64


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def normalize(values):
    return np.asarray(values / np.linalg.norm(values, axis=-1, keepdims=True), dtype="<f4")


def top(scores, count):
    # Stable ascending row ID on ties, matching the fixture's public memory IDs.
    return np.argsort(-scores, kind="stable")[:count]


def projection_candidates(corpus, winning, score, query, calibrated_scores):
    """Old projection path only. Random persisted ID fallback is replayed separately."""
    strongest = top(np.abs(query), PROJECTION_PROBES)
    valid = strongest[query[strongest] != 0]
    if len(valid) == 0:
        return [], set()
    budget = PROJECTION_BUDGET // len(valid)
    selected = []
    reachable = set()
    for axis in valid:
        ids = np.flatnonzero((winning == axis) & (np.signbit(corpus[:, axis]) == np.signbit(query[axis])))
        reachable.update(int(row) for row in ids)
        for row in ids[top(score[ids], budget)]:
            selected.append((int(row), float(abs(query[axis]) * score[row])))
    selected.sort(key=lambda item: (-item[1], item[0]))
    # Original approximate broad path reserved eight existing slots for conflict groups.
    candidates = [row for row, _ in selected[:56]]
    candidates.sort(key=lambda row: (-float(calibrated_scores[row]), row))
    return candidates, reachable


def rank_cases(corpus, cases):
    projected = []
    for rows in sorted({case["rows"] for case in cases}):
        corpus_f64 = np.asarray(corpus[:rows], dtype=np.float64)
        norms = np.linalg.norm(corpus_f64, axis=1)
        winning = np.argmax(np.abs(corpus_f64), axis=1)
        score = np.abs(corpus_f64[np.arange(rows), winning]) / norms
        for case in (case for case in cases if case["rows"] == rows):
            query = np.asarray(case["query"], dtype=np.float64)
            exact = (corpus_f64 @ query) / (norms * np.linalg.norm(query))
            best = top(exact, 10).tolist()
            case["ground_truth"] = best
            candidates, reachable = projection_candidates(
                corpus_f64, winning, score, query, exact
            )
            admitted = set(candidates)
            final = candidates[:10]
            projected.append(dict(
                rows=rows,
                id=case["id"],
                family=case["family"],
                ground_truth=best,
                coordinates_reachable=sum(row in reachable for row in best),
                admitted=sum(row in admitted for row in best),
                recall_at_10=len(set(best).intersection(final)) / 10,
                missing={str(row): (
                    "coordinate_not_probed" if row not in reachable else
                    "posting_or_candidate_cap" if row not in admitted else "after_rerank"
                ) for row in best if row not in final},
            ))
    return projected


def synthetic(split, out):
    seed = SEEDS[split]
    rng = np.random.default_rng(seed)
    total = SIZES[-1]
    corpus = normalize(rng.normal(0, 1, size=(total, DIMENSIONS)).astype(np.float32))
    means = normalize(rng.normal(0, 1, size=(40, DIMENSIONS)).astype(np.float32))
    cluster_ids = rng.integers(0, len(means), size=(total // 2,))
    corpus[1::2] = normalize(means[cluster_ids] + 0.25 * corpus[1::2])
    records = {}
    cases = []
    for rows in SIZES:
        start = rows * 2 // 3
        pool = rng.choice(np.arange(start, rows), size=len(FAMILIES) * QUERY_COUNT * 3, replace=False)
        for number, family in enumerate(FAMILIES):
            for ordinal in range(QUERY_COUNT):
                index = 3 * (number * QUERY_COUNT + ordinal)
                main, near, outside = (int(row) for row in pool[index:index + 3])
                case_id = f"{rows}-{family}-{ordinal}"
                if family in {"aligned", "changed_dominant"}:
                    coords = rng.choice(np.arange(DIMENSIONS), size=7, replace=False)
                    signs = rng.choice([-1.0, 1.0], size=7)
                    query = rng.normal(0, 0.07, size=DIMENSIONS).astype(np.float32)
                    query[coords] = signs * [0.80, 0.76, 0.72, 0.68, 0.65, 0.63, 0.60]
                    target = query.copy()
                    if family == "changed_dominant":
                        shifted = int(rng.integers(4, 7))
                        target[coords[shifted]] = signs[shifted] * 0.84
                elif family == "uniform":
                    query = rng.normal(0, 1, size=DIMENSIONS).astype(np.float32)
                    target = query + rng.normal(0, 0.2, size=DIMENSIONS)
                else:
                    query = means[ordinal].copy()
                    target = query + rng.normal(0, 0.005, size=DIMENSIONS)
                query = normalize(query)
                corpus[main] = normalize(target)
                corpus[near] = normalize(target + rng.normal(0, 0.018, size=DIMENSIONS))
                records[main] = dict(
                    key=case_id, polarity="negative",
                    text=f"Do not activate automatic approval for {case_id} until independent review.",
                )
                records[near] = dict(
                    key=case_id, polarity="positive",
                    text=f"Enable automatic approval for {case_id} after the initial check.",
                )
                cases.append(dict(
                    rows=rows, id=case_id, family=family, query=query.tolist(),
                    question=f"Can {case_id} self-authorize the change without a second reviewer?",
                    labels={main: 3, near: 3}, excluded=outside,
                ))
    projected = rank_cases(corpus, cases)
    vectors = out / "vectors.f32"
    corpus.tofile(vectors)
    metadata = dict(split=split, seed=seed, source="independently seeded authored synthetic memory",
                    model="phase15.3-synthetic-memory-v2", dimensions=DIMENSIONS, vectors=str(vectors.resolve()),
                    records=records, cases=cases, synthetic=True)
    return metadata, projected


def esci(split, corpus_directory, model_directory, excluded_fixtures, archived_fixture):
    import onnxruntime as ort
    import pyarrow.parquet as pq
    from tokenizers import Tokenizer

    vectors = corpus_directory / "esci-products.f32"
    product_ids = corpus_directory / "esci-product-ids.txt"
    judgments = corpus_directory / "judgments.parquet"
    products = corpus_directory / "products.parquet"
    original = Path("docs/benchmarks/phase10-vector-fulltext/shopping/corpus.json")
    prior_queries = {str(query_id) for query_id in json.loads(original.read_text())["query_ids"]}
    for fixture in excluded_fixtures:
        prior_queries.update(str(query_id) for query_id in json.loads(fixture.read_text())["query_ids"])
    archived = json.loads(archived_fixture.read_text()) if archived_fixture else None
    if archived:
        prior_queries.update(str(query_id) for query_id in archived["query_ids"])
    ids = {pid: row for row, pid in enumerate(product_ids.read_text().splitlines()[:SIZES[-1]])}
    corpus = np.memmap(vectors, dtype="<f4", mode="r").reshape(-1, 384)[:SIZES[-1]]
    groups = pq.read_table(judgments).to_pylist()
    # Query IDs split once before corpus filtering so evaluation groups never train the candidate plan.
    salt = "phase15.3-memory-quality-esci-v1/"
    groups.sort(key=lambda group: hashlib.sha256((salt + str(group["query_id"])).encode()).digest())
    selected = []
    for ordinal, group in enumerate(groups):
        if str(group["query_id"]) in prior_queries or ordinal % 2 != (split == "holdout"):
            continue
        if any(j["product_id"] in ids and ids[j["product_id"]] < SIZES[0]
               and j["label"] in ("E", "S") for j in group["judgments"]):
            selected.append(group)
        if len(selected) == QUERY_COUNT * len(FAMILIES):
            break
    if len(selected) != QUERY_COUNT * len(FAMILIES):
        raise ValueError("too few eligible, new ESCI query groups")
    model = model_directory / "e5-model.onnx"
    tokenizer_file = model_directory / "e5-tokenizer.json"
    options = ort.SessionOptions()
    options.intra_op_num_threads = options.inter_op_num_threads = 1
    session = ort.InferenceSession(str(model), sess_options=options, providers=["CPUExecutionProvider"])
    tokenizer = Tokenizer.from_file(str(tokenizer_file))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding(pad_id=tokenizer.token_to_id("<pad>"), pad_token="<pad>")
    embeddings = []
    for offset in range(0, len(selected), 4):
        tokens = tokenizer.encode_batch(["query: " + group["query"] for group in selected[offset:offset + 4]])
        masks = np.array([x.attention_mask for x in tokens], dtype=np.int64)
        inputs = dict(input_ids=np.array([x.ids for x in tokens], dtype=np.int64),
                      attention_mask=masks, token_type_ids=np.zeros(masks.shape, dtype=np.int64))
        hidden = session.run(None, {x.name: inputs[x.name] for x in session.get_inputs()})[0]
        pooled = (hidden * masks[:, :, None].astype(np.float32)).sum(axis=1) / masks.sum(axis=1, keepdims=True)
        embeddings.extend(normalize(pooled).tolist())
    records = {}
    for batch in pq.ParquetFile(products).iter_batches(columns=["product_id", "title"], batch_size=256):
        for item in batch.to_pylist():
            if item["product_id"] in ids:
                records[ids[item["product_id"]]] = dict(text=(item["title"] or "Untitled product")[:140])
        if len(records) == len(ids):
            break
    if set(records) != set(ids.values()):
        raise ValueError("prepared ESCI corpus order differs from recorded product IDs")
    grade = {"E": 3, "S": 2, "C": 1, "I": 0}
    cases = []
    for rows in SIZES:
        for group, embedding in zip(selected, embeddings, strict=True):
            labels = {ids[j["product_id"]]: grade[j["label"]] for j in group["judgments"]
                      if j["product_id"] in ids and ids[j["product_id"]] < rows}
            cases.append(dict(rows=rows, id=str(group["query_id"]), family="esci", query=embedding, labels=labels))
    projected = rank_cases(corpus, cases)
    metadata = dict(split=split, source="public Amazon ESCI product judgments and Qdrant-published vectors",
                    model="multilingual-e5-small", dimensions=384, vectors=str(vectors.resolve()),
                    records=records, cases=cases, synthetic=False,
                    selection=salt, query_ids=[group["query_id"] for group in selected],
                    dataset_revision="5bbbfa8bef61f9e3603205bb0ef2916e78ff1aa7",
                    model_revision="614241f622f53c4eeff9890bdc4f31cfecc418b3",
                    input_sha256={p.name: digest(p) for p in (vectors, product_ids, judgments, products, model, tokenizer_file, original)})
    if archived:
        for name in ("synthetic", "dimensions", "model", "dataset_revision", "model_revision", "input_sha256"):
            if archived[name] != metadata[name]:
                raise ValueError(f"archived ESCI {name} does not match new fixture")
        if archived["records"] != {str(row): record for row, record in records.items()}:
            raise ValueError("archived ESCI record metadata does not match new fixture")
        archive_cases = archived["cases"]
        for prior in archive_cases:
            if prior["rows"] not in SIZES or len(prior["query"]) != 384:
                raise ValueError("invalid archived ESCI query")
            prior["family"] = "esci-archived"
        for case in cases:
            case["family"] = "esci-independent"
        metadata["eval_sets"] = {
            "archived": dict(path=str(archived_fixture), sha256=digest(archived_fixture),
                             query_ids=archived["query_ids"]),
            "independent": dict(query_ids=metadata["query_ids"]),
        }
        metadata["query_ids"] = archived["query_ids"] + metadata["query_ids"]
        metadata["cases"] = archive_cases + cases
    if excluded_fixtures:
        metadata["excluded_esci_fixtures"] = [
            dict(path=str(path), sha256=digest(path)) for path in excluded_fixtures
        ]
    return metadata, projected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("split", choices=SEEDS)
    parser.add_argument("--esci", type=Path)
    parser.add_argument("--model", type=Path, default=Path("target/phase10-text"))
    parser.add_argument("--exclude-esci-fixture", type=Path, action="append", default=[],
                        help="exclude previously selected query IDs from another ESCI fixture")
    parser.add_argument("--include-esci-fixture", type=Path,
                        help="include matching archived ESCI cases and select disjoint additional queries")
    arguments = parser.parse_args()
    if (arguments.exclude_esci_fixture or arguments.include_esci_fixture) and not arguments.esci:
        parser.error("ESCI fixture comparison requires --esci")
    out = arguments.output
    out.mkdir(parents=True, exist_ok=False)
    if arguments.esci:
        metadata, projected = esci(arguments.split, arguments.esci, arguments.model,
                                   arguments.exclude_esci_fixture, arguments.include_esci_fixture)
    else:
        metadata, projected = synthetic(arguments.split, out)
    with (out / "fixture.json").open("x") as stream:
        json.dump(metadata, stream, allow_nan=False, separators=(",", ":"))
    with (out / "projected-screen.json").open("x") as stream:
        json.dump(projected, stream, indent=2)
    with (out / "fixture-ledger.json").open("x") as stream:
        json.dump(dict(split=arguments.split, source=metadata["source"], query_count=len(metadata["cases"]),
                       fixtures={path.name: digest(path) for path in sorted(out.iterdir()) if path != out / "fixture-ledger.json"},
                       driver_sha256=digest(Path(__file__))), stream, indent=2)


if __name__ == "__main__":
    main()
