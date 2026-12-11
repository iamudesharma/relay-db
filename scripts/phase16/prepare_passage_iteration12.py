#!/usr/bin/env python3
"""Plan a disjoint HotpotQA corpus and resume bounded pinned E5 encoding."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import tempfile
from time import monotonic


MODEL = "multilingual-e5-small"
REVISION = "614241f622f53c4eeff9890bdc4f31cfecc418b3"
DIMENSIONS = 384


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def stable_id(text):
    return hashlib.sha256(text.encode()).hexdigest()[:24]


def write_atomic(path, value):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        json.dump(value, file, separators=(",", ":"), allow_nan=False)
        file.flush()
        os.fsync(file.fileno())
        temporary = Path(file.name)
    os.replace(temporary, path)


def plan(args):
    import pyarrow.parquet as parquet

    manifests = [json.loads(path.read_text()) for path in args.exclude]
    fingerprints = manifests[-1]["sha256"]
    dataset_sha = sha(args.dataset)
    if any(m["sha256"].get(args.dataset.name) != dataset_sha for m in manifests):
        raise ValueError("dataset differs from the pinned source")
    known = set().union(*(m["selected_ids"] for m in manifests))
    sources = parquet.read_table(args.dataset, columns=[
        "id", "question", "type", "context", "supporting_facts",
    ]).to_pylist()
    prior = {title for case in sources if case["id"] in known for title in case["context"]["title"]}
    docs, queries = {}, []
    normalized = set()
    for case in sorted(sources, key=lambda row: stable_id("relaydb-passage-i12/" + row["id"])):
        if case["id"] in known or case["type"] != "bridge":
            continue
        text_by_title = {
            title: title + "\n" + " ".join(sentences)
            for title, sentences in zip(case["context"]["title"], case["context"]["sentences"], strict=True)
            if title not in prior
        }
        candidates = {
            stable_id(title): text for title, text in text_by_title.items()
            if 0 < len(text.encode()) <= 4096
        }
        gold = {stable_id(title) for title in case["supporting_facts"]["title"]}
        for key, text in candidates.items():
            fingerprint = stable_id(" ".join(text.lower().split()))
            if len(docs) < args.documents and key not in docs and fingerprint not in normalized:
                docs[key] = text
                normalized.add(fingerprint)
        if (len(queries) < args.queries and len(gold) >= 2 and gold <= docs.keys()
                and gold <= candidates.keys()):
            queries.append(dict(id=case["id"], text=case["question"], gold=sorted(gold)))
        if len(docs) == args.documents and len(queries) == args.queries:
            break
    if (len(docs), len(queries)) != (args.documents, args.queries):
        raise ValueError(f"could only select {len(docs)} documents and {len(queries)} labeled queries")
    with args.output.open("x") as file:
        json.dump({
            "model": MODEL, "revision": REVISION, "dataset_sha256": dataset_sha,
            "excluded_manifest_sha256": [sha(path) for path in args.exclude],
            "encoder_sha256": fingerprints["prepare_hotpot.py"],
            "model_sha256": fingerprints["e5-model.onnx"],
            "tokenizer_sha256": fingerprints["e5-tokenizer.json"],
            "documents": list(docs.items()), "queries": queries,
        }, file, separators=(",", ":"))
        file.write("\n")
    print(json.dumps(dict(documents=len(docs), queries=len(queries), excluded_questions=len(known),
                          excluded_titles=len(prior), plan_sha256=sha(args.output))))


def encode(args):
    plan_data = json.loads(args.plan.read_text())
    encoder_path = Path(__file__).resolve().parents[1] / "phase11" / "prepare_hotpot.py"
    inputs = {"plan": sha(args.plan), "model": sha(args.model), "tokenizer": sha(args.tokenizer),
              "encoder": sha(encoder_path), "batch": args.batch, "threads": args.threads}
    if (inputs["model"] != plan_data["model_sha256"]
            or inputs["tokenizer"] != plan_data["tokenizer_sha256"]
            or inputs["encoder"] != plan_data["encoder_sha256"]):
        raise ValueError("encoder inputs differ from the pinned release")
    reused = {}
    if args.reuse:
        prior_plan_path, prior_encoded, prior_manifest_path = args.reuse
        prior_plan = json.loads(prior_plan_path.read_text())
        prior_manifest = json.loads(prior_manifest_path.read_text())
        prior_plan_sha = sha(prior_plan_path)
        prior_vectors_sha = sha(prior_encoded)
        if (prior_manifest["sha256"]["plan"] != prior_plan_sha
                or prior_manifest["sha256"]["hotpot-encoded.jsonl"] != prior_vectors_sha
                or any(plan_data.get(key) != prior_plan.get(key) for key in [
                    "model", "revision", "model_sha256", "tokenizer_sha256", "encoder_sha256"])):
            raise ValueError("base vectors differ from the pinned encoder or manifest")
        inputs["reuse_plan"] = prior_plan_sha
        inputs["reuse_vectors"] = prior_vectors_sha
        base = dict(prior_plan["documents"])
        matching = {key for key, text in plan_data["documents"] if base.get(key) == text}
        with prior_encoded.open() as stream:
            for row in map(json.loads, stream):
                for article in row["articles"]:
                    key = article["source_id"]
                    if key not in matching:
                        continue
                    values = article["embedding"]
                    if len(values) != DIMENSIONS or not all(map(math.isfinite, values)):
                        raise ValueError("invalid retained embedding")
                    if reused.setdefault(key, values) != values:
                        raise ValueError("conflicting retained passage vectors")
        if reused.keys() != matching:
            raise ValueError("missing base vectors")
    args.output.mkdir(parents=True, exist_ok=True)
    metadata = args.output / "inputs.json"
    if metadata.exists():
        if json.loads(metadata.read_text()) != inputs:
            raise ValueError("resume inputs differ")
    else:
        write_atomic(metadata, inputs)
    items = [("q", q["id"], "query: " + q["text"]) for q in plan_data["queries"]]
    items.extend(("d", key, "passage: " + text) for key, text in plan_data["documents"])
    encode_batch = None
    began = monotonic()
    encoded = 0
    for index, offset in enumerate(range(0, len(items), args.batch)):
        batch = items[offset:offset + args.batch]
        path = args.output / f"chunk-{index:05}.json"
        if path.exists():
            values = json.loads(path.read_text())
            if ([(kind, key) for kind, key, _ in values] != [(kind, key) for kind, key, _ in batch]
                    or any(len(vector) != DIMENSIONS or not all(map(math.isfinite, vector))
                           for _, _, vector in values)):
                raise ValueError(f"invalid existing chunk {index}")
        else:
            if args.chunks is not None and encoded >= args.chunks:
                return
            missing = [text for kind, key, text in batch if kind != "d" or key not in reused]
            if encode_batch is None and missing:
                sys.path.insert(0, str(encoder_path.parent))
                from prepare_hotpot import encoder

                encode_batch = encoder(args.model, args.tokenizer, args.threads)
            vectors = iter(encode_batch(missing) if missing else ())
            values = [(kind, key, reused[key] if kind == "d" and key in reused else next(vectors))
                      for kind, key, _ in batch]
            write_atomic(path, values)
            encoded += 1
            print(json.dumps(dict(chunk=index, rows=len(values), encoded_rows=len(missing),
                                  elapsed_s=monotonic() - began)), flush=True)


def pack(args):
    data = json.loads(args.plan.read_text())
    metadata = json.loads((args.chunks / "inputs.json").read_text())
    parent_digest = sha(args.plan)
    if metadata["plan"] != parent_digest:
        raise ValueError("chunks were encoded from a different plan")
    queries = data["queries"]
    full_documents = data["documents"]
    documents = full_documents[:args.prefix_documents]
    if args.prefix_documents is not None and len(documents) != args.prefix_documents:
        raise ValueError("prefix exceeds planned corpus")
    document_ids = {key for key, _ in documents}
    if any(not set(query["gold"]) <= document_ids for query in queries):
        raise ValueError("exported corpus does not contain every labeled source")
    keys = [("q", query["id"]) for query in queries]
    keys.extend(("d", key) for key, _ in full_documents)
    expected = {("q", q["id"]) for q in queries} | {("d", key) for key in document_ids}
    vectors = {}
    for path in sorted(args.chunks.glob("chunk-*.json")):
        start = int(path.stem.removeprefix("chunk-")) * metadata["batch"]
        chunk = json.loads(path.read_text())
        if [(kind, key) for kind, key, _ in chunk] != keys[start:start + metadata["batch"]]:
            raise ValueError(f"chunk identities differ from the parent plan in {path.name}")
        for kind, key, vector in chunk:
            pair = (kind, key)
            if pair in vectors or len(vector) != DIMENSIONS or not all(map(math.isfinite, vector)):
                raise ValueError(f"invalid vector in {path.name}")
            if pair in expected:
                vectors[pair] = vector
    if vectors.keys() != expected:
        raise ValueError(f"encoded corpus is incomplete ({len(vectors)} of {len(expected)} vectors)")
    digest = parent_digest
    if args.prefix_plan:
        with args.prefix_plan.open("x") as stream:
            json.dump({**data, "documents": documents, "wide_parent_sha256": parent_digest},
                      stream, separators=(",", ":"))
        digest = sha(args.prefix_plan)
    with args.output.open("x") as file:
        for index, query in enumerate(queries):
            row = dict(
                id=query["id"], embedding=vectors["q", query["id"]],
                gold=[[key, 0] for key in query["gold"]],
                articles=[dict(source_id=key, embedding=vectors["d", key])
                          for key, _ in documents[index::len(queries)]],
            )
            print(json.dumps(row, separators=(",", ":")), file=file)
    with args.manifest.open("x") as file:
        json.dump(dict(model=MODEL, revision=REVISION, selected_ids=[q["id"] for q in queries],
                       sha256={"hotpot-encoded.jsonl": sha(args.output), "plan": digest},
                       documents=len(documents)), file, indent=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(required=True)
    catalog = actions.add_parser("plan")
    catalog.add_argument("dataset", type=Path)
    catalog.add_argument("output", type=Path)
    catalog.add_argument("exclude", type=Path, nargs="+")
    catalog.add_argument("--documents", type=int, default=10_000)
    catalog.add_argument("--queries", type=int, default=32)
    catalog.set_defaults(run=plan)
    compute = actions.add_parser("encode")
    for field in ("plan", "model", "tokenizer", "output"):
        compute.add_argument(field, type=Path)
    compute.add_argument("--batch", type=int, choices=range(1, 33), default=12)
    compute.add_argument("--threads", type=int, choices=range(1, 5), default=2)
    compute.add_argument("--chunks", type=int)
    compute.add_argument("--reuse", nargs=3, type=Path, metavar=("PLAN", "ENCODED", "MANIFEST"))
    compute.set_defaults(run=encode)
    export = actions.add_parser("pack")
    for field in ("plan", "chunks", "output", "manifest"):
        export.add_argument(field, type=Path)
    export.add_argument("--prefix-documents", type=int)
    export.add_argument("--prefix-plan", type=Path)
    export.set_defaults(run=pack)
    args = parser.parse_args()
    if args.run is plan and (args.documents < 1 or args.queries < 1):
        parser.error("document and query counts must be positive")
    if args.run is encode and args.chunks is not None and args.chunks < 1:
        parser.error("chunk count must be positive")
    if args.run is pack and (
        (args.prefix_plan is None) != (args.prefix_documents is None)
        or (args.prefix_documents is not None and args.prefix_documents < 1)
    ):
        parser.error("a positive prefix document count and a new prefix plan are required together")
    args.run(args)


if __name__ == "__main__":
    main()
