#!/usr/bin/env python3
"""Append pinned HotpotQA passages and select fresh, disjoint validation queries."""
import argparse
import json
from pathlib import Path

import pyarrow.parquet as parquet

from prepare_passage_iteration12 import sha, stable_id

TRAIN_SHA = "76d3bb3048a7cc73c1958107c0c5872a00d7e7d00c105b81e92f6769e7822e68"
TRAIN_REVISION = "1908d6afbbead072334abe2965f91bd2709910ab"
COLUMNS = ["id", "question", "context", "supporting_facts", "type"]


def identity(text):
    return stable_id(" ".join(text.casefold().split()))


def passages(case):
    for title, sentences in zip(case["context"]["title"], case["context"]["sentences"], strict=True):
        text = title + "\n" + " ".join(sentences)
        if 0 < len(text.encode()) <= 4096:
            yield stable_id(title), text


def prepare(args):
    base = json.loads(args.base.read_text())
    validation_digest = sha(args.validation)
    if validation_digest != base["dataset_sha256"]:
        raise ValueError("validation is from a different dataset revision")
    train_digest = sha(args.train) if args.train else None
    if train_digest is not None and train_digest != TRAIN_SHA:
        raise ValueError("training shard differs from the pinned archive")
    known = {query["id"] for query in base["queries"]}
    for filename in args.exclude:
        known.update(json.loads(filename.read_text())["selected_ids"])

    documents = dict(base["documents"])
    normalized = {identity(text) for text in documents.values()}
    cases = [
        row for batch in parquet.ParquetFile(args.validation).iter_batches(columns=COLUMNS)
        for row in batch.to_pylist()
    ]
    excluded_titles = {
        stable_id(title) for case in cases if case["id"] in known
        for title in case["context"]["title"]
    }

    def add(source_id, text):
        fingerprint = identity(text)
        if (len(documents) < args.documents and source_id not in excluded_titles
                and source_id not in documents and fingerprint not in normalized):
            documents[source_id] = text
            normalized.add(fingerprint)

    questions = []
    used_gold = set()
    eligible = [case for case in cases if case["type"] == "bridge" and case["id"] not in known]
    eligible.sort(key=lambda row: stable_id("relaydb-passage-i13/question/" + row["id"]))
    for case in eligible:
        possible = dict(passages(case))
        gold = {stable_id(title) for title in case["supporting_facts"]["title"]}
        if (len(gold) < 2 or not gold <= possible.keys() or gold & used_gold
                or (not args.add_validation_gold and not gold <= documents.keys())):
            continue
        if args.add_validation_gold:
            for source_id in sorted(gold):
                add(source_id, possible[source_id])
        if not gold <= documents.keys():
            continue
        partition = "development" if len(questions) < args.queries else "holdout"
        questions.append(dict(id=case["id"], text=case["question"], gold=sorted(gold), cohort=partition))
        used_gold.update(gold)
        if len(questions) == 2 * args.queries:
            break
    if len(questions) != 2 * args.queries:
        raise ValueError(f"selected only {len(questions)} independent validation cases")

    # Bounded streaming through the published train shard, in published row order.
    if args.train:
        scans = parquet.ParquetFile(args.train).iter_batches(batch_size=2048, columns=["context"])
    else:
        scans = ()
    for batch in scans:
        for case in batch.to_pylist():
            for source_id, text in passages(case):
                add(source_id, text)
            if len(documents) == args.documents:
                break
        if len(documents) == args.documents:
            break
    if args.fill_validation:
        for case in eligible:
            if len(documents) == args.documents:
                break
            for source_id, text in passages(case):
                add(source_id, text)
    if len(documents) < args.documents and not args.allow_fewer:
        raise ValueError(f"selected only {len(documents)} distinct passages")

    plan = {**base, "base_plan_sha256": sha(args.base), "train_sha256": train_digest,
            "train_revision": TRAIN_REVISION if train_digest else None,
            "documents": list(documents.items()), "queries": questions}
    with args.output.open("x") as stream:
        json.dump(plan, stream, separators=(",", ":"))
        stream.write("\n")
    print(json.dumps(dict(documents=len(documents), new_documents=len(documents) - len(base["documents"]),
                          queries=len(questions), distinct_gold_sources=len(used_gold),
                          base_documents=len(base["documents"]), plan_sha256=sha(args.output),
                          train_sha256=train_digest, validation_sha256=validation_digest,
                          base_plan_sha256=plan["base_plan_sha256"], model_sha256=base["model_sha256"],
                          encoder_sha256=base["encoder_sha256"], tokenizer_sha256=base["tokenizer_sha256"])))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "validation", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--exclude", type=Path, action="append", default=[])
    parser.add_argument("--train", type=Path)
    parser.add_argument("--documents", type=int, default=100_000)
    parser.add_argument("--queries", type=int, default=32, help="queries per cohort")
    parser.add_argument("--add-validation-gold", action="store_true")
    parser.add_argument("--fill-validation", action="store_true")
    parser.add_argument("--allow-fewer", action="store_true")
    args = parser.parse_args()
    if args.documents < 10_000 or args.queries < 1:
        parser.error("expected at least the baseline 10,000 passages and one query per cohort")
    prepare(args)


if __name__ == "__main__":
    main()
