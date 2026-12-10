#!/usr/bin/env python3
"""Prepare a disjoint HotpotQA phrase fixture and a direct BM25 window oracle."""

import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
import unicodedata

import pyarrow.parquet as parquet


def sha(path):
    with path.open("rb") as input_file:
        return hashlib.file_digest(input_file, "sha256").hexdigest()


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def ascii_words(text):
    folded = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    return re.findall(r"[a-z0-9]+", folded.lower())


def reference(tokenized, phrase):
    query = tuple(phrase.split())
    counts = [Counter(doc) for doc in tokenized]
    n = len(counts)
    mean = sum(map(len, tokenized)) / n
    weights = {}
    for term in query:
        frequency = sum(term in count for count in counts)
        weights[term] = math.log1p((n - frequency + 0.5) / (frequency + 0.5))
    matches = []
    for index, (tokens, count) in enumerate(zip(tokenized, counts)):
        if not any(tuple(tokens[start:start + len(query)]) == query for start in range(len(tokens))):
            continue
        norm = 1.2 * (0.25 + 0.75 * len(tokens) / mean)
        score = sum(weights[term] * (count[term] * 2.2 / (count[term] + norm)) for term in weights)
        matches.append((f"{index:03}", score))
    return sorted(matches, key=lambda row: (-row[1], row[0]))[:32]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("exclude", type=Path, nargs="+",
                        help="archived HotpotQA manifests whose question IDs and titles remain held out")
    args = parser.parse_args()
    excluded = set()
    dataset_hash = sha(args.dataset)
    for path in args.exclude:
        manifest = json.loads(path.read_text())
        if manifest["sha256"].get(args.dataset.name) != dataset_hash:
            raise ValueError("dataset differs from the pinned HotpotQA input")
        excluded.update(manifest["selected_ids"])
    rows = parquet.read_table(args.dataset, columns=["id", "context"]).to_pylist()
    unavailable = {title for row in rows if row["id"] in excluded for title in row["context"]["title"]}
    selected = {}
    for row in sorted(rows, key=lambda row: digest("relaydb-phrase-iteration12/" + row["id"])):
        if row["id"] in excluded:
            continue
        for title, sentences in zip(row["context"]["title"], row["context"]["sentences"], strict=True):
            if title not in unavailable and title not in selected:
                tokens = ascii_words(" ".join([title, *sentences]))
                if tokens and len(" ".join(tokens).encode()) <= 4096:
                    selected[title] = (row["id"], tokens)
        if len(selected) >= 64:
            break
    sources = list(selected.items())[:64]
    assert len(sources) == 64
    tokenized = [tokens for _, (_, tokens) in sources]
    phrases = ["in the", "united states", "one of the", "was born in"]
    with args.output.open("x") as file:
        json.dump({
            "source_sha256": dataset_hash,
            "excluded_manifest_sha256": [sha(path) for path in args.exclude],
            "source_ids": [[question, digest(title)] for title, (question, _) in sources],
            "documents": [" ".join(tokens) for tokens in tokenized],
            "queries": [{"phrase": phrase, "expected": reference(tokenized, phrase)} for phrase in phrases],
        }, file, separators=(",", ":"))
        file.write("\n")


if __name__ == "__main__":
    main()
