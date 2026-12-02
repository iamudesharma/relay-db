"""Write repeatable clustered Float32 fixture files from bounded row batches."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np


def fingerprint(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--count", type=int, default=1_000_000)
    parser.add_argument("--queries", type=int, default=4)
    parser.add_argument("--dimensions", type=int, choices=(384, 768, 1536, 3072), default=384)
    parser.add_argument("--seed", type=int, default=101010)
    args = parser.parse_args()

    args.root.mkdir(parents=True, exist_ok=False)
    dimensions = args.dimensions
    clusters = 1024
    seed = args.seed
    generator = np.random.default_rng(seed)
    centers = generator.standard_normal((clusters, dimensions), dtype=np.float32)
    centers /= np.linalg.norm(centers, axis=1, keepdims=True)
    noise = np.float32(0.04 / np.sqrt(dimensions))

    def sample(count):
        cluster = generator.integers(clusters, size=count)
        values = generator.standard_normal((count, dimensions), dtype=np.float32)
        values *= noise
        values += centers[cluster]
        return values.astype("<f4", copy=False)

    corpus = args.root / "clustered.f32"
    with corpus.open("xb") as file:
        for index in range(0, args.count, 4096):
            batch = sample(min(4096, args.count - index))
            batch[96::97] = batch[95:-1:97]
            batch.tofile(file)
    heldout = args.root / "query.f32"
    with heldout.open("xb") as file:
        sample(args.queries).tofile(file)
    print(json.dumps({
        "dimensions": dimensions,
        "rows": args.count,
        "queries": args.queries,
        "clusters": clusters,
        "stddev": float(noise),
        "seed": seed,
        "duplicated_rows": "every 97th row per full batch",
        "held_out": "independent draws after generating the corpus",
        "numpy": np.__version__,
        "corpus_sha256": fingerprint(corpus),
        "query_sha256": fingerprint(heldout),
    }, sort_keys=True))


if __name__ == "__main__":
    main()
