"""Create independent queries for the Phase 10.2 disk index comparison."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np


DIMENSIONS = 384
CLUSTERS = 1024
CORPUS_SEED = 101010
HELDOUT_SEED = 326713
ESCI_OFFSET = 64
QUERIES = 24


def generate(output: Path, esci_queries: Path):
    output.mkdir(parents=True, exist_ok=True)
    generator = np.random.default_rng(CORPUS_SEED)
    centers = generator.standard_normal((CLUSTERS, DIMENSIONS), dtype=np.float32)
    centers /= np.linalg.norm(centers, axis=1, keepdims=True)
    generator = np.random.default_rng(HELDOUT_SEED)
    chosen = generator.choice(CLUSTERS, size=QUERIES, replace=False)
    noise = np.float32(0.04 / np.sqrt(DIMENSIONS))
    queries = generator.standard_normal((QUERIES, DIMENSIONS), dtype=np.float32)
    queries *= noise
    queries += centers[chosen]
    clustered = queries.astype("<f4", copy=False).tobytes()
    interval = 4 * DIMENSIONS
    with esci_queries.open("rb") as source:
        source.seek(ESCI_OFFSET * interval)
        esci = source.read(QUERIES * interval)
    if len(esci) != QUERIES * interval:
        raise ValueError("ESCI held-out split is incomplete")
    (output / "clustered-holdout.f32").write_bytes(clustered)
    (output / "esci-holdout.f32").write_bytes(esci)
    return {
        "dimensions": DIMENSIONS,
        "queries_per_case": QUERIES,
        "corpus_seed": CORPUS_SEED,
        "clustered_holdout_seed": HELDOUT_SEED,
        "clustered_sha256": hashlib.sha256(clustered).hexdigest(),
        "clustered_groups": chosen.tolist(),
        "esci_holdout_offset": ESCI_OFFSET,
        "esci_sha256": hashlib.sha256(esci).hexdigest(),
        "numpy": np.__version__,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("esci_queries", type=Path)
    args = parser.parse_args()
    print(json.dumps(generate(args.output, args.esci_queries), sort_keys=True))
