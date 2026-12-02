"""Create the fixed 10K warm-retrieval diagnostic fixture and independent holdouts."""

import argparse
from hashlib import file_digest
import json
from pathlib import Path

import numpy as np


DIMENSIONS = 1536
ROWS = 10_000
QUERIES = 24
CENTERS = 64
BATCH = 128
CENTER_SEED = 15031536
CORPUS_SEED = 15030001
QUERY_SEED = 15030002
MODES = ("clustered", "uniform", "near_duplicate")
NOISE_NORMS = {"clustered": 0.4, "near_duplicate": 0.002}


def unit(vectors):
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
    return vectors


def fingerprint(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def sample(generator, centers, modes, heldout=False):
    rows = generator.standard_normal((len(modes), DIMENSIONS), dtype=np.float32)
    for mode, noise in NOISE_NORMS.items():
        selected = modes == mode
        size = np.count_nonzero(selected)
        group = generator.choice(CENTERS, size=size, replace=not heldout)
        rows[selected] = centers[mode][group] + np.float32(noise / np.sqrt(DIMENSIONS)) * rows[selected]
    return unit(rows).astype("<f4", copy=False)


def generate(destination):
    destination.mkdir(parents=True, exist_ok=False)
    generator = np.random.default_rng(CENTER_SEED)
    centers = {
        mode: unit(generator.standard_normal((CENTERS, DIMENSIONS), dtype=np.float32))
        for mode in NOISE_NORMS
    }
    corpus = destination / "corpus.f32"
    generator = np.random.default_rng(CORPUS_SEED)
    with corpus.open("xb") as output:
        order = np.array(["clustered", "uniform", "clustered", "near_duplicate"])
        for start in range(0, ROWS, BATCH):
            modes = order[np.arange(start, min(start + BATCH, ROWS)) % len(order)]
            sample(generator, centers, modes).tofile(output)

    holdout = destination / "heldout.f32"
    generator = np.random.default_rng(QUERY_SEED)
    modes = np.array(MODES * (QUERIES // len(MODES)))
    with holdout.open("xb") as output:
        sample(generator, centers, modes, heldout=True).tofile(output)

    return {
        "rows": ROWS,
        "dimensions": DIMENSIONS,
        "row_counts": {"clustered": 5_000, "uniform": 2_500, "near_duplicate": 2_500},
        "batch_rows": BATCH,
        "queries": QUERIES,
        "query_modes": modes.tolist(),
        "centers_per_nonuniform_family": CENTERS,
        "normalized_noise_l2_scales": NOISE_NORMS,
        "center_seed": CENTER_SEED,
        "corpus_seed": CORPUS_SEED,
        "holdout_seed": QUERY_SEED,
        "numpy": np.__version__,
        "source_sha256": fingerprint(Path(__file__)),
        "corpus_sha256": fingerprint(corpus),
        "holdout_sha256": fingerprint(holdout),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    print(json.dumps(generate(args.destination), indent=2, sort_keys=True))
