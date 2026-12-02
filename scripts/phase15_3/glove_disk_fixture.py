"""Prepare a bounded GloVe-100 geometry control for the frozen disk-vector example."""

import argparse
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import h5py
import numpy as np


URL = "https://ann-benchmarks.com/glove-100-angular.hdf5"
UPSTREAM = "https://github.com/erikbern/ann-benchmarks/blob/main/ann_benchmarks/datasets.py"
MODEL = "glove-twitter-27b-100-padded-384"
SOURCE_BYTES = 485_413_888
SOURCE_SHA256 = "544af1d5e84e112cd4749571dcfd8ca109818a572f850af75a3a09e093a953c4"
TRAIN_ROWS = 1_183_514
TEST_ROWS = 10_000
SOURCE_DIM = 100
DIM = 384
ROWS = 1_000_000
QUERY_COUNT = 24
BATCH_ROWS = 2048
F32_LE = np.dtype("<f4")


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def write_vectors(path, batches):
    sha = hashlib.sha256()
    with path.open("xb") as file:
        for batch in batches:
            padded = np.zeros((len(batch), DIM), dtype=F32_LE)
            padded[:, :SOURCE_DIM] = batch
            if not np.isfinite(padded).all() or not np.any(padded, axis=1).all():
                raise ValueError("expected finite and nonzero cosine input")
            data = memoryview(padded).cast("B")
            file.write(data)
            sha.update(data)
    return {"bytes": path.stat().st_size, "sha256": sha.hexdigest()}


def prepare(source, output):
    source_bytes = source.stat().st_size
    if source_bytes != SOURCE_BYTES:
        raise ValueError(f"unexpected source file size: {source_bytes}")
    source_sha = digest(source)
    if source_sha != SOURCE_SHA256:
        raise ValueError("source checksum differs from the recorded public artifact")
    # Midpoints of fixed-width strata in the upstream test order. This rule
    # is set before evaluation and ignores labels, distances and results.
    query_ids = [(2 * i + 1) * TEST_ROWS // (2 * QUERY_COUNT) for i in range(QUERY_COUNT)]
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise FileExistsError(output)
    with (
        h5py.File(source, "r") as data,
        TemporaryDirectory(prefix=".glove-staging-", dir=output.parent) as temporary,
    ):
        train, test = data["train"], data["test"]
        if (
            train.shape != (TRAIN_ROWS, SOURCE_DIM)
            or test.shape != (TEST_ROWS, SOURCE_DIM)
            or data.attrs.get("distance") not in ("angular", b"angular")
            or train.dtype != F32_LE
            or test.dtype != F32_LE
        ):
            raise ValueError("unexpected ANN-Benchmarks GloVe-100 HDF5 layout")
        stage = Path(temporary)
        vectors = write_vectors(
            stage / "corpus.f32",
            (train[start : min(start + BATCH_ROWS, ROWS)] for start in range(0, ROWS, BATCH_ROWS)),
        )
        queries = write_vectors(stage / "holdout.f32", [test[query_ids]])
        metadata = {
            "objective": "One-million word-vector angular geometry control",
            "source": {
                "url": URL,
                "upstream_preparation": UPSTREAM,
                "file": source.name,
                "bytes": source_bytes,
                "sha256": source_sha,
                "train_rows": TRAIN_ROWS,
                "test_rows": TEST_ROWS,
                "dimensions": SOURCE_DIM,
            },
            "fixture": {
                "model": MODEL,
                "training_selection": "First 1,000,000 upstream train records in file order",
                "query_selection": "Midpoints of 24 equal-width strata in upstream test order",
                "test_row_indices": query_ids,
                "rows": ROWS,
                "queries": QUERY_COUNT,
                "dimensions": DIM,
                "encoding": "Little-endian Float32, original 100 coordinates then 284 exact zeros",
                "normalization": "None; zero padding preserves cosine geometry",
                "metric": "Cosine",
                "ground_truth": (
                    "phase10_1_disk_vectors exhaustively scores the cropped corpus in Float64, "
                    "then keeps ten results by descending cosine and ascending row ID on ties"
                ),
                "working_batch_rows": BATCH_ROWS,
            },
            "files": {"corpus.f32": vectors, "holdout.f32": queries},
            "preparation": {
                "python": sys.version.split()[0],
                "h5py": h5py.__version__,
                "hdf5": h5py.version.hdf5_version,
                "numpy": np.__version__,
                "script_sha256": digest(Path(__file__)),
            },
            "scope": "Real word-vector geometry, with separate passage relevance qualification",
        }
        (stage / "fixture.json").write_text(json.dumps(metadata, indent=2) + "\n")
        stage.rename(output)
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Official ANN-Benchmarks GloVe-100 HDF5 file")
    parser.add_argument("output", type=Path, help="New fixture directory")
    args = parser.parse_args()
    print(json.dumps(prepare(args.source, args.output), indent=2))


if __name__ == "__main__":
    main()
