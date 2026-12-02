"""Reproduce the 100K uniform 768-dimensional disk index screen."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import resource
import subprocess
import sys


ROWS = 100_000
QUERIES = 24
DIMENSIONS = 768
CORPUS_SEED = 202612017681
QUERY_SEED = 202612017682
BINARY_SHA256 = "ed4c0b35a9c46d51198b1ff67b12b2140040752c60598f49a1be8e1442fde737"


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def generate(directory):
    import numpy as np

    directory.mkdir(parents=True, exist_ok=False)
    for name, count, seed in (
        ("corpus.f32", ROWS, CORPUS_SEED),
        ("heldout.f32", QUERIES, QUERY_SEED),
    ):
        generator = np.random.default_rng(seed)
        with (directory / name).open("xb") as output:
            for start in range(0, count, 4096):
                block = generator.standard_normal(
                    (min(4096, count - start), DIMENSIONS), dtype=np.float32
                )
                block /= np.linalg.norm(block, axis=1, keepdims=True)
                block.astype("<f4", copy=False).tofile(output)
    manifest = {
        "distribution": "independent approximately uniform directions on the unit sphere",
        "dimensions": DIMENSIONS,
        "rows": ROWS,
        "queries": QUERIES,
        "generator": "NumPy PCG64 with distinct corpus and query seeds",
        "numpy": np.__version__,
        "corpus_seed": CORPUS_SEED,
        "query_seed": QUERY_SEED,
        "sha256": {name: digest(directory / name) for name in ("corpus.f32", "heldout.f32")},
    }
    (directory / "fixture.json").write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n")


def run(directory, output, binary, backend):
    output.mkdir(parents=True, exist_ok=True)
    fingerprint = digest(binary)
    if fingerprint != BINARY_SHA256:
        raise ValueError(f"Unexpected benchmark executable SHA-256 {fingerprint}")
    manifest = json.loads((directory / "fixture.json").read_text())
    for name, expected in manifest["sha256"].items():
        if digest(directory / name) != expected:
            raise ValueError(f"Fixture checksum failed for {name}")
    command = [
        str(binary.resolve()), backend, str(ROWS),
        str((directory / "corpus.f32").resolve()), str((directory / "heldout.f32").resolve()),
        str(QUERIES), str(DIMENSIONS), "uniform-sphere-768-v1", "ivf-compare",
    ]
    started = datetime.now(timezone.utc)
    case = f"uniform-100k-768-{backend}"
    with (output / f"{case}.jsonl").open("x") as stdout:
        with (output / f"{case}.stderr.log").open("x") as stderr:
            child = subprocess.run(command, stdout=stdout, stderr=stderr, check=False)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = {
        "case": case, "command": command, "binary_sha256": fingerprint,
        "started": started.isoformat(), "finished": datetime.now(timezone.utc).isoformat(),
        "exit": child.returncode,
        "max_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "user_cpu_seconds": usage.ru_utime, "system_cpu_seconds": usage.ru_stime,
        "block_inputs": usage.ru_inblock, "block_outputs": usage.ru_oublock,
    }
    with (output / "processes.jsonl").open("a") as ledger:
        print(json.dumps(result, sort_keys=True), file=ledger)
    print(json.dumps(result, sort_keys=True))
    return child.returncode if child.returncode >= 0 else 128 - child.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    fixture = sub.add_parser("fixture")
    fixture.add_argument("directory", type=Path)
    capture = sub.add_parser("run")
    capture.add_argument("directory", type=Path)
    capture.add_argument("output", type=Path)
    capture.add_argument("binary", type=Path)
    capture.add_argument("backend", choices=("sqlite", "native"))
    args = parser.parse_args()
    if args.operation == "fixture":
        generate(args.directory)
    else:
        sys.exit(run(args.directory, args.output, args.binary, args.backend))
