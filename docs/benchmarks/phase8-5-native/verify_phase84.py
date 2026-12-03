#!/usr/bin/env python3
"""Check saved runtime rows against the expected run matrix and frozen inputs."""

import argparse
from hashlib import file_digest
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
from report_phase84 import capture


def sha256(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("captures", nargs="+", type=Path)
    args = parser.parse_args()
    binary_sha256 = sha256(args.binary)
    for path in args.captures:
        saved = capture(path)
        if saved is None:
            raise ValueError(f"{path}: expected a runtime capture with a case matrix")
        header, rows, failures = saved
        if header["binary_sha256"] != binary_sha256:
            raise ValueError(f"{path}: executable SHA-256 differs from the capture")
        source_hashes = header["source_files_sha256"]
        for name, expected in source_hashes.items():
            if sha256(args.source / name) != expected:
                raise ValueError(f"{path}: unexpected source bytes at {name}")
        print(json.dumps({
            "capture": str(path),
            "binary_sha256": binary_sha256,
            "verified_source_inputs": len(source_hashes),
            "source_revision": header["source_revision"],
            "expected_cases": header["expected_cases"],
            "completed_cases": len(rows),
            "process_failures": len(failures),
        }, sort_keys=True))


if __name__ == "__main__":
    main()
