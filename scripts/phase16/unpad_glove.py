"""Recover the original 100 Float32 coordinates from the frozen padded fixture."""

import argparse
import hashlib
import json
from pathlib import Path

def transform(source, output, expected):
    source_hash = hashlib.sha256()
    output_hash = hashlib.sha256()
    padding = bytes(1536 - 400)
    with source.open("rb") as file, output.open("xb") as target:
        while block := file.read(1536 * 2048):
            source_hash.update(block)
            if len(block) % 1536:
                raise ValueError("truncated padded fixture")
            compact = bytearray()
            for start in range(0, len(block), 1536):
                if block[start + 400 : start + 1536] != padding:
                    raise ValueError("archived padding must contain only zeros")
                compact += block[start : start + 400]
            output_hash.update(compact)
            target.write(compact)
    if source_hash.hexdigest() != expected:
        raise ValueError("archived fixture fingerprint mismatch")
    return {"sha256": output_hash.hexdigest(), "bytes": output.stat().st_size}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("padded", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    manifest = json.loads((args.padded / "fixture.json").read_text())
    assert manifest["fixture"]["dimensions"] == 384
    args.output.mkdir(parents=True, exist_ok=False)
    files = {
        name: transform(args.padded / name, args.output / name, info["sha256"])
        for name, info in manifest["files"].items()
    }
    fixture = {
        "padded_reference": manifest,
        "dimensions": 100,
        "metric": "cosine",
        "encoding": "little-endian Float32, original coordinates only",
        "files": files,
    }
    (args.output / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")


if __name__ == "__main__":
    main()
