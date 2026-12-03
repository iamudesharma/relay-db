"""Pin the current Rust workspace, client sources and reproduction drivers for a Phase 10 run."""
import argparse
import gzip
import hashlib
import io
import json
import subprocess
import tarfile
from pathlib import Path


def freeze(destination):
    root = Path.cwd()
    destination.mkdir(parents=True, exist_ok=False)
    files = {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "LICENSE", "README.md"}
    entries = subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "--",
        "crates", "experiments/native-storage", "scripts", "sdks", "examples",
        "docs/benchmarks/phase10-vector-fulltext/customer/retail-holdout.json"], text=True)
    for path in entries.splitlines():
        p = Path(path)
        if p.is_file() and not {"__pycache__", ".venv", "target", ".dart_tool", "node_modules"}.intersection(p.parts):
            files.add(path)
    hashes = {}
    archive = destination / "source.tar.gz"
    with archive.open("xb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w") as t:
            for filename in sorted(files):
                p = root / filename
                data = p.read_bytes()
                hashes[filename] = hashlib.sha256(data).hexdigest()
                info = tarfile.TarInfo(filename)
                info.mode = 0o755 if p.stat().st_mode & 0o111 else 0o644
                info.size = len(data)
                t.addfile(info, io.BytesIO(data))
    for filename, digest in hashes.items():
        if hashlib.sha256((root / filename).read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"source changed while archiving: {filename}")
    inventory = {"head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                 "archive_sha256": hashlib.sha256(archive.read_bytes()).hexdigest(), "files": hashes}
    (destination / "source.json").write_text(json.dumps(inventory, indent=2) + "\n")
    print(inventory["archive_sha256"], len(files), "inventoried files")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    freeze(parser.parse_args().destination)
