"""Freeze the workspace sources used by the Phase 15 release and local probes."""

import argparse
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import subprocess
import tarfile


EXTENSIONS = {".rs", ".toml", ".lock", ".py", ".js", ".mjs", ".ts", ".dart", ".yaml", ".json", ".swift", ".html", ".css"}
FIXTURES = {"crates/relay-mcp/tests/fixtures/test-only-public.pem", "crates/relay-mcp/tests/fixtures/test-only-private.pem"}
PREFIXES = ("crates/", "sdks/", "experiments/native-storage/", "scripts/phase11/", "scripts/phase12/", "scripts/phase15/")
ROOT_FILES = {"Cargo.toml", "Cargo.lock", "LICENSE", "AGENTS.md", "scripts/verify_phase9.py", "scripts/verify_portable_agent.py"}


def freeze(output):
    output.mkdir(parents=True, exist_ok=False)
    entries = subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "-z"])
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    names = sorted(set(entries.decode().split("\0")))
    hashes = {}
    path = output / "source.tar.gz"
    with path.open("wb") as out, gzip.GzipFile(fileobj=out, mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as archive:
            for name in names:
                source = Path(name)
                if not (name in ROOT_FILES or name in FIXTURES or (name.startswith(PREFIXES) and (
                    source.suffix in EXTENSIONS or "/skills/" in name
                ))):
                    continue
                if not source.is_file() or source.is_symlink():
                    continue
                content = source.read_bytes()
                entry = tarfile.TarInfo(name)
                entry.size = len(content)
                entry.mode = 0o755 if source.stat().st_mode & 0o100 else 0o644
                archive.addfile(entry, io.BytesIO(content))
                hashes[name] = sha256(content).hexdigest()
    record = {"head": head, "archive_sha256": sha256(path.read_bytes()).hexdigest(), "files": hashes}
    (output / "source.json").write_text(json.dumps(record, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    freeze(parser.parse_args().output)
