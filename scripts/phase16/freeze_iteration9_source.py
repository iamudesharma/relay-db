"""Capture reproducible source and check the protected Native boundaries."""

import argparse
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import tarfile


def sha(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def git(directory, *arguments):
    return subprocess.check_output(["git", *arguments], cwd=directory)


def freeze(root, baseline, output, name):
    previous = json.loads((baseline / f"{name}.json").read_text())
    candidates = set(previous["files"])
    for path in git(root, "ls-files", "-z", "--others", "--exclude-standard").decode().split("\0"):
        p = Path(path)
        if p.parts and p.parts[0] in {"crates", "experiments", "scripts", "src", "tests", "web"}:
            if p.suffix in {".rs", ".toml", ".sh", ".mjs", ".js", ".py", ".md", ".json"}:
                candidates.add(path)
    selected = sorted(f for f in candidates if (root / f).is_file() and not (root / f).is_symlink())
    archive = output / f"{name}.tar.gz"
    hashes = {f: sha(root / f) for f in selected}
    with archive.open("xb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w|") as package:
            for f in selected:
                item = package.gettarinfo(str(root / f), arcname=f)
                item.uid = item.gid = item.mtime = 0
                item.uname = item.gname = ""
                with (root / f).open("rb") as source:
                    package.addfile(item, source)
    assert all(sha(root / f) == digest for f, digest in hashes.items()), "source changed during snapshot"
    (output / f"{name}.json").write_text(json.dumps({
        "head": git(root, "rev-parse", "HEAD").decode().strip(),
        "archive_sha256": sha(archive),
        "files": hashes,
    }, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    baseline = root / "docs/benchmarks/phase16-parallel-iteration8/source"
    args.output.mkdir(parents=True)
    freeze(root, baseline, args.output, "relaydb")
    freeze(root.parent / "voice-duplex", baseline, args.output, "voice-duplex")
    protected = json.loads((baseline / "protected-boundary.json").read_text())["paths"]
    paths = {path: sha(root / path) for path in protected}
    different = sorted(path for path in protected if paths[path] != protected[path])
    (args.output / "protected-boundary.json").write_text(json.dumps({
        "checked": len(paths), "matched": len(paths) - len(different),
        "different": different, "paths": paths,
    }, indent=2) + "\n")
    return int(bool(different))


if __name__ == "__main__":
    raise SystemExit(main())
