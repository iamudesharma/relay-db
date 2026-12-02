"""Archive first-party build and driver inputs, including uncommitted Rust modules."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    paths = {Path(n) for n in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml","LICENSE","README.md")}
    for name in ("relay-core","relay-storage-native","relay-protocol","relay-server","relay-cli","relay-client"):
        crate = Path("crates")/name
        paths.add(crate/"Cargo.toml")
        paths.update(p for p in crate.rglob("*.rs") if "target" not in p.parts)
    lab = Path("experiments/native-storage")
    paths.update([lab/"Cargo.toml",lab/"Cargo.lock"])
    for folder in ("src","examples","tests"):
        paths.update((lab/folder).rglob("*.rs"))
    paths.update(Path("scripts").glob("*.py"))
    for path in ("docs/benchmarks/phase8-4-native/coordinator_windows.py", "docs/benchmarks/phase8-5-native/*.py", "docs/benchmarks/phase9-graph/archive.py","docs/benchmarks/phase8-6-native/*.py",
                 "docs/benchmarks/phase8-6-native/operations/*.py","docs/benchmarks/phase8-6-native/operations/*.sh",
                 "sdks/python/relaydb/*.py","sdks/python/tests/*.py","sdks/python/pyproject.toml","sdks/python/uv.lock",
                 "sdks/javascript/*.*","sdks/javascript/test/*.*","sdks/dart/lib/*.dart","sdks/dart/test/*.dart",
                 "sdks/dart/pubspec.*"):
        paths.update(Path(".").glob(path))
    paths=sorted(p for p in paths if p.is_file())
    source = {}
    with args.output.open("xb") as out, gzip.GzipFile(fileobj=out, mode="wb", mtime=0, filename="") as packed:
        with tarfile.open(fileobj=packed,mode="w|") as archive:
            for p in paths:
                info = tarfile.TarInfo(str(p)); info.size = p.stat().st_size
                info.mode = 0o755 if p.stat().st_mode & 0o111 else 0o644
                with p.open("rb") as f:
                    source[str(p)]=hashlib.file_digest(f,"sha256").hexdigest()
                    f.seek(0)
                    archive.addfile(info,f)
    # Verify contents before publishing the manifest.
    with tarfile.open(args.output,"r:gz") as restored:
        verify={m.name:hashlib.file_digest(restored.extractfile(m),"sha256").hexdigest() for m in restored}
    if verify!=source:
        raise RuntimeError("source changed while archiving")
    with args.output.open("rb") as f:
        record={"head":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
                "archive_sha256":hashlib.file_digest(f,"sha256").hexdigest(),"files":source}
    print(json.dumps(record,indent=2))


if __name__=="__main__":
    main()
