#!/usr/bin/env python3
"""Package and smoke-test a release executable on the build host."""

import argparse
import hashlib
from pathlib import Path
import stat
import subprocess
import tempfile
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from verify_release import release_smoke


def package(binary: Path, target: str, output: Path) -> Path:
    root = Path(__file__).resolve().parent.parent
    binary = binary.resolve()
    version_line = subprocess.check_output([str(binary), "--version"], text=True, timeout=10)
    version = version_line.strip().removeprefix("relaydb ")
    if not version or any(char not in "0123456789.-+abcdefghijklmnopqrstuvwxyz" for char in version):
        raise ValueError("unexpected CLI version")
    if not target or any(char not in "0123456789-_abcdefghijklmnopqrstuvwxyz" for char in target):
        raise ValueError("invalid Rust target name")
    name = f"relaydb-{version}-{target}"
    output.mkdir(parents=True, exist_ok=True)
    archive = output / f"{name}.zip"
    files = {binary.name: (binary, 0o755)}
    documentation = [
        root / name for name in ("LICENSE", "README.md", "TODO.md", "IMPLEMENTATION_STATUS.md")
    ]
    documentation += sorted(root.joinpath("docs").rglob("*.md"))
    documentation += sorted(root.joinpath("docs", "benchmarks").glob("*.csv"))
    documentation += sorted(root.joinpath("docs", "benchmarks").glob("*.json"))
    documentation.append(root / "examples" / "deployment" / "Caddyfile")
    files.update({path.relative_to(root).as_posix(): (path, 0o644) for path in documentation})
    with tempfile.TemporaryDirectory(prefix=".relaydb-package-", dir=output) as temporary:
        checked = Path(temporary) / archive.name
        with ZipFile(checked, "w") as bundle:
            for filename, (source, mode) in files.items():
                header = ZipInfo(filename)
                header.create_system = 3
                header.external_attr = (stat.S_IFREG | mode) << 16
                bundle.writestr(header, source.read_bytes(), compress_type=ZIP_DEFLATED)
        with ZipFile(checked) as bundle:
            if bundle.testzip() is not None:
                raise ValueError("archive CRC verification failed")
            unpacked = Path(temporary) / "unpacked"
            bundle.extractall(unpacked)
            cli = unpacked / binary.name
            cli.chmod(bundle.getinfo(binary.name).external_attr >> 16 & 0o777)
        release_smoke(cli)
        with checked.open("rb") as contents:
            digest = hashlib.file_digest(contents, "sha256").hexdigest()
        checksum = checked.with_suffix(".zip.sha256")
        checksum.write_text(f"{digest}  {archive.name}\n", encoding="utf-8")
        checked.replace(archive)
        checksum.replace(archive.with_suffix(".zip.sha256"))
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("target")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(package(args.binary, args.target, args.output))
