#!/usr/bin/env python3
"""Package and smoke-test a release executable on the build host."""

import argparse
import hashlib
import json
import stat
import subprocess
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from verify_release import release_smoke
from verify_release_archive import (
    MANIFEST,
    MAX_EXECUTABLE,
    archive_manifest,
    executable_name,
    release_name,
    verify_archive,
)


def package(binary: Path, target: str, output: Path, *, native_only: bool = False) -> Path:
    root = Path(__file__).resolve().parent.parent
    binary = binary.resolve()
    if binary.stat().st_size > MAX_EXECUTABLE:
        raise ValueError("release executable exceeds the size limit")
    version_line = subprocess.check_output(
        [str(binary), "--version"], text=True, timeout=10
    )
    version = version_line.strip().removeprefix("relaydb ")
    name = release_name(version, target)
    executable = executable_name(target)
    executable_bytes = binary.read_bytes()
    manifest = archive_manifest(version, target, executable_bytes)
    output.mkdir(parents=True, exist_ok=True)
    archive = output / name
    documentation = [
        root / name
        for name in (
            "LICENSE",
            "README.md",
            "AGENTS.md",
            "llms.txt",
            "llms-full.txt",
            "TODO.md",
            "IMPLEMENTATION_STATUS.md",
        )
    ]
    documentation += sorted(root.joinpath("docs").rglob("*.md"))
    documentation += sorted(root.joinpath("docs", "benchmarks").glob("*.csv"))
    documentation += sorted(root.joinpath("docs", "benchmarks").glob("*.json"))
    documentation += sorted(
        root.joinpath("docs", "benchmarks", "agent-ecosystem").glob("*.json")
    )
    documentation += sorted(
        root.joinpath("docs", "benchmarks", "agent-ecosystem").glob("*.jsonl")
    )
    documentation += sorted(
        root.joinpath("crates", "relay-agent-install", "skills").rglob("*.md")
    )
    documentation.append(root / "examples" / "deployment" / "Caddyfile")
    documentation.append(root / "examples" / "deployment" / "server.json.example")
    with tempfile.TemporaryDirectory(
        prefix=".relaydb-package-", dir=output
    ) as temporary:
        checked = Path(temporary) / archive.name
        with ZipFile(checked, "w") as bundle:

            def append_file(filename, content, mode):
                header = ZipInfo(filename)
                header.create_system = 3
                header.external_attr = (stat.S_IFREG | mode) << 16
                bundle.writestr(header, content, compress_type=ZIP_DEFLATED)

            append_file(executable, executable_bytes, 0o755)
            append_file(
                MANIFEST, (json.dumps(manifest, sort_keys=True) + "\n").encode(), 0o644
            )
            for source in documentation:
                append_file(
                    source.relative_to(root).as_posix(), source.read_bytes(), 0o644
                )
        with checked.open("rb") as contents:
            digest = hashlib.file_digest(contents, "sha256").hexdigest()
        checksum = checked.with_suffix(".zip.sha256")
        checksum.write_text(
            f"{digest}  {archive.name}\n", encoding="ascii", newline="\n"
        )
        verify_archive(checked, target)
        with ZipFile(checked) as bundle:
            unpacked = Path(temporary) / "unpacked"
            cli = Path(bundle.extract(executable, unpacked))
            cli.chmod(bundle.getinfo(executable).external_attr >> 16 & 0o777)
        release_smoke(cli, native_only=native_only)
        checked.replace(archive)
        checksum.replace(archive.with_suffix(".zip.sha256"))
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("target")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--native-only", action="store_true", help="stage a local experimental Native-only archive")
    args = parser.parse_args()
    print(package(args.binary, args.target, args.output, native_only=args.native_only))
