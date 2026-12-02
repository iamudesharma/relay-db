#!/usr/bin/env python3
"""Exercise the two historical Native archive formats with the original CLI."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def inventory(root):
    return {
        str(path.relative_to(root)): digest(path)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def run(binary, root, flags, command, *, key=None, data=None, rejection=None):
    environment = os.environ.copy()
    environment.pop("RELAYDB_API_KEY", None)
    if key is not None:
        environment["RELAYDB_API_KEY"] = key
    result = subprocess.run(
        [str(binary), "--data-dir", str(root), *flags, *command],
        input=json.dumps(data) if data is not None else "",
        capture_output=True,
        text=True,
        env=environment,
        check=False,
        timeout=60,
    )
    if rejection is not None:
        if result.returncode == 0:
            raise RuntimeError(f"denied {command[0]} succeeded")
        message = json.loads(result.stderr)["error"]["message"]
        if rejection not in message:
            raise RuntimeError(f"{command[0]} failed for an unexpected reason")
        return message
    if result.returncode != 0:
        raise RuntimeError(f"{binary.name} {command[0]} exited {result.returncode}")
    return json.loads(result.stdout)


def exercise(frozen, compatibility, native, parent, shared):
    parent.mkdir()
    live, archive, converted, modern_archive, restored = (
        parent / name for name in ("live", "archive", "converted", "modern", "restored")
    )
    layout = ["--global-wal"] if shared else []
    flags = ["--native-storage", *layout]
    command = ["get", "notes", "archived"]
    mutation = [{
        "op": "insert",
        "collection": "notes",
        "document": {"id": "archived", "body": {"source": "legacy"}},
    }]
    run(frozen, live, flags, ["init", "--shards", "2"])
    key = run(frozen, live, flags, ["tenant-create", "fixture"])["api_key"]
    revoke = run(frozen, live, flags, ["credential-issue", "--role", "reader",
                                     "fixture", "default"])
    run(frozen, live, flags, ["credential-revoke", revoke["credential_id"]])
    receipt = run(frozen, live, flags, ["transact", "--idempotency-key", "original"],
                  key=key, data=mutation)
    original = run(frozen, live, flags, command, key=key)
    run(frozen, live, flags, ["backup", str(archive)])
    format_version = json.loads((archive / "backup-manifest.json").read_text())["format"]
    assert format_version == (3 if shared else 2)
    source_before = inventory(archive)
    live_rejection = run(compatibility, live, flags, command, key=key,
                         rejection="offline native catalog conversion is required")
    assert (live / "catalog.db").is_file()
    assert not (live / "catalog.native").exists()
    incompatible = run(native, parent / "incompatible", [], ["restore", str(archive)],
                       rejection="this archive requires a build with SQLite compatibility")
    assert not (parent / "incompatible").exists()
    run(compatibility, converted, ["--native-storage"], ["convert-backup", str(archive)])
    assert inventory(archive) == source_before
    assert run(native, converted, layout, command, key=key) == original
    run(native, converted, layout, command, key=revoke["api_key"],
        rejection="authentication failed")
    assert run(native, converted, layout, ["transact", "--idempotency-key", "original"],
               key=key, data=mutation) == receipt
    run(native, converted, layout, ["backup", str(modern_archive)])
    assert json.loads((modern_archive / "backup-manifest.json").read_text())["format"] == 4
    run(native, restored, [], ["restore", str(modern_archive)])
    assert run(native, restored, layout, command, key=key) == original
    run(native, restored, layout, command, key=revoke["api_key"],
        rejection="authentication failed")
    for directory in (converted, modern_archive, restored):
        for path in directory.rglob("*"):
            if path.is_file():
                with path.open("rb") as file:
                    assert file.read(16) != b"SQLite format 3\x00", path
    return {
        "source_archive_format": format_version,
        "current_archive_format": 4,
        "source_archive_sha256": source_before,
        "sqlite_free_restored_files": sorted(inventory(restored)),
        "durability": "global" if shared else "independent",
        "native_only_legacy_restore_error": incompatible,
        "legacy_live_root_open_error": live_rejection,
        "archive_unchanged_by_conversion": True,
        "credential_revocation_preserved": True,
        "original_receipt_preserved": True,
        "restored_document_verified": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("frozen", "compatibility", "native"):
        parser.add_argument(f"--{name}", required=True, type=lambda path: Path(path).resolve())
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="relay-legacy-native-archive-") as directory:
        root = Path(directory)
        evidence = {
            "executables": {
                name: {"path": str(path), "sha256": digest(path)}
                for name, path in vars(args).items()
            },
            "cases": [
                exercise(args.frozen, args.compatibility, args.native, root / case, shared)
                for case, shared in (("independent", False), ("global", True))
            ],
        }
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
