#!/usr/bin/env python3
"""Exercise a standalone release binary against disposable directories."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from verify_release_archive import SKILL_NAMES


def release_smoke(binary: Path, *, native_only: bool = False) -> None:
    binary = binary.resolve()
    clean_env = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}

    def run(root, *args, token=None, payload=None):
        env = dict(clean_env)
        if token is not None:
            env["RELAYDB_API_KEY"] = token
        result = subprocess.run(
            [str(binary), "--data-dir", str(root), *args],
            env=env,
            text=True,
            input=None if payload is None else json.dumps(payload),
            capture_output=True,
            timeout=20,
            check=True,
        )
        return json.loads(result.stdout)

    with tempfile.TemporaryDirectory(prefix="relaydb-release-") as temp:
        isolated_profile = Path(temp) / "home"
        isolated_profile.mkdir()
        clean_env.update(HOME=str(isolated_profile), USERPROFILE=str(isolated_profile))
        root = Path(temp) / "live"
        archive = Path(temp) / "archive"
        restored = Path(temp) / "restored"
        clients = run(root, "agent", "list-clients")
        assert clients["portable"]["id"] == "portable"
        assert {client["id"] for client in clients["clients"]} == {"codex", "claude-code", "cursor", "opencode"}
        project = Path(temp) / "agent project"
        project.mkdir()
        profile = ("--client", "portable", "--project", str(project))
        assert run(root, "agent", "install", *profile, "--dry-run")["changed"]
        assert not list(project.iterdir())
        assert run(root, "agent", "install", *profile)["changed"]
        assert not run(root, "agent", "install", *profile)["changed"]
        config = project / ".relaydb" / "mcp.json"
        skills = project / ".agents" / "skills"
        assert json.loads(config.read_text(encoding="utf-8")) == run(root, "agent", "config")
        assert {skill.parent.name for skill in skills.glob("*/SKILL.md")} == SKILL_NAMES
        assert run(root, "agent", "uninstall", *profile)["changed"]
        assert not config.exists() and not list(skills.glob("*/SKILL.md"))
        assert run(root, "init", "--shards", "2")["shards"] == [1, 2]
        token = run(root, "tenant-create", "smoke")["api_key"]
        payload = [{
            "op": "insert",
            "collection": "notes",
            "document": {"id": "one", "body": {"message": "release smoke"}},
        }]
        write = ("transact", "--idempotency-key", "once")
        lookup = ("get", "notes", "one", "--versioned")
        run(root, *write, token=token, payload=payload)
        before = run(root, *lookup, token=token)
        run(root, *write, token=token, payload=payload)
        assert run(root, *lookup, token=token) == before
        if native_only:
            assert run(root, "status")["sqlite_durability"] is None
            assert (root / "catalog.native").is_file() and not (root / "catalog.db").exists()
        else:
            assert run(root, "doctor")["ok"]
        assert run(root, "backup", str(archive))["backed_up"]
        assert run(restored, "restore", str(archive))["restored"]
        document = run(restored, *lookup, token=token)
        assert document["body"]["message"] == "release smoke"
        assert document == before
        if native_only:
            manifest = json.loads((archive / "backup-manifest.json").read_text(encoding="utf-8"))
            assert manifest["format"] == 4 and (archive / "catalog.archive").is_file()
            assert (restored / "catalog.native").is_file() and not (restored / "catalog.db").exists()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--native-only", action="store_true", help="use the experimental Native standalone smoke")
    args = parser.parse_args()
    release_smoke(args.binary, native_only=args.native_only)
    print("Release CLI smoke passed")
