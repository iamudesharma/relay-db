#!/usr/bin/env python3
"""Exercise a standalone release binary against disposable directories."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile


def release_smoke(binary: Path) -> None:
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
        root = Path(temp) / "live"
        archive = Path(temp) / "archive"
        restored = Path(temp) / "restored"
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
        assert run(root, "doctor")["ok"]
        assert run(root, "backup", str(archive))["backed_up"]
        assert run(restored, "restore", str(archive))["restored"]
        document = run(restored, *lookup, token=token)
        assert document["body"]["message"] == "release smoke"
        assert document == before


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    release_smoke(parser.parse_args().binary)
    print("Release CLI smoke passed")
