#!/usr/bin/env python3
"""Verify storage exhaustion and retry on a small, dedicated Linux filesystem."""

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from verify_tls import await_port, stop


def verify(binary: Path, mount: Path):
    if not os.path.ismount(mount) or any(mount.iterdir()):
        raise ValueError("provide a newly mounted, empty test filesystem")
    capacity = os.statvfs(mount)
    if capacity.f_frsize * capacity.f_blocks > 64 * 1024 * 1024:
        raise ValueError("test filesystem exceeds 64 MiB")
    env = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}
    env.pop("HTTP_PROXY", None)
    env.pop("HTTPS_PROXY", None)
    binary = binary.resolve()
    with tempfile.TemporaryDirectory(prefix="relaydb-storage-", dir=mount) as temporary:
        root = Path(temporary)
        cli = [str(binary), "--data-dir", str(root / "db")]
        subprocess.run(cli + ["init"], env=env, check=True, capture_output=True, timeout=10)
        result = subprocess.check_output(cli + ["tenant-create", "storage"], env=env, timeout=10)
        token = json.loads(result)["api_key"]
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

        def command(op):
            payload = json.dumps({"version": 1, "request_id": "storage", "command": op}).encode()
            headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
            req = Request(f"http://127.0.0.1:{port}/v1/command", payload, headers)
            try:
                with urlopen(req, timeout=5) as response:
                    return response.status, json.load(response)
            except HTTPError as response:
                return response.code, json.load(response)

        with tempfile.TemporaryFile() as log:
            server = subprocess.Popen(cli + ["serve", "--listen", f"127.0.0.1:{port}"],
                                      env=env, stdout=log, stderr=log)
            try:
                await_port(port, server)
                assert command({"op": "event_head"})[0] == 200
                batch = {
                    "op": "transact",
                    "idempotency_key": "space-test",
                    "mutations": [
                        {"op": "insert", "collection": "notes", "document":
                         {"id": "first", "body": {"value": "small"}}},
                        {"op": "insert", "collection": "notes", "document":
                         {"id": "second", "body": {"value": "x" * (30 * 1024)}}},
                    ],
                }
                filler = root / "space-reservation"
                with filler.open("wb") as reservation:
                    available = os.statvfs(root)
                    free = available.f_bavail * available.f_frsize
                    os.posix_fallocate(reservation.fileno(), 0, free - available.f_frsize)
                try:
                    status, response = command(batch)
                    assert status == 507 and response["error"]["code"] == "STORAGE_FULL", (status, response)
                finally:
                    filler.unlink()
                lookup = {"op": "get", "collection": "notes", "id": "first"}
                assert command(lookup)[1]["result"] is None
                for _ in range(2):
                    assert command(batch)[1]["result"]["committed"]
                head = command({"op": "replay", "after": None, "limit": 8})
                assert [item["record_id"] for item in head[1]["result"]["events"]] == ["first", "second"]
            finally:
                stop(server)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("mount", type=Path)
    args = parser.parse_args()
    verify(args.binary, args.mount)
    print("Verified HTTP 507, atomic rollback and idempotent retry after reclaiming disk capacity")
