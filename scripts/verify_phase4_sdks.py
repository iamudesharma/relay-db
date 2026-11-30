"""Verify live delivery and replay over restart with the Phase 4 SDKs."""

import argparse
import json
import os
from pathlib import Path
import select
import signal
import subprocess
from tempfile import TemporaryDirectory
import urllib.request

ROOT = Path(__file__).resolve().parent.parent


def line(process, pipe="stdout"):
    stream = getattr(process, pipe)
    if not select.select([stream], [], [], 20)[0]:
        raise TimeoutError(f"timed out awaiting {pipe}")
    data = stream.readline().strip()
    if not data:
        raise RuntimeError(f"process closed {pipe} (status {process.poll()})")
    return data


def change(record):
    return [{
        "op": "insert",
        "collection": "interop",
        "document": {"id": record, "body": {"record": record}},
    }]


def verify(binary, label, sdk_command):
    with TemporaryDirectory(prefix="relaydb-interop-") as directory:
        cli = [str(binary), "--data-dir", directory]
        subprocess.run([*cli, "init"], check=True, capture_output=True)
        credential = json.loads(subprocess.check_output([*cli, "tenant-create", label]))["api_key"]

        def server(address):
            process = subprocess.Popen(
                [*cli, "serve", "--listen", address],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
            )
            announced = line(process, "stderr").split()[-1]
            return process, announced

        process, address = server("127.0.0.1:0")
        endpoint = f"http://{address}"
        environment = {**os.environ, "RELAYDB_ENDPOINT": endpoint, "RELAYDB_API_KEY": credential}
        client = subprocess.Popen(
            sdk_command, cwd=ROOT, env=environment, stdout=subprocess.PIPE, text=True,
        )
        try:
            assert line(client) == "READY"
            body = {"version": 1, "request_id": "live", "command": {
                "op": "transact", "mutations": change("before-restart"),
            }}
            request = urllib.request.Request(
                f"{endpoint}/v1/command", data=json.dumps(body).encode(),
                headers={"Authorization": f"Bearer {credential}"},
            )
            with urllib.request.urlopen(request, timeout=8) as response:
                assert json.load(response)["result"]["committed"]
            assert line(client) == "before-restart"
            process.send_signal(signal.SIGINT)
            assert process.wait(timeout=10) == 0
            subprocess.run(
                [*cli, "transact"], env=environment, input=json.dumps(change("after-restart")),
                text=True, capture_output=True, check=True, timeout=8,
            )
            process, _ = server(address)
            assert line(client) == "after-restart"
            assert client.wait(timeout=8) == 0
            print(f"{label}: verified live delivery and replay after restart")
        finally:
            if client.poll() is None:
                client.terminate()
                client.wait(timeout=8)
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                process.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--relaydb", type=Path, default=ROOT / "target/debug/relaydb")
    parser.add_argument("--python", default="python3")
    parser.add_argument("--dart", default="dart")
    args = parser.parse_args()
    for label, command in (
        ("javascript", ["node", "sdks/javascript/test/reconnect.js"]),
        ("python", [args.python, "sdks/python/tests/reconnect.py"]),
        ("dart", [args.dart, "run", "sdks/dart/test/reconnect.dart"]),
    ):
        verify(args.relaydb.resolve(), label, command)
