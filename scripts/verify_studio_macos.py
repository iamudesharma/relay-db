#!/usr/bin/env python3
"""Exercise the native Studio controls against a disposable local SQLite server."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlparse


HERE = Path(__file__).resolve().parent


def command(args, **kwargs):
    return subprocess.run(
        args, text=True, capture_output=True, timeout=30, check=True, **kwargs
    ).stdout


@contextmanager
def running(args, *, stdout, stderr, env, stop):
    process = subprocess.Popen(args, stdout=stdout, stderr=stderr, env=env)
    try:
        yield process
    finally:
        if process.poll() is None:
            process.send_signal(stop)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def wait_for(predicate, message):
    for _ in range(100):
        result = predicate()
        if result:
            return result
        time.sleep(0.1)
    raise RuntimeError(message)


def origins(log):
    endpoints = {}
    for line in log.read_text().splitlines():
        if line.startswith("RelayDB listening on "):
            endpoints["agentOrigin"] = "http://" + line.split()[-1]
        if line.startswith("Studio operator listening on "):
            endpoint = urlparse(line.split()[-1])
            endpoints["operatorOrigin"] = f"{endpoint.scheme}://{endpoint.netloc}"
    return endpoints if len(endpoints) == 2 else None


def verify(relaydb, studio, memory=False, backend="sqlite"):
    env = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}
    with tempfile.TemporaryDirectory(prefix="relaydb-studio-qa-") as folder:
        root = Path(folder)
        archives = root / "archives"
        archives.mkdir(mode=0o700)
        base = [relaydb, "--data-dir", root / "db"]
        if backend == "native":
            base.append("--native-storage")
        command([*base, "init"], env=env)
        created = json.loads(command([*base, "tenant-create", "studio-qa"], env=env))
        docs = [
            {
                "op": "insert",
                "collection": "notes",
                "document": {"id": f"studio-doc-{i:02d}", "body": {"title": f"Studio note {i}"}},
            }
            for i in range(1, 10)
        ]
        command(
            [*base, "transact"],
            env={**env, "RELAYDB_API_KEY": created["api_key"]},
            input=json.dumps(docs),
        )
        reader = json.loads(command(
            [*base, "credential-issue", "studio-qa", "default", "--role", "reader",
             "--collection", "notes"],
            env=env,
        ))
        operator_key = "relaydb-operator-" + secrets.token_hex(32)
        driver = root / "studio-accessibility"
        cache = root / "module-cache"
        subprocess.run(
            ["xcrun", "swiftc", "-module-cache-path", cache,
             HERE / "studio_macos_accessibility.swift", "-o", driver],
            env=env,
            check=True,
        )
        log = root / "server.log"
        with log.open("wb") as stderr, running(
            [*base, "serve", "--listen", "127.0.0.1:0",
             "--studio-operator-listen", "127.0.0.1:0", "--studio-backup-dir", archives],
            stdout=subprocess.DEVNULL,
            stderr=stderr,
            env={**env, "RELAYDB_STUDIO_OPERATOR_KEY": operator_key},
            stop=signal.SIGINT,
        ):
            fixture = wait_for(lambda: origins(log), "Disposable Studio listeners did not start.")
            fixture.update({
                "agentKey": reader["api_key"],
                "operatorKey": operator_key,
                "readerId": reader["credential_id"],
                "backendLabel": "native" if backend == "native" else "SQLite",
            })
            if memory:
                writer = {**env, "RELAYDB_API_KEY": created["api_key"]}
                arguments = {"collection":"notes","scope":"shared"}
                original = {"category":"procedural","key":"release","text":"Original Studio decision",
                            "source":{"kind":"user","reference":"ADR-original"}}
                for request in (
                    {"op":"remember","id":"studio-memory","mutation_id":"v1","input":original},
                    {"op":"correct","id":"studio-memory","mutation_id":"v2","expected_version":1,
                     "input":{**original,"text":"Corrected Studio decision","classification":"correction",
                              "source":{"kind":"user","reference":"ADR-corrected"}}},
                ):
                    command([relaydb,"--url",fixture["agentOrigin"],"call","relaydb_v1_persistent_memory_write",
                             "--args",json.dumps({**arguments,"request":request})],env=writer)
                fixture["memoryId"] = "studio-memory"
            with running([studio], stdout=subprocess.DEVNULL, stderr=stderr,
                         env=env, stop=signal.SIGTERM) as app:
                subprocess.run(
                    [driver, str(app.pid)], input=json.dumps(fixture), text=True, timeout=100,
                    env=env, check=True,
                )
            manifest = wait_for(
                lambda: next(archives.glob("*/backup-manifest.json"), None),
                "The confirmed backup did not create an archive manifest.",
            )
            catalog = "catalog.archive" if backend == "native" else "catalog.db"
            assert manifest.with_name(catalog).is_file()
            print(f"{backend} archive catalog verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relaydb", type=Path, default=HERE.parent / "target/release/relaydb")
    parser.add_argument(
        "--bundle", type=Path,
        default=HERE.parent / "dist/studio-macos/RelayDB Studio.app",
    )
    parser.add_argument("--studio", type=Path, help="use a prebuilt native executable")
    parser.add_argument("--memory", action="store_true", help="exercise the persistent memory inspector")
    parser.add_argument("--backend", choices=("sqlite", "native"), default="sqlite")
    args = parser.parse_args()
    studio = args.studio.resolve() if args.studio else args.bundle.resolve() / "Contents/MacOS/relaydb-studio"
    verify(args.relaydb.resolve(), studio, args.memory, args.backend)
