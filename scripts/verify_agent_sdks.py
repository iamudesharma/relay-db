#!/usr/bin/env python3
"""Verify the Python, JS/TS and Dart SDKs on the agent application's same SQLite fixture."""

import argparse
from pathlib import Path
import subprocess
import sys

from benchmark_agent_ecosystem import CLEAN_ENV, PREFIX, database, request


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    with database(str(args.binary.resolve())) as (origin, _, writer, reader):
        request(origin, writer, "/v1/agent/tools/" + PREFIX + "record_mutate", {
            "collection": "knowledge",
            "idempotency_key": "sdk-fixture",
            "mutations": [{"op": "insert", "document": {"id": "txn-1", "body": {"epoch": 1}}}],
        })
        env = {
            **CLEAN_ENV,
            "RELAYDB_URL": origin,
            "RELAYDB_API_KEY": reader,
            "PYTHONPATH": str(root / "sdks/python"),
        }
        fixtures = [
            ("Python", [sys.executable, "tests/agent.py"], root / "sdks/python"),
            ("JavaScript", ["node", "test/agent.js"], root / "sdks/javascript"),
            ("TypeScript", ["tsc", "--strict", "--noEmit", "--module", "nodenext", "--target", "es2022",
                            "test/types.mts"], root / "sdks/javascript"),
            ("Dart", ["dart", "--enable-asserts", "test/agent.dart"], root / "sdks/dart"),
        ]
        for label, command, cwd in fixtures:
            subprocess.run(command, cwd=cwd, env=env, timeout=30, check=True)
            print(f"{label} passed", flush=True)
