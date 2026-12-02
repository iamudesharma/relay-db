#!/usr/bin/env python3
"""Install staged SDK packages and verify scoped reads against local SQLite."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import zipfile

from benchmark_agent_ecosystem import CLEAN_ENV, database, request
from package_macos_sdks import ROOT, run


def package_file(output, pattern):
    matches = list(output.glob(pattern))
    if len(matches) != 1:
        raise RuntimeError(f"Expected one SDK artifact matching {pattern}")
    return matches[0]


def extract(pack, destination):
    with tarfile.open(pack) as archive:
        archive.extractall(destination, filter="data")


def verify(binary, output, dart, flutter):
    run("shasum", "-a", "256", "--check", "SHA256SUMS", cwd=output)
    python_wheel = package_file(output, "*-py3-none-macosx_11_0_arm64.whl")
    portable_wheel = package_file(output, "*-py3-none-any.whl")
    flutter_pack = package_file(output, "relaydb_native-*.tar.gz")
    with tempfile.TemporaryDirectory(prefix="relaydb-sdk-verify-") as temporary:
        fixture = Path(temporary)
        extract(flutter_pack, fixture)
        extract(package_file(output, "relaydb_client-*.tar.gz"), fixture)
        extract(package_file(output, "relaydb_rust-*.tar.gz"), fixture)
        dart_dylib = fixture / "relaydb_native/native/librelaydb_native.dylib"
        with zipfile.ZipFile(python_wheel) as wheel:
            python_dylib = wheel.read("relaydb/_native/librelaydb_native.dylib")
        with dart_dylib.open("rb") as dylib:
            assert hashlib.file_digest(dylib, "sha256").digest() == hashlib.sha256(python_dylib).digest()

        env = {**CLEAN_ENV, "CI": "true", "FLUTTER_SUPPRESS_ANALYTICS": "true",
               "DART_SUPPRESS_ANALYTICS": "true", "NPM_CONFIG_CACHE": str(fixture / "npm-cache"),
               "CARGO_TARGET_DIR": str(ROOT / "target/macos-sdk-verify")}
        run("cargo", "check", "--offline", "--locked", "-p", "relay-client",
            cwd=fixture / "relaydb_rust", env=env)
        run("uv", "venv", "--offline", fixture / "python", env=env)
        python = fixture / "python/bin/python"
        run("uv", "pip", "install", "--offline", "--python", python, python_wheel, env=env)
        run("uv", "venv", "--offline", fixture / "python_portable", env=env)
        portable_python = fixture / "python_portable/bin/python"
        run("uv", "pip", "install", "--offline", "--python", portable_python, portable_wheel, env=env)
        scripts = fixture / "bin"
        scripts.mkdir()
        shutil.copy2(ROOT / "sdks/dart_native/test/agent_smoke.dart", scripts / "native_sdk.dart")
        shutil.copy2(ROOT / "sdks/dart/test/agent.dart", scripts / "dart_sdk.dart")
        (fixture / "pubspec.yaml").write_text(
            """name: relaydb_sdk_fixture
publish_to: none
environment:
  sdk: ^3.13.0
dependencies:
  relaydb_native:
    path: relaydb_native
  relaydb_client:
    path: relaydb_client
""", encoding="utf-8",
        )
        run(dart, "pub", "get", "--offline", cwd=fixture, env=env, timeout=90)
        run(dart, "analyze", "bin", cwd=fixture, env=env, timeout=90)
        run(dart, "build", "cli", "--target=bin/native_sdk.dart", "--output=compiled",
            cwd=fixture, env=env, timeout=90)
        (fixture / "package.json").write_text(json.dumps({"private": True, "type": "module"}), encoding="utf-8")
        run("npm", "install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund",
            "--no-package-lock", package_file(output, "relaydb-client-*.tgz"), cwd=fixture, env=env)
        (fixture / "sdk_test.mjs").write_text(
            '''import assert from "node:assert/strict";
import { RelayClient } from "relaydb-client";

const client = new RelayClient(process.env.RELAYDB_URL, process.env.RELAYDB_API_KEY);
const capabilities = await client.capabilities();
assert.equal(capabilities.backend, "sqlite");
assert.ok(capabilities.tools.some(({ name }) => name === "relaydb_v1_record_get"));
assert.ok(!capabilities.tools.some(({ name }) => name === "relaydb_v1_record_mutate"));
const result = await client.callTool("relaydb_v1_record_get", { collection: "knowledge", id: "txn-1" });
assert.equal(result.result.body.epoch, 1);
assert.equal(result.evidence[0].id, "txn-1");
await assert.rejects(client.callTool("relaydb_v1_record_mutate", {}), { code: "FORBIDDEN" });
console.log("Installed JavaScript SDK passed scoped SQLite smoke test");
''', encoding="utf-8",
        )
        (fixture / "sdk_types.mts").write_text(
            (ROOT / "sdks/javascript/test/types.mts").read_text(encoding="utf-8").replace(
                '"../index.js"', '"relaydb-client"',
            ), encoding="utf-8",
        )
        run("tsc", "--strict", "--noEmit", "--target", "es2022", "--module", "nodenext",
            "sdk_types.mts", cwd=fixture, env=env)

        with database(str(binary)) as (origin, _, writer, reader):
            request(origin, writer, "/v1/agent/tools/relaydb_v1_record_mutate", {
                "collection": "knowledge", "idempotency_key": "sdk-package-1",
                "mutations": [{"op": "insert", "document": {"id": "txn-1", "body": {"epoch": 1}}}],
            })
            granted = request(origin, reader, "/v1/agent/credentials", {"scopes": ["documents:read"]})
            env.update(RELAYDB_URL=origin, RELAYDB_API_KEY=granted["access_token"])
            run(python, "-I", ROOT / "sdks/python/tests/native.py", cwd=fixture, env=env, timeout=30)
            run(portable_python, "-I", ROOT / "sdks/python/tests/agent.py", cwd=fixture, env=env, timeout=30)
            run("node", "sdk_test.mjs", cwd=fixture, env=env, timeout=30)
            run(dart, "--enable-asserts", "run", "bin/dart_sdk.dart", cwd=fixture, env=env, timeout=30)
            run(dart, "run", "bin/native_sdk.dart", cwd=fixture, env=env, timeout=30)
            run(fixture / "compiled/bundle/bin/native_sdk", cwd=fixture, env=env, timeout=30)
            if flutter:
                verify_flutter(fixture, env, flutter)
    print("Verified staged macOS SDK packages against disposable SQLite")


def verify_flutter(fixture, env, flutter):
    with (fixture / "pubspec.yaml").open("a", encoding="utf-8") as pubspec:
        pubspec.write("dev_dependencies:\n  flutter_test:\n    sdk: flutter\n")
    tests = fixture / "test"
    tests.mkdir()
    (tests / "sdk_test.dart").write_text(
        """import 'package:flutter_test/flutter_test.dart';
import '../bin/native_sdk.dart' as smoke;

void main() {
  test('Flutter loads the packaged Rust transport', smoke.main);
}
""", encoding="utf-8",
    )
    run(flutter, "pub", "get", "--offline", cwd=fixture, env=env, timeout=90)
    run(flutter, "test", "--no-pub", "--reporter", "expanded", cwd=fixture, env=env, timeout=120)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--packages", type=Path, default=ROOT / "dist/macos-sdks")
    parser.add_argument("--dart", default="dart")
    parser.add_argument("--flutter", help="path to Flutter for the optional native integration test")
    args = parser.parse_args()
    verify(args.binary.resolve(), args.packages.resolve(), args.dart, args.flutter)
