#!/usr/bin/env python3
"""Compare CPython and Dart FFI with the remote Python SDK on one SQLite server."""

import argparse
import asyncio
import ctypes
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from benchmark_agent_ecosystem import database, request
from relaydb import RelayClient


def python_bridge(library):
    shim = ctypes.CDLL(str(library))
    bridge = shim.relaydb_probe_json
    bridge.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    bridge.restype = ctypes.c_void_p
    release = shim.relaydb_probe_free
    release.argtypes = [ctypes.c_void_p]
    release.restype = None

    def call(payload):
        data = json.dumps(payload).encode()
        buffer = ctypes.create_string_buffer(data)
        result = bridge(buffer, len(data))
        if not result:
            raise RuntimeError("native probe returned null")
        try:
            return json.loads(ctypes.string_at(result))
        finally:
            release(result)

    return call


def dart_bridge(library):
    script = Path(__file__).resolve().parents[1] / "sdks/dart/tool/native_binding_probe.dart"

    def call(payload):
        result = subprocess.run(
            ["dart", str(script), str(library)], input=json.dumps(payload) + "\n",
            capture_output=True, text=True, timeout=20, check=True,
        )
        return json.loads(result.stdout)

    return call


def flutter_probe(library, origin, token):
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="relaydb-flutter-") as temporary:
        project = Path(temporary)
        tests = project / "test"
        tests.mkdir()
        shutil.copy2(root / "sdks/dart/tool/native_binding_probe.dart", tests)
        (project / "pubspec.yaml").write_text(
            """name: relaydb_native_fixture
publish_to: none
environment:
  sdk: ^3.13.0
dependencies:
  flutter:
    sdk: flutter
dev_dependencies:
  flutter_test:
    sdk: flutter
""", encoding="utf-8")
        (tests / "bridge_test.dart").write_text(
            """
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'package:flutter_test/flutter_test.dart';
import 'native_binding_probe.dart';

void main() {
  test('remote Rust FFI keeps the SQLite scope in the Flutter host', () async {
    final library = Platform.environment['RELAYDB_FFI_LIBRARY']!;
    Future<Map<String, dynamic>> bridge(Map<String, dynamic> args) async {
      final payload = jsonEncode({
        'endpoint': Platform.environment['RELAYDB_URL'],
        'credential': Platform.environment['RELAYDB_API_KEY'],
        ...args,
      });
      return jsonDecode(await Isolate.run(() => invokeNativeProbe(library, payload)))
          as Map<String, dynamic>;
    }
    final tools = ((await bridge({}))['value']['tools'] as List)
        .map((tool) => tool['name']);
    expect(tools, contains('relaydb_v1_record_get'));
    expect(tools, isNot(contains('relaydb_v1_record_mutate')));
    final read = await bridge({
      'tool': 'relaydb_v1_record_get',
      'arguments': {'collection': 'notes', 'id': 'one'},
    });
    expect(read['value']['result']['body']['value'], 7);
    expect(read['value']['evidence'][0]['id'], 'one');
    final denied = await bridge({'tool': 'relaydb_v1_record_mutate', 'arguments': {}});
    expect(denied['error'], {'code': 'FORBIDDEN', 'status': 403});
  });
}
""", encoding="utf-8")
        env = {**os.environ, "FLUTTER_SUPPRESS_ANALYTICS": "true", "CI": "true"}
        subprocess.run(["flutter", "pub", "get", "--offline"], env=env, cwd=project,
                       check=True, timeout=90)
        env.update(RELAYDB_URL=origin, RELAYDB_API_KEY=token, RELAYDB_FFI_LIBRARY=str(library))
        subprocess.run(["flutter", "test", "--no-pub", "--reporter", "expanded"],
                       env=env, cwd=project, check=True, timeout=150)


def probe(binary, library, flutter):
    with database(binary) as (origin, _, writer, reader):
        request(origin, writer, "/v1/agent/tools/relaydb_v1_record_mutate", {
            "collection": "notes", "idempotency_key": "binding-1",
            "mutations": [{"op": "insert", "document": {"id": "one", "body": {"value": 7}}}],
        })
        granted = request(origin, reader, "/v1/agent/credentials", {"scopes": ["documents:read"]})
        token = granted["access_token"]
        client = RelayClient(origin, token)
        base = {"endpoint": origin, "credential": token}
        lookup = {"collection": "notes", "id": "one"}
        tool = "relaydb_v1_record_get"
        expected_capabilities = asyncio.run(client.capabilities())
        expected_lookup = asyncio.run(client.call_tool(tool, lookup))
        for language, native in (("CPython ctypes", python_bridge(library)),
                                  ("Dart FFI", dart_bridge(library))):
            assert native(base)["value"] == expected_capabilities
            assert native({**base, "tool": tool, "arguments": lookup})["value"] == expected_lookup
            denied = native({**base, "tool": "relaydb_v1_record_mutate", "arguments": {}})
            assert denied["error"] == {"code": "FORBIDDEN", "status": 403}
            assert native({**base, "credential": "invalid"})["error"]["status"] == 401
            impersonation = native({**base, "tool": tool, "arguments": {**lookup, "project": "another"}})
            assert impersonation["error"]["status"] == 400
            assert native({**base, "endpoint": "http://example.invalid"})["error"]["code"] == "INVALID_ENDPOINT"
            print(language + " passed discovery, evidence parity and scope tests", flush=True)
        if flutter:
            flutter_probe(library, origin, token)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("library", type=Path)
    parser.add_argument("--flutter", action="store_true", help="also use the installed Flutter test host")
    config = parser.parse_args()
    probe(str(config.binary.resolve()), config.library.resolve(), config.flutter)
