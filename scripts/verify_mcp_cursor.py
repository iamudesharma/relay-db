#!/usr/bin/env python3
"""Observe the installed Cursor macOS editor negotiating with an isolated RelayDB instance."""
import argparse
from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import plistlib
import re
import signal
import subprocess
import sys
import tempfile
import time

from verify_mcp_clients import command, environment, post, process


# Forward the actual server's stdio byte stream unchanged. The evidence file contains
# only negotiated versions and tool names, never credentials or database contents.
RECORDER = """import json, os, subprocess, sys, threading
child = subprocess.Popen([os.environ["PROBE_BINARY"], *sys.argv[1:]],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE)

def forward_requests():
    for line in sys.stdin.buffer:
        child.stdin.write(line)
        child.stdin.flush()
    child.stdin.close()

threading.Thread(target=forward_requests, daemon=True).start()
for line in child.stdout:
    result = json.loads(line).get("result", {})
    event = None
    if isinstance(result, dict) and "protocolVersion" in result:
        event = {"protocol": result["protocolVersion"]}
    if isinstance(result, dict) and "tools" in result:
        event = {"tools": [tool["name"] for tool in result["tools"]]}
    if event is not None:
        with open(os.environ["PROBE_OBSERVATIONS"], "a") as file:
            print(json.dumps(event), file=file)
    sys.stdout.buffer.write(line)
    sys.stdout.buffer.flush()
sys.exit(child.wait())
"""

# Running as an extension test keeps the workspace disposable and lets Cursor drive
# its own built-in MCP extension. No calls are made to a hosted agent or LLM.
EXTENSION_TEST = """const vscode = require('vscode');
const fs = require('node:fs');
exports.run = async () => {
    const fixture = process.env.RELAYDB_CURSOR_TEST_CA;
    const origin = process.env.RELAYDB_CURSOR_TEST_ORIGIN;
    const trace = process.env.RELAYDB_CURSOR_TEST_NET_TRACE;
    const modulePath = process.env.RELAYDB_CURSOR_TEST_UNDICI;
    if (origin && trace) {
        const dispatcher = fixture && modulePath
            ? new (require(modulePath).Agent)({
                connect: { ca: fs.readFileSync(fixture, 'utf8'), rejectUnauthorized: true },
            })
            : undefined;
        const request = globalThis.fetch;
        globalThis.fetch = async (input, init) => {
            const matchesFixture = String(input?.url ?? input).startsWith(origin + '/');
            try {
                return await request(input, matchesFixture && dispatcher ? { ...init, dispatcher } : init);
            } catch (error) {
                if (matchesFixture) {
                    const candidate = error.cause?.code ?? error.code;
                    if (typeof candidate === 'string' && /^[A-Z0-9_]{1,80}$/.test(candidate)) {
                        fs.appendFileSync(trace, candidate + '\\n', { mode: 0o600 });
                    }
                }
                throw error;
            }
        };
    }
    const extension = vscode.extensions.getExtension('anysphere.cursor-mcp');
    await extension.activate();
    await new Promise(resolve => setTimeout(resolve, 40000));
};
"""


@contextmanager
def editor_session(app, env, root, workspace):
    directory = root / "user-data"
    (directory / "User").mkdir(parents=True)
    (directory / "User/settings.json").write_text(json.dumps({
        "telemetry.telemetryLevel": "off",
        "update.mode": "none",
        "extensions.autoCheckUpdates": False,
        "security.workspace.trust.enabled": False,
        "workbench.startupEditor": "none",
        "window.restoreWindows": "none",
    }))
    extensions = root / "extensions"
    extensions.mkdir()
    probe = root / "extension-test"
    probe.mkdir()
    (probe / "package.json").write_text(json.dumps({
        "name": "relaydb-probe", "version": "0.0.1", "publisher": "local",
        "engines": {"vscode": "^1.43.0"},
    }))
    (probe / "test.js").write_text(EXTENSION_TEST)
    args = [app / "Contents/MacOS/Cursor", f"--user-data-dir={directory}",
            f"--extensions-dir={extensions}", f"--extensionDevelopmentPath={probe}",
            f"--extensionTestsPath={probe / 'test.js'}", "--disable-updates",
            "--skip-welcome", "--skip-release-notes", "--disable-telemetry",
            "--disable-workspace-trust", "--use-inmemory-secretstorage",
            "--disable-gpu", workspace]
    with (root / "cursor.log").open("wb") as log:
        cursor = subprocess.Popen(args, cwd=workspace, env=env, start_new_session=True,
                                  stdout=log, stderr=log)
    try:
        yield cursor
    finally:
        # This process group belongs exclusively to the temporary editor profile.
        if cursor.poll() is None:
            os.killpg(cursor.pid, signal.SIGTERM)
            try:
                cursor.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(cursor.pid, signal.SIGKILL)
                cursor.wait(timeout=5)


def editor_probe(app, binary, env, root, workspace):
    directory = root / "user-data"
    shim_dir = root / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "relaydb"
    shim.write_text(f"#!{sys.executable}\n" + RECORDER.replace('os.environ["PROBE_BINARY"]',repr(str(binary))).replace('os.environ["PROBE_OBSERVATIONS"]',repr(str(root / "discovery.jsonl"))))
    shim.chmod(0o700)
    capture = root / "discovery.jsonl"
    env = dict(env, PROBE_BINARY=str(binary), PROBE_OBSERVATIONS=str(capture),
               PATH=f"{shim_dir}{os.pathsep}{env['PATH']}")
    with editor_session(app, env, root, workspace) as cursor:
        until = time.monotonic() + 55
        while time.monotonic() < until and cursor.poll() is None:
            if capture.exists() and "relaydb_v1_info" in capture.read_text():
                break
            time.sleep(0.5)
    observed = {}
    if capture.exists():
        for line in capture.read_text().splitlines():
            observed.update(json.loads(line))
    expected = {"relaydb_v1_info", "relaydb_v1_health"}
    if not observed.get("protocol") or set(observed.get("tools", [])) != expected:
        logs = list((directory / "logs").rglob("mcp-server-user-relaydb.log"))
        kinds = {
            kind: any(kind in path.read_text(errors="replace").lower() for path in logs)
            for kind in ("starting", "connected", "error", "timed out", "no such file", "permission denied", "traceback", "failed")
        }
        raise RuntimeError(f"unexpected Cursor discovery {observed!r} (editor exit {cursor.returncode}, server log present={bool(logs)}, indicators={kinds})")
    with (app / "Contents/Info.plist").open("rb") as file:
        observed["version"] = plistlib.load(file)["CFBundleShortVersionString"]
    return observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--app", type=Path, default=Path("/Applications/Cursor.app"))
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    app = args.app.resolve(strict=True)
    # Chromium uses Unix sockets beneath the profile. Keep this macOS path short.
    with tempfile.TemporaryDirectory(prefix="relaydb-cursor-", dir="/private/tmp") as temporary:
        root = Path(temporary).resolve()
        env = environment(root, binary)
        workspace = root / "workspace"
        workspace.mkdir()
        data = root / "sqlite"
        command([binary, "--data-dir", data, "init", "--shards", "1"], env, workspace)
        partition = command([binary, "--data-dir", data, "tenant-create", "probe"], env, workspace)
        key = json.loads(partition.stdout)["api_key"]
        with process([binary, "--data-dir", data, "serve", "--listen", "127.0.0.1:0"],
                     env, workspace, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as db:
            match = re.search(r"listening on (127\.0\.0\.1:\d+)", db.stderr.readline())
            if not match:
                raise RuntimeError("temporary SQLite service failed to bind")
            conn = http.client.HTTPConnection(match[1], timeout=5)
            try:
                token = post(conn, "/v1/agent/credentials", key, {"scopes": ["operations:read"]})["access_token"]
            finally:
                conn.close()
            env.update(RELAYDB_API_KEY=token, RELAYDB_URL="http://" + match[1])
            command([binary, "agent", "install", "--client", "cursor", "--scope", "user"], env, workspace)
            result = editor_probe(app, binary, env, root, workspace)
            print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
