#!/usr/bin/env python3
"""Probe installed MCP clients and the OAuth transport with an isolated SQLite database."""

import argparse
import base64
import contextlib
import hashlib
import http.client
import json
import math
import os
import platform
import queue
import re
import shutil
import socket
import statistics
import subprocess as sp
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit


def command(argv, env, cwd, check=True):
    return sp.run(
        argv, cwd=cwd, env=env, check=check, timeout=45, text=True, capture_output=True
    )


@contextlib.contextmanager
def process(argv, env, cwd, **kwargs):
    with sp.Popen(argv, cwd=cwd, env=env, text=True, **kwargs) as proc:
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except sp.TimeoutExpired:
                proc.kill()


def environment(root, binary):
    env = {"PATH": f"{binary.parent}{os.pathsep}{os.defpath}", "LANG": "en_US.UTF-8"}
    if os.name == "nt":
        # CreateProcess and Windows TLS require these operating-system paths.
        env.update({
            name: os.environ[name]
            for name in ("SYSTEMROOT", "WINDIR", "COMSPEC")
            if name in os.environ
        })
    for key in (
        "HOME",
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "TMPDIR",
    ):
        directory = root / key.lower()
        directory.mkdir()
        env[key] = str(directory)
    env.update(
        {
            "DISABLE_TELEMETRY": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "OPENCODE_DISABLE_MODELS_FETCH": "1",
            "OPENCODE_DISABLE_AUTOUPDATE": "1",
        }
    )
    return env


def codex_probe(client, env, cwd):
    with process(
        [client, "app-server", "--stdio"],
        env,
        cwd,
        stdin=sp.PIPE,
        stdout=sp.PIPE,
        stderr=sp.DEVNULL,
    ) as proc:
        events = queue.Queue()

        def reader():
            for line in proc.stdout:
                events.put(json.loads(line))
            events.put(None)

        threading.Thread(target=reader, daemon=True).start()

        def write(message):
            proc.stdin.write(json.dumps(message) + "\n")
            proc.stdin.flush()

        def rpc(idx, method, params):
            write({"id": idx, "method": method, "params": params})
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                msg = events.get(timeout=max(0.01, deadline - time.monotonic()))
                if msg is None:
                    raise RuntimeError("Codex exited")
                if msg.get("id") == idx:
                    if "error" in msg:
                        raise RuntimeError(
                            f"{method} failed with {msg['error']['code']}"
                        )
                    return msg["result"]
            raise TimeoutError(method)

        rpc(1, "initialize", {"clientInfo": {"name": "relaydb-probe", "version": "1"}})
        write({"method": "initialized"})
        data = rpc(2, "mcpServerStatus/list", {})["data"]
        server = next(row for row in data if row["name"] == "relaydb")
        assert set(server["tools"]) == {"relaydb_v1_info", "relaydb_v1_health"}, list(
            server["tools"]
        )
        result = rpc(
            3,
            "mcpServer/resource/read",
            {"server": "relaydb", "uri": "relaydb://v1/capabilities"},
        )
        capabilities = json.loads(result["contents"][0]["text"])
        assert capabilities["scopes"] == ["operations:read"]
        return {
            "tools": len(server["tools"]),
            "server_version": server.get("serverInfo", {}).get("version"),
            "authenticated_resource_read": True,
        }


def health_probe(client, env, cwd, name):
    args = [client, "mcp", "list"]
    if name == "opencode":
        args.append("--pure")
    result = command(args, env, cwd, check=False)
    status = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", result.stdout + result.stderr)
    if (
        result.returncode
        or not re.search(r"\bconnected\b", status, re.IGNORECASE)
        or re.search(
            r"\b(?:not connected|disconnected|failed)\b", status, re.IGNORECASE
        )
        or "relaydb" not in status.lower()
    ):
        raise RuntimeError(
            f"{name} health probe status {result.returncode}, connected marker absent"
        )
    return {"client_reported_connected": True}


def post(connection, path, token, payload, headers=None):
    connection.request(
        "POST",
        path,
        json.dumps(payload),
        {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + token,
            **(headers or {}),
        },
    )
    response = connection.getresponse()
    data = response.read()
    if response.status != 200:
        raise RuntimeError(f"{path} returned {response.status}")
    return json.loads(data)


def http_probe(env, cwd, binary, api_key, url, openssl):
    fixture = Path(__file__).resolve().parents[1] / "crates/relay-mcp/tests/fixtures"
    resource = "https://relaydb-probe.example/mcp"
    issuer = "https://issuer.example"
    config = cwd / "oauth.json"
    config.write_text(
        json.dumps(
            {
                "resource": resource,
                "issuer": issuer,
                "public_key_pem": (fixture / "test-only-public.pem").read_text(),
                "principals": [
                    {
                        "subject": "reader",
                        "client_id": "local-probe",
                        "credential_env": "RELAYDB_MCP_AGENT_PROBE",
                    }
                ],
            }
        )
    )
    now = int(time.time())

    def b64(data):
        return base64.urlsafe_b64encode(data).rstrip(b"=")

    def part(value):
        return b64(json.dumps(value, separators=(",", ":")).encode())

    body = (
        part({"alg": "RS256", "typ": "at+jwt"})
        + b"."
        + part(
            {
                "iss": issuer,
                "aud": resource,
                "sub": "reader",
                "client_id": "local-probe",
                "scope": "relaydb:access",
                "exp": now + 120,
                "iat": now,
                "jti": "probe",
            }
        )
    )
    signature = sp.run(
        [openssl, "dgst", "-sha256", "-sign", str(fixture / "test-only-private.pem")],
        input=body,
        capture_output=True,
        check=True,
    ).stdout
    jwt = (body + b"." + b64(signature)).decode()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    settings = {
        **env,
        "RELAYDB_MCP_OAUTH_CONFIG": str(config),
        "RELAYDB_MCP_AGENT_PROBE": api_key,
    }
    with process(
        [binary, "mcp", "http", "--listen", f"127.0.0.1:{port}"],
        settings,
        cwd,
        stdout=sp.DEVNULL,
        stderr=sp.PIPE,
    ) as proc:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError("HTTP gateway failed to start")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                time.sleep(0.05)
        upstream = http.client.HTTPConnection(urlsplit(url).netloc, timeout=8)
        mcp = http.client.HTTPConnection("127.0.0.1", port, timeout=8)
        meta = {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": {"name": "probe", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {},
        }
        headers = {
            "Host": "relaydb-probe.example",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2026-07-28",
            "Mcp-Method": "tools/call",
            "Mcp-Name": "relaydb_v1_info",
        }
        msg = {
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"_meta": meta, "name": "relaydb_v1_info", "arguments": {}},
        }
        samples = {"direct_http_us": [], "mcp_oauth_http_us": []}
        try:
            for index in range(31):
                start = time.perf_counter_ns()
                direct = post(upstream, "/v1/agent/tools/relaydb_v1_info", api_key, {})
                middle = time.perf_counter_ns()
                wrapped = post(mcp, "/mcp", jwt, {"id": index, **msg}, headers)
                end = time.perf_counter_ns()
                assert wrapped["result"]["structuredContent"] == direct
                if index:
                    samples["direct_http_us"].append((middle - start) / 1000)
                    samples["mcp_oauth_http_us"].append((end - middle) / 1000)
        finally:
            upstream.close()
            mcp.close()
    return {
        key: {
            "samples": len(nums),
            "p50": round(statistics.median(nums), 1),
            "p95": round(sorted(nums)[math.ceil(0.95 * len(nums)) - 1], 1),
        }
        for key, nums in samples.items()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    clients = {
        n: shutil.which(command_name)
        for n, command_name in (
            ("codex", "codex"),
            ("claude-code", "claude"),
            ("opencode", "opencode"),
        )
    }
    openssl = shutil.which("openssl")
    with tempfile.TemporaryDirectory(prefix="relaydb-agent-clients-") as directory:
        root = Path(directory).resolve()
        # Pin the tested binary across client subprocesses and concurrent workspace builds.
        bin_dir = root / "bin"
        bin_dir.mkdir()
        binary = Path(
            shutil.copy2(
                binary, bin_dir / ("relaydb.exe" if os.name == "nt" else "relaydb")
            )
        )
        env = environment(root, binary)
        data = root / "sqlite"
        command([binary, "--data-dir", data, "init", "--shards", "1"], env, root)
        partition_key = json.loads(
            command(
                [binary, "--data-dir", data, "tenant-create", "probe"], env, root
            ).stdout
        )["api_key"]
        with process(
            [binary, "--data-dir", data, "serve", "--listen", "127.0.0.1:0"],
            env,
            root,
            stdout=sp.DEVNULL,
            stderr=sp.PIPE,
        ) as server:
            match = re.search(
                r"listening on (127\.0\.0\.1:\d+)", server.stderr.readline()
            )
            if not match:
                raise RuntimeError("SQLite service failed to bind loopback")
            env["RELAYDB_URL"] = "http://" + match[1]
            connection = http.client.HTTPConnection(match[1], timeout=10)
            try:
                scoped = post(
                    connection,
                    "/v1/agent/credentials",
                    partition_key,
                    {"scopes": ["operations:read"]},
                )["access_token"]
            finally:
                connection.close()
            env["RELAYDB_API_KEY"] = scoped
            digest = hashlib.sha256()
            with binary.open("rb") as executable:
                for chunk in iter(lambda: executable.read(1024 * 1024), b""):
                    digest.update(chunk)
            evidence = {
                "run": {
                    "utc": datetime.now(timezone.utc).isoformat(),
                    "machine": platform.machine(),
                    "system": platform.system(),
                    "binary_sha256": digest.hexdigest(),
                    "backend": "SQLite, one disposable shard",
                    "scope": "operations:read",
                    "profile": "provided CLI binary",
                    "http_workload": "30 paired warm info calls, loopback, no TLS or external IdP",
                }
            }
            for name, path in clients.items():
                if path is None:
                    evidence[name] = {"status": "not installed"}
                    continue
                version = command([path, "--version"], env, root).stdout.strip()
                try:
                    flags = (
                        ["--opencode-major", version.split(".")[0]]
                        if name == "opencode"
                        else []
                    )
                    # Use the installer's real config and skill paths, contained under a disposable home.
                    command(
                        [
                            binary,
                            "agent",
                            "install",
                            "--client",
                            name,
                            "--scope",
                            "user",
                            *flags,
                        ],
                        env,
                        root,
                    )
                    result = (
                        codex_probe(path, env, root)
                        if name == "codex"
                        else health_probe(path, env, root, name)
                    )
                    evidence[name] = {"status": "pass", "version": version, **result}
                except (
                    AssertionError,
                    KeyError,
                    OSError,
                    RuntimeError,
                    StopIteration,
                    ValueError,
                    queue.Empty,
                    sp.SubprocessError,
                ) as err:
                    evidence[name] = {
                        "status": "failed",
                        "version": version,
                        "reason": f"{type(err).__name__}: {err}",
                    }
            evidence["streamable_http"] = http_probe(
                env, root, binary, scoped, env["RELAYDB_URL"], openssl
            )
            print(json.dumps(evidence, indent=2))
            return int(
                any(item.get("status") == "failed" for item in evidence.values())
            )


if __name__ == "__main__":
    raise SystemExit(main())
