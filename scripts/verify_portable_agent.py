#!/usr/bin/env python3
"""Verify the portable Agent Skills installation and MCP launch settings with SQLite."""

import argparse
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
from queue import Queue
import re
import shutil
import subprocess as sp
from tempfile import TemporaryDirectory
from threading import Thread

from verify_mcp_clients import command, environment, post, process


def read_lines(stream):
    lines = Queue()

    def copy():
        for line in stream:
            lines.put(line)
        lines.put("")

    Thread(target=copy, daemon=True).start()
    return lines


def probe(launch, env, cwd):
    name = launch["command"] + (".exe" if os.name == "nt" else "")
    resolved = shutil.which(name, path=env["PATH"])
    assert resolved, "portable command is missing from PATH"
    with process([resolved, *launch["args"]], env, cwd,
                 stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.DEVNULL) as mcp:
        lines = read_lines(mcp.stdout)

        def send(method, params, request_id=None):
            message = {"jsonrpc": "2.0", "method": method, "params": params}
            if request_id is not None:
                message["id"] = request_id
            mcp.stdin.write(json.dumps(message) + "\n")
            mcp.stdin.flush()
            if request_id is None:
                return None
            line = lines.get(timeout=20)
            assert line, "MCP process closed stdout before its response"
            reply = json.loads(line)
            assert reply["jsonrpc"] == "2.0" and reply["id"] == request_id
            return reply["result"]

        init = send("initialize", {
            "protocolVersion": "2025-11-25", "capabilities": {},
            "clientInfo": {"name": "relaydb-portable-probe", "version": "1"},
        }, 1)
        assert init["protocolVersion"] == "2025-11-25"
        send("notifications/initialized", {})
        tools = sorted(tool["name"] for tool in send("tools/list", {}, 2)["tools"])
        assert tools == ["relaydb_v1_health", "relaydb_v1_info"]
        info = send("tools/call", {"name": "relaydb_v1_info", "arguments": {}}, 3)
        assert not info.get("isError")
        assert info["structuredContent"]["result"]["backend"] == "sqlite"
        denied = send("tools/call", {"name": "relaydb_v1_record_mutate", "arguments": {
            "collection": "probe", "idempotency_key": "portable-write",
            "mutations": [{"op": "insert", "document": {"id": "probe", "body": {}}}],
        }}, 4)
        assert denied["isError"]
        assert denied["structuredContent"]["error"]["code"] == "FORBIDDEN"
        return {"protocol": init["protocolVersion"], "tools": tools,
                "authenticated_sqlite_read": True, "prohibited_write": "FORBIDDEN"}


def verify(source):
    with TemporaryDirectory(prefix="relaydb-portable-") as directory:
        root = Path(directory).resolve()
        bin_dir = root / "bin"
        bin_dir.mkdir()
        binary = Path(shutil.copy2(source, bin_dir / ("relaydb.exe" if os.name == "nt" else "relaydb")))
        env = environment(root, binary)
        if os.name == "nt":
            env.update(USERPROFILE=env["HOME"], TEMP=env["TMPDIR"], TMP=env["TMPDIR"])

        def cli(*args):
            return json.loads(command([binary, *args], env, root).stdout)

        profile = ("--client", "portable")
        config = root / ".relaydb" / "mcp.json"
        skills_dir = root / ".agents" / "skills"
        assert cli("agent", "install", *profile, "--dry-run")["changed"]
        assert not config.exists() and not skills_dir.exists()
        assert cli("agent", "install", *profile)["changed"]
        assert not cli("agent", "install", *profile)["changed"]
        installed = json.loads(config.read_text(encoding="utf-8"))
        assert installed == cli("agent", "config")
        skills = sorted(path.parent.name for path in skills_dir.glob("*/SKILL.md"))
        assert len(skills) == 11

        data = ("--data-dir", root / "sqlite")
        cli(*data, "init", "--shards", "1")
        owner = cli(*data, "tenant-create", "portable-probe")["api_key"]
        with process([binary, *data, "serve", "--listen", "127.0.0.1:0"], env, root,
                     stdout=sp.DEVNULL, stderr=sp.PIPE) as server:
            startup = read_lines(server.stderr).get(timeout=15)
            match = re.search(r"listening on (127\.0\.0\.1:\d+)", startup)
            assert match, f"SQLite server did not bind loopback ({startup.strip()})"
            env["RELAYDB_URL"] = "http://" + match[1]
            connection = http.client.HTTPConnection(match[1], timeout=10)
            try:
                env["RELAYDB_API_KEY"] = post(connection, "/v1/agent/credentials", owner,
                                              {"scopes": ["operations:read"]})["access_token"]
            finally:
                connection.close()
            assert cli("agent", "config") == installed
            assert cli("agent", "doctor", *profile)["healthy"]
            mcp = probe(installed["mcpServers"]["relaydb"], env, root)

        local_skill = skills_dir / "relaydb" / "notes.md"
        local_skill.write_text("Keep this user file.", encoding="utf-8")
        assert cli("agent", "uninstall", *profile)["changed"]
        assert not config.exists() and not list(skills_dir.glob("*/SKILL.md"))
        assert local_skill.read_text(encoding="utf-8") == "Keep this user file."
        with binary.open("rb") as executable:
            sha256 = hashlib.file_digest(executable, "sha256").hexdigest()
        return {"utc": datetime.now(timezone.utc).isoformat(), "platform": platform.platform(),
                "binary_sha256": sha256, "skills": skills, "idempotent_install": True,
                "ownership_preserving_uninstall": True, "mcp": mcp}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.binary.resolve()), indent=2))
