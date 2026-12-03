#!/usr/bin/env python3
"""Verify the MCP HTTPS gateway against a disposable local OAuth issuer and clients."""

import argparse
import hashlib
import json
import os
import platform
import queue
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from collections import Counter
from contextlib import ExitStack, closing
from datetime import UTC, datetime
from http.client import HTTPConnection
from pathlib import Path

from relaydb_qa_oauth import (
    CLIENT_IDS,
    EXPECTED_TOOLS,
    SCOPE,
    SUBJECT,
    Fixture,
    exchange,
    fixture_keys,
    local_opener,
    loopback_redirect,
    reference_flow,
    tls_server,
    unused_port,
)
from verify_mcp_clients import (
    codex_probe,
    command,
    environment,
    health_probe,
    post,
    process,
)


def write_client_config(name, env, fixture, version, token=None):
    resource = fixture.resource
    if name == "codex":
        extra = 'bearer_token_env_var = "RELAYDB_PROBE_ACCESS_TOKEN"\n' if token else ""
        Path(env["CODEX_HOME"], "config.toml").write_text(
            'mcp_oauth_credentials_store = "file"\n'
            f'[mcp_servers.relaydb]\nurl = "{resource}"\n{extra}',
            encoding="utf-8",
        )
    elif name == "claude":
        entry = {"type": "http", "url": resource}
        if token:
            entry["headers"] = {"Authorization": "Bearer ${RELAYDB_PROBE_ACCESS_TOKEN}"}
        Path(env["CLAUDE_CONFIG_DIR"], ".claude.json").write_text(
            json.dumps({"mcpServers": {"relaydb": entry}}),
            encoding="utf-8",
        )
    elif name == "opencode":
        entry = {"type": "remote", "url": resource}
        if token:
            entry.update(
                oauth=False,
                headers={"Authorization": "Bearer {env:RELAYDB_PROBE_ACCESS_TOKEN}"},
            )
        servers = {"relaydb": entry}
        if not version.startswith("1."):
            servers = {"servers": servers}
        folder = Path(env["XDG_CONFIG_HOME"], "opencode")
        folder.mkdir(exist_ok=True)
        (folder / "opencode.json").write_text(
            json.dumps({"mcp": servers}), encoding="utf-8"
        )
    elif name == "cursor":
        folder = Path(env["HOME"], ".cursor")
        folder.mkdir(exist_ok=True)
        entry = {
            "type": "http",
            "placement": "client",
            "url": resource,
            "tls": {
                "caBundle": Path(env["NODE_EXTRA_CA_CERTS"]).read_text(encoding="ascii")
            },
            "headers": {"Authorization": "Bearer ${env:RELAYDB_PROBE_ACCESS_TOKEN}"},
        }
        (folder / "mcp.json").write_text(
            json.dumps({"mcpServers": {"relaydb": entry}}), encoding="utf-8"
        )


def native_login(name, path, env, directory, fixture, opener):
    args = {
        "codex": ["login", "relaydb", "--scopes", SCOPE],
        "opencode": ["auth", "relaydb", "--pure"],
    }[name]
    output = queue.Queue()
    with process(
        [path, "mcp", *args],
        env,
        directory,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as child:

        def read():
            for line in child.stdout:
                output.put(line)
            output.put(None)

        threading.Thread(target=read, daemon=True).start()
        url_pattern = re.escape(fixture.issuer + "/authorize?") + r"[^\s\x1b<>]+"
        indicators = set()
        redirected = False
        until = time.monotonic() + 37
        while time.monotonic() < until:
            try:
                output_line = output.get(timeout=max(0.1, until - time.monotonic()))
            except queue.Empty:
                return {
                    "status": "timeout",
                    "stage": "callback" if redirected else "discovery_or_authorize",
                }
            if output_line is None:
                break
            clean = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", output_line)
            for word in (
                "certificate",
                "TLS",
                "invalid_client",
                "auth",
                "registration",
                "browser",
                "error",
            ):
                if word.lower() in clean.lower():
                    indicators.add(word)
            match = re.search(url_pattern, clean)
            if match and not redirected:
                status, headers, _ = exchange(opener, match.group())
                if status != 302 or not loopback_redirect(
                    headers["Location"].split("?")[0]
                ):
                    return {
                        "status": "failed",
                        "stage": "issuer_authorization",
                        "response_status": status,
                    }
                callback_status, _, _ = exchange(opener, headers["Location"])
                if callback_status != 200:
                    return {
                        "status": "failed",
                        "stage": "client_callback",
                        "response_status": callback_status,
                    }
                redirected = True
        exit_code = child.wait(timeout=5)
    return {
        "status": "pass" if exit_code == 0 and redirected else "failed",
        "exit_code": exit_code,
        "loopback_callback": redirected,
        "diagnostic_indicators": sorted(indicators),
    }


def client_version(name, path, env, directory):
    if name == "cursor":
        import plistlib

        with (path / "Contents/Info.plist").open("rb") as info:
            return plistlib.load(info)["CFBundleShortVersionString"]
    return command([path, "--version"], env, directory).stdout.strip().splitlines()[0]


def list_evidence(fixture, since):
    events = fixture.observed()[since:]
    listings = [
        event
        for event in events
        if event.get("method") == "tools/list" and event.get("status") == 200
    ]
    initialized = [
        event["protocol"]
        for event in events
        if event.get("method") == "initialize" and event.get("status") == 200
    ]
    return {
        "authorized_tool_count": 2
        if any(set(event["tools"]) == EXPECTED_TOOLS for event in listings)
        else 0,
        "protocol": next((item for item in initialized if item), None),
        "requests": dict(Counter(event["event"] for event in events)),
        "tls_failure_reasons": sorted(
            {
                event["reason"]
                for event in events
                if event["event"] == "tls_failure" and event["reason"]
            }
        ),
        "resource_indicator_at_authorize": any(
            item.get("resource_indicator")
            for item in events
            if item["event"] == "authorized"
        ),
        "resource_indicator_at_token": any(
            item.get("resource_indicator")
            for item in events
            if item["event"] == "redeemed"
        ),
    }


def wait_for_tools(fixture, since):
    for _ in range(110):
        results = list_evidence(fixture, since)
        if results["authorized_tool_count"] == 2:
            return results
        time.sleep(0.4)
    raise RuntimeError("scoped tools did not appear over HTTPS")


def client_probe(name, path, env, directory, fixture, opener, token):
    version = client_version(name, path, env, directory)
    native = {"status": "not attempted"}
    if name in {"codex", "opencode"}:
        since = len(fixture.observed())
        write_client_config(name, env, fixture, version)
        try:
            native = native_login(name, path, env, directory, fixture, opener)
            if native["status"] == "pass":
                result = (
                    codex_probe(path, env, directory)
                    if name == "codex"
                    else health_probe(path, env, directory, name)
                )
                observed = list_evidence(fixture, since)
                if observed["requests"].get("redeemed") != 1:
                    raise RuntimeError("expected one OAuth code redemption")
                return {
                    "status": "pass",
                    "version": version,
                    "authentication": "client OAuth PKCE",
                    "native_oauth": native,
                    "observed": observed,
                    **result,
                }
        except (
            RuntimeError,
            ValueError,
            OSError,
            KeyError,
            StopIteration,
            queue.Empty,
            AssertionError,
            subprocess.SubprocessError,
        ) as err:
            native = {"status": "failed", "diagnostic": type(err).__name__}
        native["observed"] = list_evidence(fixture, since)
    # The same HTTPS path can be qualified with an access token obtained out of band.
    since = len(fixture.observed())
    env["RELAYDB_PROBE_ACCESS_TOKEN"] = token
    write_client_config(name, env, fixture, version, token)
    try:
        if name == "cursor":
            from verify_mcp_cursor import editor_session

            workspace = directory / "workspace"
            workspace.mkdir()
            env["RELAYDB_CURSOR_TEST_CA"] = env["NODE_EXTRA_CA_CERTS"]
            env["RELAYDB_CURSOR_TEST_ORIGIN"] = fixture.resource.removesuffix("/mcp")
            env["RELAYDB_CURSOR_TEST_UNDICI"] = str(
                path / "Contents/Resources/app/node_modules/undici"
            )
            env["RELAYDB_CURSOR_TEST_NET_TRACE"] = str(
                directory / "network-error-codes.txt"
            )
            with editor_session(path, env, directory, workspace):
                wait_for_tools(fixture, since)
            result = {
                "fixture_ca": "exact-origin verified TLS in isolated extension host"
            }
        elif name == "codex":
            result = codex_probe(path, env, directory)
        else:
            result = health_probe(
                path, env, directory, "claude-code" if name == "claude" else name
            )
        observed = list_evidence(fixture, since)
        if not observed["protocol"]:
            raise RuntimeError("no negotiated HTTP protocol")
        return {
            "status": "pass",
            "version": version,
            "authentication": "issuer access token",
            "native_oauth": native,
            "observed": observed,
            **result,
        }
    except (
        RuntimeError,
        ValueError,
        OSError,
        KeyError,
        StopIteration,
        queue.Empty,
        AssertionError,
        subprocess.SubprocessError,
    ) as err:
        indicators = []
        if name == "cursor":
            logs = list(
                directory.joinpath("user-data", "logs").rglob(
                    "mcp-server-*-relaydb.log"
                )
            )
            text = "\n".join(
                path.read_text(errors="replace")[-16384:] for path in logs
            ).lower()
            indicators = [
                word
                for word in (
                    "connecting",
                    "error",
                    "certificate",
                    "self-signed",
                    "fetch failed",
                    "failed to parse",
                    "http",
                    "401",
                    "403",
                    "econnrefused",
                    "econnreset",
                    "invalid ca",
                    "invalid proxy",
                    "socket",
                    "certificate_verify_failed",
                )
                if word in text
            ]
            indicators.extend(
                sorted(
                    set(
                        re.findall(
                            r"\b(?:err_tls_[a-z_]+|unable_to_verify_[a-z_]+|[a-z]+_signed_cert_in_chain)\b",
                            text,
                        )
                    )
                )
            )
            if logs:
                indicators.append("server log observed")
            details = directory / "network-error-codes.txt"
            if details.exists():
                indicators.extend(
                    sorted(set(details.read_text(encoding="ascii").splitlines()))
                )
        return {
            "status": "failed",
            "version": version,
            "native_oauth": native,
            "observed": list_evidence(fixture, since),
            "diagnostic": type(err).__name__,
            "diagnostic_indicators": indicators,
        }


def base_environment(directory, binary, cert):
    env = environment(directory, binary)
    env.update(
        SSL_CERT_FILE=str(cert),
        NODE_EXTRA_CA_CERTS=str(cert),
        CODEX_CA_CERTIFICATE=str(cert),
        CURL_CA_BUNDLE=str(cert),
        NO_PROXY="localhost,127.0.0.1",
        CI="true",
        NO_COLOR="1",
    )
    # Clients print their local authorization URL. Drive only the fixture URL
    # and its verified loopback callback instead of opening an editor/browser profile.
    shim = directory / "browser"
    shim.mkdir()
    for name in ("open", "xdg-open"):
        path = shim / name
        path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        path.chmod(0o700)
    env["PATH"] = os.pathsep.join((str(shim), env["PATH"]))
    env["BROWSER"] = str(shim / "open")
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--client",
        action="append",
        choices=["codex", "claude", "opencode", "cursor"],
        default=[],
        help="run an installed client in addition to the portable reference probe",
    )
    parser.add_argument(
        "--cursor-app", type=Path, default=Path("/Applications/Cursor.app")
    )
    parser.add_argument(
        "--verify-deployed-probe",
        action="store_true",
        help="exercise the deployed gateway probe with this disposable HTTPS fixture",
    )
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    openssl = shutil.which("openssl")
    if not openssl:
        parser.error("openssl is needed to generate ephemeral fixture keys")
    temporary_parent = "/private/tmp" if platform.system() == "Darwin" else None
    with tempfile.TemporaryDirectory(
        prefix="relay-remote-", dir=temporary_parent
    ) as temporary:
        root = Path(temporary).resolve()
        pinned = root / ("relaydb.exe" if os.name == "nt" else "relaydb")
        shutil.copy2(binary, pinned)
        ca, certificate, tls_key, signing_key, public_key = fixture_keys(openssl, root)
        env = base_environment(root, pinned, ca)
        data = root / "sqlite"
        command([pinned, "--data-dir", data, "init", "--shards", "1"], env, root)
        partition_key = json.loads(
            command(
                [pinned, "--data-dir", data, "tenant-create", "fixture"], env, root
            ).stdout
        )["api_key"]
        with ExitStack() as stack:
            db = stack.enter_context(
                process(
                    [pinned, "--data-dir", data, "serve", "--listen", "127.0.0.1:0"],
                    env,
                    root,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
            )
            address = re.search(
                r"listening on (127\.0\.0\.1:\d+)", db.stderr.readline()
            )
            if address is None:
                raise RuntimeError("disposable database did not start")
            env["RELAYDB_URL"] = f"http://{address[1]}"
            with closing(HTTPConnection(address[1], timeout=5)) as connection:
                scoped = post(
                    connection,
                    "/v1/agent/credentials",
                    partition_key,
                    {"scopes": ["operations:read"]},
                )["access_token"]
            fixture = Fixture(openssl, signing_key, unused_port())
            fixture.issuer = stack.enter_context(
                tls_server(fixture, "issuer", certificate, tls_key)
            )
            fixture.resource = (
                stack.enter_context(
                    tls_server(fixture, "resource", certificate, tls_key)
                )
                + "/mcp"
            )
            config = root / "oauth.json"
            config.write_text(
                json.dumps(
                    {
                        "issuer": fixture.issuer,
                        "resource": fixture.resource,
                        "public_key_pem": public_key.read_text(encoding="utf-8"),
                        "principals": [
                            {
                                "subject": SUBJECT,
                                "client_id": client_id,
                                "credential_env": "RELAYDB_MCP_AGENT_PROBE",
                            }
                            for client_id in CLIENT_IDS
                        ],
                    }
                ),
                encoding="utf-8",
            )
            gateway = stack.enter_context(
                process(
                    [
                        pinned,
                        "mcp",
                        "http",
                        "--listen",
                        f"127.0.0.1:{fixture.gateway_port}",
                    ],
                    {
                        **env,
                        "RELAYDB_MCP_OAUTH_CONFIG": str(config),
                        "RELAYDB_MCP_AGENT_PROBE": scoped,
                    },
                    root,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
            )
            ready = False
            for _ in range(80):
                if gateway.poll() is not None:
                    break
                try:
                    with socket.create_connection(
                        ("127.0.0.1", fixture.gateway_port), timeout=1
                    ):
                        ready = True
                        break
                except OSError:
                    time.sleep(0.1)
            if not ready:
                raise RuntimeError("disposable MCP gateway did not start")
            with pinned.open("rb") as executable:
                binary_sha = hashlib.file_digest(executable, "sha256").hexdigest()
            opener = local_opener(ca)
            token, reference = reference_flow(fixture, opener)
            evidence = {
                "run": {
                    "utc": datetime.now(UTC).isoformat(),
                    "machine": platform.machine(),
                    "system": platform.system(),
                    "binary_sha256": binary_sha,
                    "backend": "SQLite, one disposable shard",
                    "issuer": "disposable loopback HTTPS authorization server with fixture identity",
                    "resource": "separate loopback HTTPS reverse proxy to RelayDB MCP gateway",
                    "scope": "operations:read",
                },
                "reference": reference,
            }
            if args.verify_deployed_probe:
                from verify_deployed_mcp import VERSIONS, probe

                evidence["deployed_probe_private_ca"] = [
                    probe(fixture.resource, fixture.issuer, token, version, opener=opener)
                    for version in VERSIONS
                ]
            for name in dict.fromkeys(args.client):
                path = (
                    args.cursor_app.resolve()
                    if name == "cursor"
                    else shutil.which(name)
                )
                if not path or not Path(path).exists():
                    evidence[name] = {"status": "unavailable"}
                    continue
                directory = root / name
                directory.mkdir()
                settings = base_environment(directory, pinned, ca)
                settings["RELAYDB_URL"] = env["RELAYDB_URL"]
                evidence[name] = client_probe(
                    name, path, settings, directory, fixture, opener, token
                )
            print(json.dumps(evidence, indent=2))
            return int(any(evidence[name]["status"] != "pass" for name in args.client))


if __name__ == "__main__":
    raise SystemExit(main())
