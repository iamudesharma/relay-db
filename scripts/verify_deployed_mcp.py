#!/usr/bin/env python3
"""Run a read-only Streamable HTTP smoke test against a deployed RelayDB gateway."""

import argparse
import json
import os
import re
import ssl
from datetime import UTC, datetime
from http.client import HTTPException
from queue import Empty, Queue
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import (
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
    parse_http_list,
    parse_keqv_list,
)

from relaydb_qa_oauth import EXPECTED_TOOLS, METADATA, SCOPE, KeepRedirect

MODERN = "2026-07-28"
VERSIONS = (MODERN, "2025-11-25", "2025-06-18")
TOKEN_ENV = "RELAYDB_MCP_PROBE_TOKEN"
MAX_RESPONSE = 1024 * 1024
REQUEST_TIMEOUT = 8
PROBE_TIMEOUT = 60
INFO_TOOL = "relaydb_v1_info"
CLIENT_INFO = {"name": "relaydb-deployed-probe", "version": "1"}


class ProbeError(Exception):
    """A safe diagnostic that excludes request and response data."""


def require(condition, stage, message):
    if not condition:
        raise ProbeError(f"{stage}: {message}")


def https_url(value, stage, *, endpoint=False):
    try:
        if (
            not isinstance(value, str)
            or len(value) > 2048
            or any(not 33 <= ord(char) <= 126 or char in "\\#" for char in value)
        ):
            raise ValueError
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.port == 0
            or (not endpoint and "?" in value)
        ):
            raise ValueError
        return parsed
    except ValueError:
        raise ProbeError(
            f"{stage}: expected an absolute HTTPS URL without userinfo or fragment"
        ) from None


def exchange(opener, url, stage, *, message=None, headers=None):
    data = None if message is None else json.dumps(message).encode("utf-8")
    try:
        with opener.open(
            Request(url, data=data, headers=headers or {"Accept": "application/json"}),
            timeout=REQUEST_TIMEOUT,
        ) as response:
            body = response.read(MAX_RESPONSE + 1)
            require(len(body) <= MAX_RESPONSE, stage, "response exceeded 1 MiB")
            return response.status, response.headers, body
    except HTTPError as error:
        with error:
            return error.code, error.headers, b""
    except (OSError, HTTPException, ValueError):
        raise ProbeError(f"{stage}: HTTPS request failed") from None


def object_reply(reply, stage):
    status, headers, body = reply
    require(status == 200, stage, f"expected HTTP 200, received {status}")
    require(
        headers.get_content_type() == "application/json",
        stage,
        "expected application/json",
    )
    try:
        value = json.loads(body)
    except (UnicodeError, ValueError, RecursionError):
        raise ProbeError(f"{stage}: malformed JSON") from None
    require(isinstance(value, dict), stage, "expected a JSON object")
    return value


def bearer_challenge(reply, metadata_url):
    stage = "unauthenticated challenge"
    status, headers, _ = reply
    require(status == 401, stage, f"expected HTTP 401, received {status}")
    for value in headers.get_all("WWW-Authenticate", ()):
        scheme, separator, attributes = value.partition(" ")
        if separator and scheme.lower() == "bearer":
            try:
                params = parse_keqv_list(parse_http_list(attributes))
            except ValueError:
                continue
            if (
                params.get("resource_metadata") == metadata_url
                and params.get("scope") == SCOPE
            ):
                return
    raise ProbeError(f"{stage}: missing the RelayDB resource metadata URL or scope")


def issuer_discovery(opener, issuer, parsed):
    stage = "issuer metadata"
    origin = f"https://{parsed.netloc}"
    path = parsed.path.rstrip("/")
    candidates = [
        ("oauth", f"{origin}/.well-known/oauth-authorization-server{path}"),
        ("openid", f"{origin}/.well-known/openid-configuration{path}"),
    ]
    if path:
        candidates.append(("openid", f"{origin}{path}/.well-known/openid-configuration"))
    for kind, url in candidates:
        reply = exchange(opener, url, stage)
        if reply[0] in (404, 405, 410):
            continue
        metadata = object_reply(reply, stage)
        require(metadata.get("issuer") == issuer, stage, "issuer identity differs")
        for name in ("authorization_endpoint", "token_endpoint"):
            https_url(metadata.get(name), stage, endpoint=True)
        challenges = metadata.get("code_challenge_methods_supported")
        require(
            isinstance(challenges, list) and "S256" in challenges,
            stage,
            "S256 PKCE not advertised",
        )
        return kind
    raise ProbeError(f"{stage}: no OAuth or OpenID discovery document found")


def mcp_result(reply, method, request_id):
    value = object_reply(reply, method)
    require(
        value.get("jsonrpc") == "2.0"
        and type(value.get("id")) is int
        and value.get("id") == request_id
        and "error" not in value,
        method,
        "expected a successful JSON-RPC reply with the matching ID",
    )
    result = value.get("result")
    require(isinstance(result, dict), method, "missing JSON-RPC result object")
    return result


def probe(resource, issuer, token, version=MODERN, *, opener=None):
    target = https_url(resource, "MCP resource")
    require(target.path == "/mcp", "MCP resource", "expected canonical /mcp URL")
    identity = https_url(issuer, "expected issuer")
    require(version in VERSIONS, "MCP revision", "unsupported probe revision")
    require(
        isinstance(token, str)
        and len(token) <= 16384
        and re.fullmatch(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){2}", token),
        "access token",
        f"set {TOKEN_ENV} to an issuer-issued JWT access token for this resource",
    )
    if opener is None:
        opener = build_opener(
            ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context()), KeepRedirect()
        )

    modern = version == MODERN
    opening = "server/discover" if modern else "initialize"
    open_params = (
        {}
        if modern
        else {"protocolVersion": version, "capabilities": {}, "clientInfo": CLIENT_INFO}
    )

    def send(method, request_id, params, bearer=None):
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": version,
        }
        if bearer is not None:
            headers["Authorization"] = f"Bearer {bearer}"
        if modern:
            headers["Mcp-Method"] = method
            if method == "tools/call":
                headers["Mcp-Name"] = params["name"]
            params = {
                **params,
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": version,
                    "io.modelcontextprotocol/clientCapabilities": {},
                    "io.modelcontextprotocol/clientInfo": CLIENT_INFO,
                },
            }
        message = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            message["id"] = request_id
        return exchange(opener, resource, method, message=message, headers=headers)

    metadata_url = f"https://{target.netloc}{METADATA}"
    bearer_challenge(send(opening, 1, open_params), metadata_url)
    rejected, _, _ = send(opening, 1, open_params, "relaydb-invalid-probe-token")
    require(rejected == 401, "invalid token", f"expected HTTP 401, received {rejected}")

    metadata = object_reply(
        exchange(opener, metadata_url, "resource metadata"), "resource metadata"
    )
    require(
        metadata.get("resource") == resource
        and metadata.get("authorization_servers") == [issuer]
        and metadata.get("scopes_supported") == [SCOPE]
        and metadata.get("bearer_methods_supported") == ["header"],
        "resource metadata",
        "unexpected resource, issuer, scope or bearer method",
    )
    discovery = issuer_discovery(opener, issuer, identity)

    result = mcp_result(send(opening, 1, open_params, token), opening, 1)
    if modern:
        supported = result.get("supportedVersions")
        require(
            isinstance(supported, list) and version in supported,
            opening,
            "revision not advertised",
        )
    else:
        require(result.get("protocolVersion") == version, opening, "revision was not selected")
        status, _, body = send("notifications/initialized", None, {}, token)
        require(status == 202 and not body, "initialized", "expected an empty HTTP 202 reply")

    catalogue = mcp_result(send("tools/list", 2, {}, token), "tools/list", 2)
    tools = catalogue.get("tools")
    require(
        isinstance(tools, list)
        and len(tools) == len(EXPECTED_TOOLS)
        and all(
            isinstance(tool, dict) and isinstance(tool.get("name"), str) for tool in tools
        )
        and {tool["name"] for tool in tools} == EXPECTED_TOOLS
        and not catalogue.get("nextCursor"),
        "tools/list",
        "expected exactly the operations:read catalogue",
    )
    result = mcp_result(
        send("tools/call", 3, {"name": INFO_TOOL, "arguments": {}}, token), "tools/call", 3
    )
    structured = result.get("structuredContent")
    info = structured.get("result") if isinstance(structured, dict) else None
    require(
        not result.get("isError")
        and isinstance(info, dict)
        and info.get("backend") == "sqlite"
        and info.get("scopes") == ["operations:read"],
        "tools/call",
        "expected SQLite and exactly operations:read",
    )
    return {
        "status": "pass",
        "protocol": version,
        "issuer_discovery": discovery,
        "backend": "sqlite",
        "tools": sorted(EXPECTED_TOOLS),
        "scope": "operations:read",
        "missing_token_status": 401,
        "invalid_token_status": 401,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resource", required=True, help="canonical HTTPS MCP URL ending in /mcp")
    parser.add_argument("--issuer", required=True, help="exact HTTPS issuer identifier")
    parser.add_argument("--protocol", choices=VERSIONS, default=MODERN)
    args = parser.parse_args()

    finished = Queue(maxsize=1)

    def run():
        try:
            result = probe(
                args.resource, args.issuer, os.environ.get(TOKEN_ENV, ""), args.protocol
            )
        except ProbeError as error:
            result = {"status": "fail", "diagnostic": str(error)}
        except Exception:
            result = {"status": "fail", "diagnostic": "unexpected probe failure"}
        finished.put(result)

    # Bound total wall time even if a server keeps an individual socket active.
    Thread(target=run, daemon=True).start()
    try:
        result = finished.get(timeout=PROBE_TIMEOUT)
    except Empty:
        result = {"status": "fail", "diagnostic": "probe exceeded its 60 second deadline"}
    print(json.dumps({"utc": datetime.now(UTC).isoformat(), **result}, indent=2))
    return int(result["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
