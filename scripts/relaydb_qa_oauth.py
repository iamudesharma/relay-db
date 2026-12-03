"""Disposable loopback HTTPS resource and OAuth PKCE fixture for release tests."""

import base64
import hashlib
import json
import re
import secrets
import socket
import ssl
import subprocess
import threading
import time
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)

SCOPE = "relaydb:access"
METADATA = "/.well-known/oauth-protected-resource/mcp"
SUBJECT = "fixture-reader"
CLIENT_IDS = tuple(f"relaydb-fixture-client-{index}" for index in range(1, 17))
EXPECTED_TOOLS = {"relaydb_v1_health", "relaydb_v1_info"}
MAX_BODY = 1024 * 1024


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def fixture_keys(openssl, directory):
    ca, ca_key = directory / "ca.pem", directory / "ca-key.pem"
    certificate, tls_key = directory / "certificate.pem", directory / "tls-key.pem"
    issuer_key, issuer_public = (
        directory / "issuer-key.pem",
        directory / "issuer-public.pem",
    )
    request = directory / "certificate.csr"
    config = directory / "fixture-openssl.cnf"
    config.write_text(
        "[req]\n"
        "distinguished_name = subject\n"
        "[subject]\n"
        "[fixture_ca]\n"
        "basicConstraints = critical,CA:TRUE,pathlen:0\n"
        "keyUsage = critical,keyCertSign,cRLSign\n"
        "subjectKeyIdentifier = hash\n"
        "[fixture_tls]\n"
        "basicConstraints = critical,CA:FALSE\n"
        "subjectAltName = DNS:localhost,IP:127.0.0.1\n"
        "keyUsage = critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage = serverAuth\n"
        "subjectKeyIdentifier = hash\n"
        "authorityKeyIdentifier = keyid:always\n",
        encoding="ascii",
    )
    for words in (
        [
            "req",
            "-config",
            config,
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=RelayDB disposable test CA",
            "-extensions",
            "fixture_ca",
            "-keyout",
            ca_key,
            "-out",
            ca,
        ],
        [
            "req",
            "-config",
            config,
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-keyout",
            tls_key,
            "-out",
            request,
        ],
        [
            "x509",
            "-req",
            "-in",
            request,
            "-CA",
            ca,
            "-CAkey",
            ca_key,
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            config,
            "-extensions",
            "fixture_tls",
            "-out",
            certificate,
        ],
        [
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
            issuer_key,
        ],
        ["pkey", "-in", issuer_key, "-pubout", "-out", issuer_public],
    ):
        subprocess.run([openssl, *words], capture_output=True, check=True, timeout=15)
    return ca, certificate, tls_key, issuer_key, issuer_public


def unused_port():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


class Fixture:
    def __init__(self, openssl, issuer_key, gateway_port):
        self.openssl = openssl
        self.issuer_key = issuer_key
        self.gateway_port = gateway_port
        self.lock = threading.Lock()
        self.clients = {}
        self.codes = {}
        self.events = []

    def record(self, **entry):
        with self.lock:
            self.events.append(entry)

    def observed(self):
        with self.lock:
            return list(self.events)

    def jwt(self, client_id):
        now = int(time.time())
        values = [
            {"typ": "at+jwt", "alg": "RS256"},
            {
                "iss": self.issuer,
                "sub": SUBJECT,
                "aud": self.resource,
                "exp": now + 300,
                "iat": now,
                "jti": secrets.token_urlsafe(20),
                "scope": SCOPE,
                "client_id": client_id,
            },
        ]
        payload = ".".join(
            b64url(json.dumps(value, separators=(",", ":")).encode())
            for value in values
        )
        signed = subprocess.run(
            [self.openssl, "dgst", "-sha256", "-sign", self.issuer_key],
            input=payload.encode(),
            capture_output=True,
            check=True,
            timeout=10,
        ).stdout
        return f"{payload}.{b64url(signed)}"

    def register(self, body):
        redirects = body.get("redirect_uris")
        if (
            not isinstance(redirects, list)
            or not 1 <= len(redirects) <= 4
            or not all(loopback_redirect(uri) for uri in redirects)
            or body.get("token_endpoint_auth_method", "none") != "none"
        ):
            return 400, {"error": "invalid_client_metadata"}
        with self.lock:
            client_id = next(
                (key for key in CLIENT_IDS if key not in self.clients), None
            )
            if client_id:
                self.clients[client_id] = redirects
                self.events.append({"event": "registered"})
        if client_id is None:
            return 400, {"error": "invalid_client_metadata"}
        return 201, {
            "client_id": client_id,
            "redirect_uris": redirects,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code"],
            "response_types": ["code"],
            "scope": SCOPE,
        }

    def authorize(self, values):
        client_id = values.get("client_id")
        redirect = values.get("redirect_uri", "")
        indicator = values.get("resource")
        challenge = values.get("code_challenge", "")
        state = values.get("state", "")
        with self.lock:
            if (
                redirect not in self.clients.get(client_id, ())
                or values.get("response_type") != "code"
                or values.get("code_challenge_method") != "S256"
                or re.fullmatch(r"[A-Za-z0-9_-]{43}", challenge) is None
                or not 16 <= len(state) <= 512
                or (indicator is not None and indicator != self.resource)
                or SCOPE not in values.get("scope", SCOPE).split()
                or len(self.codes) >= 64
            ):
                return None
            code = secrets.token_urlsafe(30)
            self.codes[code] = (client_id, redirect, challenge, time.monotonic() + 90)
            self.events.append(
                {
                    "event": "authorized",
                    "resource_indicator": indicator is not None,
                    "pkce": "S256",
                }
            )
        return f"{redirect}?{urlencode({'code': code, 'state': state})}"

    def token(self, values):
        client_id = values.get("client_id")
        indicator = values.get("resource")
        supplied = values.get("code_verifier", "")
        if re.fullmatch(r"[A-Za-z0-9._~-]{43,128}", supplied) is None:
            return 400, {"error": "invalid_grant"}
        challenge = b64url(hashlib.sha256(supplied.encode()).digest())
        with self.lock:
            grant = self.codes.get(values.get("code"))
            if (
                values.get("grant_type") != "authorization_code"
                or grant is None
                or grant[:3] != (client_id, values.get("redirect_uri"), challenge)
                or grant[3] <= time.monotonic()
                or (indicator is not None and indicator != self.resource)
            ):
                return 400, {"error": "invalid_grant"}
            del self.codes[values["code"]]
            self.events.append(
                {"event": "redeemed", "resource_indicator": indicator is not None}
            )
        return 200, {
            "access_token": self.jwt(client_id),
            "token_type": "Bearer",
            "expires_in": 300,
            "scope": SCOPE,
        }


def loopback_redirect(uri):
    if not isinstance(uri, str) or len(uri) > 512:
        return False
    try:
        parsed = urlsplit(uri)
        return (
            parsed.scheme == "http"
            and parsed.hostname in {"127.0.0.1", "localhost", "::1"}
            and parsed.port is not None
            and parsed.path.startswith("/")
            and not parsed.query
            and not parsed.fragment
            and not parsed.username
            and not parsed.password
        )
    except ValueError:
        return False


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError, ssl.SSLEOFError):
            # An isolated editor may close its outstanding keep-alives on exit.
            pass

    def setup(self):
        self.request.settimeout(10)
        super().setup()

    def log_message(self, *_):
        # Credentials and authorization codes sometimes appear in HTTP request lines.
        pass

    def reply(self, status, payload=b"", headers=None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(payload)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def json_reply(self, status, payload):
        self.reply(
            status,
            json.dumps(payload).encode(),
            {
                "Content-Type": "application/json",
                "Cache-Control": "no-store",
            },
        )

    @property
    def fixture(self):
        return self.server.fixture

    def do_GET(self):
        target = urlsplit(self.path)
        if self.server.role == "resource":
            if target.path in {"/mcp", METADATA}:
                self.forward(target.path)
            else:
                self.reply(404)
            return
        if target.path in {
            "/.well-known/oauth-authorization-server",
            "/.well-known/openid-configuration",
        }:
            self.fixture.record(event="issuer_metadata")
            issuer = self.fixture.issuer
            self.json_reply(
                200,
                {
                    "issuer": issuer,
                    "authorization_endpoint": f"{issuer}/authorize",
                    "token_endpoint": f"{issuer}/token",
                    "registration_endpoint": f"{issuer}/register",
                    "response_types_supported": ["code"],
                    "grant_types_supported": ["authorization_code"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": ["none"],
                    "scopes_supported": [SCOPE],
                    "resource_indicators_supported": True,
                },
            )
        elif target.path == "/authorize":
            redirect = self.fixture.authorize(first_values(target.query))
            if redirect:
                self.reply(
                    302, headers={"Location": redirect, "Cache-Control": "no-store"}
                )
            else:
                self.json_reply(400, {"error": "invalid_request"})
        else:
            self.reply(404)

    def do_POST(self):
        target = urlsplit(self.path)
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.reply(400)
            return
        if not 0 <= size <= MAX_BODY:
            self.reply(413)
            return
        body = self.rfile.read(size)
        if self.server.role == "resource":
            if target.path == "/mcp":
                self.forward(target.path, body)
            else:
                self.reply(404)
            return
        if target.path == "/register":
            try:
                value = json.loads(body)
            except (UnicodeError, ValueError):
                value = None
            self.json_reply(
                *self.fixture.register(value if isinstance(value, dict) else {})
            )
        elif target.path == "/token":
            self.json_reply(*self.fixture.token(first_values(body.decode())))
        else:
            self.reply(404)

    def forward(self, path, body=None):
        # Preserve Host and MCP/OAuth headers while supplying HTTP framing locally.
        headers = {
            key: value
            for key, value in self.headers.items()
            if key.lower() not in {"connection", "content-length", "transfer-encoding"}
        }
        with closing(
            HTTPConnection("127.0.0.1", self.fixture.gateway_port, timeout=15)
        ) as conn:
            conn.request(self.command, path, body=body, headers=headers)
            received = conn.getresponse()
            content = received.read(MAX_BODY)
            forwarded = {
                key: value
                for key, value in received.getheaders()
                if key.lower()
                not in {
                    "server",
                    "date",
                    "connection",
                    "content-length",
                    "transfer-encoding",
                }
            }
            method = None
            protocol = self.headers.get("MCP-Protocol-Version")
            if body:
                try:
                    method = json.loads(body).get("method")
                except (AttributeError, ValueError):
                    pass
            names = []
            if received.status == 200:
                try:
                    result = json.loads(content).get("result", {})
                    protocol = result.get("protocolVersion", protocol)
                    names = [tool["name"] for tool in result.get("tools", [])]
                except (AttributeError, KeyError, ValueError):
                    pass
            self.fixture.record(
                event="mcp",
                status=received.status,
                path=path,
                method=method,
                protocol=protocol,
                tools=names,
            )
            self.reply(received.status, content, forwarded)


def first_values(encoded):
    return {
        name: values[0] for name, values in parse_qs(encoded, max_num_fields=64).items()
    }


@contextmanager
def tls_server(fixture, role, certificate, tls_key):
    class FixtureServer(ThreadingHTTPServer):
        def get_request(self):
            try:
                return super().get_request()
            except ssl.SSLError as error:
                fixture.record(event="tls_failure", reason=error.reason)
                raise

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certificate, tls_key)
    with FixtureServer(("127.0.0.1", 0), Handler) as server:
        server.fixture = fixture
        server.role = role
        server.socket = context.wrap_socket(server.socket, server_side=True)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"https://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join(timeout=5)


class KeepRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def local_opener(certificate):
    return build_opener(
        ProxyHandler({}),
        HTTPSHandler(context=ssl.create_default_context(cafile=str(certificate))),
        KeepRedirect(),
    )


def exchange(opener, url, value=None, headers=None):
    body = (
        None
        if value is None
        else (value if isinstance(value, bytes) else json.dumps(value).encode())
    )
    try:
        response = opener.open(
            Request(url, data=body, headers=headers or {}), timeout=8
        )
    except HTTPError as response:
        return response.code, response.headers, response.read(MAX_BODY)
    with response:
        return response.status, response.headers, response.read(MAX_BODY)


def reference_flow(fixture, opener):
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "relaydb-https-probe", "version": "1"},
        },
    }
    status, response_headers, _ = exchange(opener, fixture.resource, request, headers)
    assert (
        status == 401
        and fixture.resource.removesuffix("/mcp") + METADATA
        in response_headers["WWW-Authenticate"]
    )
    metadata = json.loads(
        exchange(opener, fixture.resource.removesuffix("/mcp") + METADATA)[2]
    )
    assert metadata["authorization_servers"] == [fixture.issuer]
    issuer_metadata = json.loads(
        exchange(opener, fixture.issuer + "/.well-known/oauth-authorization-server")[2]
    )
    redirect = f"http://127.0.0.1:{unused_port()}/callback"
    status, _, data = exchange(
        opener,
        issuer_metadata["registration_endpoint"],
        {"redirect_uris": [redirect], "token_endpoint_auth_method": "none"},
        headers,
    )
    assert status == 201
    client = json.loads(data)["client_id"]
    verifier, state = secrets.token_urlsafe(50), secrets.token_urlsafe(32)
    params = {
        "client_id": client,
        "redirect_uri": redirect,
        "response_type": "code",
        "state": state,
        "scope": SCOPE,
        "resource": fixture.resource,
        "code_challenge_method": "S256",
        "code_challenge": b64url(hashlib.sha256(verifier.encode()).digest()),
    }
    status, response_headers, _ = exchange(
        opener, issuer_metadata["authorization_endpoint"] + "?" + urlencode(params)
    )
    assert status == 302
    result = first_values(urlsplit(response_headers["Location"]).query)
    assert result["state"] == state
    forms = {"Content-Type": "application/x-www-form-urlencoded"}
    token_input = urlencode(
        {
            "client_id": client,
            "redirect_uri": redirect,
            "grant_type": "authorization_code",
            "code_verifier": verifier,
            "resource": fixture.resource,
            "code": result["code"],
        }
    ).encode()
    rejected = token_input.replace(
        verifier.encode(), secrets.token_urlsafe(50).encode()
    )
    bad_status, _, bad_response = exchange(
        opener, issuer_metadata["token_endpoint"], rejected, forms
    )
    assert bad_status == 400 and json.loads(bad_response)["error"] == "invalid_grant"
    status, _, content = exchange(
        opener, issuer_metadata["token_endpoint"], token_input, forms
    )
    assert status == 200
    token = json.loads(content)["access_token"]
    assert (
        exchange(opener, issuer_metadata["token_endpoint"], token_input, forms)[0]
        == 400
    )
    headers["Authorization"] = "Bearer " + token
    status, _, content = exchange(opener, fixture.resource, request, headers)
    assert status == 200
    protocol = json.loads(content)["result"]["protocolVersion"]
    headers["MCP-Protocol-Version"] = protocol
    status, _, content = exchange(
        opener,
        fixture.resource,
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
        },
        headers,
    )
    assert (
        status == 200
        and {entry["name"] for entry in json.loads(content)["result"]["tools"]}
        == EXPECTED_TOOLS
    )
    status, _, content = exchange(
        opener,
        fixture.resource,
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "relaydb_v1_info", "arguments": {}},
        },
        headers,
    )
    assert status == 200
    info = json.loads(content)["result"]["structuredContent"]["result"]
    assert info["scopes"] == ["operations:read"] and info["backend"] == "sqlite"
    return token, {
        "status": "pass",
        "protocol": protocol,
        "authorized_tool_count": 2,
        "one_use_code": True,
        "incorrect_pkce_verifier_rejected": True,
        "active_tls_validation": True,
    }
