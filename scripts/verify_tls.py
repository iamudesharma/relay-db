#!/usr/bin/env python3
"""Verify authenticated HTTPS and WebSocket upgrade through a local Caddy proxy."""

import argparse
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import time


def unused_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def await_port(port, process):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited with status {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.03)
    raise TimeoutError(f"local port {port} did not open")


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def verify(binary: Path, caddy: Path):
    binary = binary.resolve()
    caddy = caddy.resolve()
    env = {key: val for key, val in os.environ.items() if not key.startswith("RELAYDB_")}
    with tempfile.TemporaryDirectory(prefix="relaydb-tls-") as temporary:
        root = Path(temporary)
        env.update(XDG_DATA_HOME=str(root / "caddy-data"), XDG_CONFIG_HOME=str(root / "caddy-config"))
        backend = [str(binary), "--data-dir", str(root / "db")]
        subprocess.run(backend + ["init"], env=env, capture_output=True, check=True, timeout=10)
        provision = subprocess.check_output(backend + ["tenant-create", "tls"], env=env, timeout=10)
        token = json.loads(provision)["api_key"]

        public_port, backend_port = unused_port(), unused_port()
        # Avoid accidental reuse when the operating system immediately recycles the same port.
        while public_port == backend_port:
            backend_port = unused_port()
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
            "-keyout", "key.pem", "-out", "cert.pem",
        ], cwd=root, capture_output=True, check=True, timeout=15)
        config = root / "Caddyfile"
        config.write_text(
            "{\n admin off\n auto_https disable_redirects\n}\n"
            f"https://localhost:{public_port} {{\n"
            " bind 127.0.0.1\n tls cert.pem key.pem\n"
            f" reverse_proxy 127.0.0.1:{backend_port}\n}}\n",
            encoding="utf-8",
        )
        context = ssl.create_default_context(cafile=str(root / "cert.pem"))
        authorization = {"Authorization": f"Bearer {token}"}
        with (root / "run.log").open("wb") as log:
            relay = subprocess.Popen(
                backend + ["serve", "--listen", f"127.0.0.1:{backend_port}"],
                env=env, stdout=log, stderr=log,
            )
            proxy = None
            try:
                await_port(backend_port, relay)
                proxy = subprocess.Popen(
                    [str(caddy), "run", "--config", str(config), "--adapter", "caddyfile"],
                    cwd=root, env=env, stdout=log, stderr=log,
                )
                await_port(public_port, proxy)
                untrusted = http.client.HTTPSConnection("localhost", public_port, timeout=5)
                try:
                    try:
                        untrusted.connect()
                    except ssl.SSLCertVerificationError:
                        pass
                    else:
                        raise AssertionError("TLS accepted an untrusted certificate")
                finally:
                    untrusted.close()

                command = {"version": 1, "request_id": "tls", "command": {"op": "event_head"}}
                connection = http.client.HTTPSConnection("localhost", public_port, context=context, timeout=5)
                try:
                    connection.connect()
                    assert connection.sock.version() in {"TLSv1.2", "TLSv1.3"}
                    connection.request("POST", "/v1/command", json.dumps(command), {
                        **authorization, "Content-Type": "application/json",
                    })
                    response = connection.getresponse()
                    assert response.status == 200 and json.load(response)["type"] == "response"
                finally:
                    connection.close()

                upgrade = http.client.HTTPSConnection("localhost", public_port, context=context, timeout=5)
                try:
                    websocket_key = base64.b64encode(os.urandom(16)).decode()
                    upgrade.request("GET", "/v1/ws", headers={
                        **authorization, "Connection": "Upgrade", "Upgrade": "websocket",
                        "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": websocket_key,
                    })
                    response = upgrade.getresponse()
                    digest = hashlib.sha1((websocket_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode())
                    assert response.status == 101
                    assert response.getheader("Sec-WebSocket-Accept") == base64.b64encode(digest.digest()).decode()
                finally:
                    upgrade.close()
            finally:
                if proxy is not None:
                    stop(proxy)
                stop(relay)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("caddy", type=Path)
    args = parser.parse_args()
    verify(args.binary, args.caddy)
    print("Verified certificate validation, authenticated HTTPS and WSS upgrade")
