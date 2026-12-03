#!/usr/bin/env python3
"""Exercise the real relaydb CLI/listener with disposable, private data roots."""
import argparse
import base64
import collections
import datetime as dt
import hashlib
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def probe(binary, native):
    with tempfile.TemporaryDirectory(prefix="relaydb-transport-") as tmp:
        args = [str(binary), "--data-dir", tmp]
        if native:
            args.extend(["--native-storage", "--global-wal"])

        def admin(*arguments):
            run = subprocess.run(args + list(arguments), capture_output=True, check=True, timeout=30)
            return json.loads(run.stdout)

        admin("init", "--shards", "4")
        alpha = admin("tenant-create", "alpha")["api_key"]
        beta = admin("tenant-create", "beta")["api_key"]
        started = utc()
        server = subprocess.Popen(
            args + ["serve", "--listen", "127.0.0.1:0", "--max-connections", "2", "--metrics-on-shutdown"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        try:
            line = server.stderr.readline()
            prefix = "RelayDB listening on 127.0.0.1:"
            if not line.startswith(prefix):
                raise RuntimeError("disposable listener failed to start: " + line.strip())
            port = int(line[len(prefix):])
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            seq = 0

            def command(key, operation, connection=conn):
                nonlocal seq
                seq += 1
                msg = {"version": 1, "request_id": str(seq), "command": operation}
                headers = {"Content-Type": "application/json"}
                if key:
                    headers["Authorization"] = f"Bearer {key}"
                connection.request("POST", "/v1/command", json.dumps(msg), headers)
                response = connection.getresponse()
                return response.status, json.loads(response.read())

            head = {"op": "event_head"}
            code, _ = command(None, head)
            assert code == 401
            write = {
                "op": "transact", "idempotency_key": "capture",
                "mutations": [{"op": "insert", "collection": "messages",
                               "document": {"id": "one", "body": {"topic": "evidence"}}}]
            }
            assert command(alpha, write)[0] == 200
            assert command(alpha, write)[0] == 200
            own = {"op": "get", "collection": "messages", "id": "one"}
            assert command(alpha, own)[1]["result"]["body"] == {"topic": "evidence"}
            assert command(beta, own)[1]["result"] is None
            state = command(alpha, head)[1]["result"]
            assert state["sequence"] == 1

            # Hold the second permit with an authenticated upgraded socket. The
            # persistent HTTP client owns the first permit. The third TCP handshake
            # may enter the OS backlog but cannot complete an HTTP command.
            ws = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            nonce = base64.b64encode(os.urandom(16)).decode()
            ws.request("GET", "/v1/ws", headers={
                "Authorization": f"Bearer {alpha}", "Connection": "Upgrade", "Upgrade": "websocket",
                "Sec-WebSocket-Key": nonce, "Sec-WebSocket-Version": "13"})
            handshake = ws.getresponse()
            expected_accept = base64.b64encode(hashlib.sha1(
                (nonce + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
            assert handshake.status == 101
            assert handshake.getheader("Sec-WebSocket-Accept") == expected_accept
            overflow = http.client.HTTPConnection("127.0.0.1", port, timeout=0.15)
            try:
                command(beta, head, overflow)
            except TimeoutError:
                capacity_held = True
            else:
                raise AssertionError("a third command completed with both permits held")
            finally:
                overflow.close()
            handshake.close()
            ws.close()

            # An incomplete authenticated body occupies one connection for at most
            # the body deadline. A different tenant can still use the other permit.
            with socket.create_connection(("127.0.0.1", port), timeout=6) as slow:
                slow.sendall((f"POST /v1/command HTTP/1.1\r\nHost: localhost\r\n"
                              f"Authorization: Bearer {beta}\r\nConnection: close\r\n"
                              "Content-Length: 500\r\nContent-Type: application/json\r\n\r\n{").encode())
                assert command(alpha, head)[0] == 200
                status_line = slow.makefile("rb").readline()
                assert status_line.startswith(b"HTTP/1.1 504 "), status_line

            # Keep the bounded, one-tenant rate window distinct from database queue
            # admission. 125 reads against a single cached row are sufficient here.
            counts = collections.Counter()
            start = time.monotonic()
            for _ in range(125):
                code, msg = command(alpha, head)
                counts[str(code)] += 1
                if code != 200:
                    assert code == 429 and msg["error"]["code"] == "RATE_LIMITED", (code, msg)
            burst_seconds = time.monotonic() - start
            assert counts["429"] > 0, "burst did not exercise the limiter"
            assert command(beta, head)[0] == 200
            conn.close()
            server.send_signal(signal.SIGINT)
            metrics, _ = server.communicate(timeout=15)
            assert server.returncode == 0
            return {
                "backend": "native_global" if native else "sqlite",
                "started_utc": started, "finished_utc": utc(),
                "shards": 4, "max_connections": 2, "admitted_websocket_upgrade": 101,
                "third_connection_held_150ms": capacity_held, "partial_body_deadline_http": 504,
                "unauthenticated_http": 401, "cross_tenant_get": "absent",
                "duplicate_write_event_count": state["sequence"],
                "burst_head_reads": 125, "burst_seconds": round(burst_seconds, 6),
                "burst_http_status": dict(counts), "other_tenant_during_rate_limit": 200,
                "shutdown": json.loads(metrics)
            }
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with binary.open("rb") as f:
        print(json.dumps({"binary_sha256": hashlib.file_digest(f, "sha256").hexdigest()}), flush=True)
    for mode in [False, True]:
        print(json.dumps(probe(binary, mode), separators=(",", ":")), flush=True)
