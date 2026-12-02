#!/usr/bin/env python3
"""Run deterministic agent tasks against a disposable graph-enabled SQLite server."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import hashlib
import json
import os
from pathlib import Path
import platform
from queue import Queue
import socket
import subprocess
import tempfile
from threading import Thread
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

PREFIX = "relaydb_v1_"
CLEAN_ENV = {key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")}


def cli(binary, *args, token=None):
    env = dict(CLEAN_ENV)
    if token is not None:
        env["RELAYDB_API_KEY"] = token
    result = subprocess.run([binary, *args], env=env, text=True, capture_output=True, timeout=15)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return json.loads(result.stdout)


def opener():
    return build_opener(ProxyHandler({}))


def request(origin, token, route, body=None, expected=200):
    buffer = None if body is None else json.dumps(body).encode()
    req = Request(origin + route, data=buffer, headers={
        "Authorization": "Bearer " + token, "Content-Type": "application/json",
    })
    try:
        response = opener().open(req, timeout=5)
    except HTTPError as error:
        response = error
    with response:
        body = json.load(response)
        assert response.status == expected, (route, response.status, body.get("error"))
        return body


@contextmanager
def database(binary):
    with tempfile.TemporaryDirectory(prefix="relaydb-agent-bench-") as directory:
        root = ("--data-dir", directory)
        cli(binary, *root, "init")
        writer = cli(binary, *root, "tenant-create", "agent-bench")["api_key"]
        reader = cli(binary, *root, "credential-issue", "agent-bench", "default", "--role", "reader")["api_key"]
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        origin = f"http://127.0.0.1:{port}"
        server = subprocess.Popen(
            [binary, *root, "serve", "--listen", f"127.0.0.1:{port}"],
            env=CLEAN_ENV, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        )
        try:
            line = server.stderr.readline()
            if "RelayDB listening on" not in line:
                raise RuntimeError("Disposable SQLite server did not start")
            yield origin, port, writer, reader
        finally:
            server.terminate()
            server.communicate(timeout=15)


def task_report(origin, port, writer, reader):
    calls = []

    def tool(token, name, args, expected=200):
        calls.append(name)
        return request(origin, token, "/v1/agent/tools/" + PREFIX + name, args, expected)

    def run(name, workflow):
        before = len(calls)
        start = time.perf_counter_ns()
        workflow()
        return {"scenario": name, "success": True, "tool_calls": len(calls) - before,
                "elapsed_us": (time.perf_counter_ns() - start) // 1000}

    collection = "knowledge"
    fact = {"valid_from": 1, "evidence": "fixture:adr-1", "inferred": False}
    now = time.time_ns() // 1_000_000

    def discover():
        calls.append("capabilities")
        capabilities = request(origin, reader, "/v1/agent/capabilities")
        assert capabilities["backend"] == "sqlite"
        assert PREFIX + "graph_search" in {entry["name"] for entry in capabilities["tools"]}
        assert tool(reader, "query", {"collection": collection})["result"] == []

    def graph():
        operations = [
            {"op": "put_node", "value": {"node": {"id": name, "properties": {}, "fact": fact}, "labels": ["component"]}}
            for name in ("catalog", "storage")
        ]
        operations.append({"op": "put_edge", "value": {"edge": {
            "id": "dependency", "from": "catalog", "to": "storage", "relationship": "depends_on", "fact": fact,
        }, "properties": {}}})
        tool(writer, "graph_mutate", {"collection": collection, "mutations": operations, "idempotency_key": "seed-graph"})
        path = tool(reader, "graph_traverse", {"collection": collection, "start": "catalog", "valid_at": now})
        assert "dependency" in json.dumps(path["result"])

    preference = {"collection": collection, "visibility": "project", "kind": "semantic",
                  "id": "contact", "text": "contact preference is email", "source": "fixture:customer-1"}
    decision = {"collection": collection, "visibility": "project", "kind": "semantic",
                "id": "adr-1", "text": "catalog uses SQLite durability", "source": "fixture:adr-1"}

    def store():
        tool(writer, "memory_create", decision)
        tool(writer, "memory_create", preference)

    def remember():
        result = tool(reader, "memory_recall", {"collection": collection, "visibility": "project", "text": "durability"})
        assert result["result"]["items"][0]["id"] == "adr-1"
        assert result["evidence"][0]["source"] == decision["source"]

    def voice():
        result = tool(reader, "context", {"collection": collection, "visibility": "project", "text": "preference", "limit": 1})
        assert result["result"]["items"][0]["text"] == preference["text"]
        assert result["result"]["strategies"] == ["full_text_valid_memory"]

    def hybrid():
        tool(writer, "vector_put", {"collection": collection, "id": "sqlite", "text": "sqlite durability", "embedding": [1, 0]})
        tool(writer, "vector_put", {"collection": collection, "id": "other", "text": "other subject", "embedding": [0, 1]})
        result = tool(reader, "hybrid_search", {"collection": collection, "text": "durability", "embedding": [1, 0]})
        assert result["result"]["hits"][0]["id"] == "sqlite"
        result = tool(reader, "context", {"collection": collection, "graph_start": "catalog", "embedding": [1, 0]})
        assert {"graph_path", "vector"} <= {item["type"] for item in result["result"]["items"]}

    transaction = {"collection": collection, "idempotency_key": "retry-exact",
                   "mutations": [{"op": "insert", "document": {"id": "txn-1", "body": {"epoch": 1}}}]}

    def reject_write():
        result = tool(reader, "record_mutate", transaction, 403)
        assert result["error"]["code"] == "FORBIDDEN"

    def interrupted():
        calls.append("record_mutate_response_abandoned")
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            connection.request("POST", "/v1/agent/tools/" + PREFIX + "record_mutate",
                               json.dumps(transaction), {"Authorization": "Bearer " + writer, "Content-Type": "application/json"})
            response = connection.getresponse()
            assert response.status == 200
            # The client sees success headers and drops the response body, losing the receipt.
        finally:
            connection.close()
        lookup = {"collection": collection, "id": "txn-1"}
        before = tool(reader, "record_get", lookup)["result"]
        assert before["id"] == "txn-1"
        first = tool(writer, "record_mutate", transaction)
        assert tool(writer, "record_mutate", transaction)["result"] == first["result"]
        assert tool(reader, "record_get", lookup)["result"] == before

    def concurrent():
        with ThreadPoolExecutor(8) as pool:
            results = pool.map(lambda i: tool(writer if i % 2 else reader, "record_get",
                {"collection": collection, "id": "txn-1"}), range(16))
            assert all(row["result"]["body"]["epoch"] == 1 for row in results)

    def budget():
        result = tool(reader, "context", {"collection": collection, "visibility": "project", "text": "preference", "budget_bytes": 16})
        assert result["result"]["items"] == [] and result["evidence"] == []
        assert result["result"]["truncated"] and result["result"]["context_bytes"] <= 16

    scenarios = [
        ("discover_empty_project", discover), ("create_and_traverse_graph", graph),
        ("store_architectural_and_customer_knowledge", store), ("second_agent_recalls_decision", remember),
        ("voice_agent_reads_preference", voice), ("graph_and_vector_hybrid", hybrid),
        ("read_only_write_denied", reject_write), ("recover_interrupted_receipt", interrupted),
        ("concurrent_project_reads", concurrent), ("bounded_context", budget),
    ]
    return [run(name, workflow) for name, workflow in scenarios]


def percentiles(times):
    times.sort()
    samples = len(times)
    return {"samples": samples, "p50_us": times[samples // 2], "p95_us": times[(95 * samples - 1) // 100]}


def measurement(operation, samples):
    times = []
    for _ in range(samples):
        start = time.perf_counter_ns()
        operation()
        times.append((time.perf_counter_ns() - start) // 1000)
    return percentiles(times)


async def voice_comparison(origin, writer, reader, trials=16):
    from websockets.asyncio.client import connect

    async with connect(origin.replace("http://", "ws://") + "/v1/ws",
                       additional_headers={"Authorization": "Bearer " + writer}, proxy=None) as channel:
        async def command(tag, payload):
            await channel.send(json.dumps({"version": 1, "request_id": tag, "command": payload}))
            message = json.loads(await asyncio.wait_for(channel.recv(), 5))
            assert message["request_id"] == tag and message["type"] == "response"
            return message["result"]

        session = await command("setup", {"op": "voice_open", "session_id": "voice-benchmark",
                                         "conversation_id": "fixture", "ttl_seconds": 60})
        fence = session["fence"]
        results = {}
        for background in (False, True):
            await asyncio.sleep(1.05)
            times = []
            for index in range(trials):
                tag = f"{background}-{index}"
                async def advance():
                    start = time.perf_counter_ns()
                    result = await command(tag, {"op": "voice_advance", "fence": fence, "request_id": tag})
                    times.append((time.perf_counter_ns() - start) // 1000)
                    assert result != fence
                    return result
                if background:
                    origin_path = "/v1/agent/tools/" + PREFIX
                    fence, graph, vector = await asyncio.gather(
                        advance(),
                        asyncio.to_thread(request, origin, reader, origin_path + "graph_traverse",
                                          {"collection": "knowledge", "start": "catalog", "valid_at": 2}),
                        asyncio.to_thread(request, origin, reader, origin_path + "hybrid_search",
                                          {"collection": "knowledge", "embedding": [1, 0], "text": "durability"}),
                    )
                    assert "dependency" in json.dumps(graph["result"])
                    assert vector["result"]["hits"][0]["id"] == "sqlite"
                else:
                    fence = await advance()
            label = "with_graph_and_hybrid_reads" if background else "voice_only"
            results[label] = percentiles(times)
        return results


def latency(binary, origin, token, samples, sdk_enabled):
    name = PREFIX + "record_get"
    args = {"collection": "knowledge", "id": "txn-1"}
    route = "/v1/agent/tools/" + name
    env = {**CLEAN_ENV, "RELAYDB_URL": origin, "RELAYDB_API_KEY": token}
    process = subprocess.Popen([binary, "mcp", "stdio"], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, bufsize=1)
    responses = Queue()

    def read_responses():
        for line in process.stdout:
            responses.put(line)
        responses.put(None)

    Thread(target=read_responses, daemon=True).start()

    def rpc(method, params, request_id=None):
        payload = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            payload["id"] = request_id
        process.stdin.write(json.dumps(payload) + "\n")
        process.stdin.flush()
        if request_id is None:
            return None
        line = responses.get(timeout=7)
        assert line is not None, "MCP process ended"
        reply = json.loads(line)
        assert reply["id"] == request_id and "error" not in reply, reply.get("error")
        return reply["result"]

    def mcp_lookup():
        result = rpc("tools/call", {"name": name, "arguments": args}, 2)
        assert not result.get("isError"), result.get("structuredContent")
        assert result["structuredContent"]["result"]["id"] == "txn-1"

    try:
        rpc("initialize", {"protocolVersion":"2025-11-25", "capabilities":{},
                           "clientInfo":{"name":"relaydb-bench", "version":"1"}}, 1)
        rpc("notifications/initialized", {})
        # Isolate the latency arms from the service's per-tenant rate window.
        time.sleep(1.05)
        raw = measurement(lambda: request(origin, token, route, args), samples)
        time.sleep(1.05)
        invoked = measurement(lambda: cli(binary, "--url", origin, "call", name,
                                          "--args", json.dumps(args), token=token), samples)
        time.sleep(1.05)
        mcp_lookup()
        results = {
            "python_urllib_http_new_connection": raw,
            "rust_cli_fresh_process": invoked,
            "mcp_stdio_warm_session": measurement(mcp_lookup, samples),
        }
        if sdk_enabled:
            from relaydb import RelayClient

            time.sleep(1.05)
            sdk = RelayClient(origin, token)
            with asyncio.Runner() as runner:
                def sdk_lookup():
                    result = runner.run(sdk.call_tool(name, args))
                    assert result["result"]["id"] == "txn-1"
                sdk_lookup()
                results["python_sdk_event_loop_warm"] = measurement(sdk_lookup, samples)
        return results
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--python-sdk", action="store_true", help="measure the Python SDK and direct voice comparison")
    args = parser.parse_args()
    if not 1 <= args.samples <= 80:
        parser.error("--samples must be 1..80")
    binary = str(args.binary.resolve())
    with args.binary.open("rb") as artifact:
        digest = hashlib.file_digest(artifact, "sha256").hexdigest()
    with database(binary) as (origin, port, writer, reader):
        results = task_report(origin, port, writer, reader)
        report = {"environment": platform.platform(), "python": platform.python_version(),
                  "binary_sha256": digest, "backend": "sqlite", "scenarios": results,
                  "latency": latency(binary, origin, reader, args.samples, args.python_sdk)}
        if args.python_sdk:
            report["direct_websocket_voice_advance"] = asyncio.run(voice_comparison(origin, writer, reader))
        print(json.dumps(report, indent=2))
