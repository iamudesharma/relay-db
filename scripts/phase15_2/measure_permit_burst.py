"""Compare paced and simultaneous authenticated read requests in a private runtime."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import platform
import sys
from threading import Barrier, BrokenBarrierError
import time
from urllib.parse import urlsplit


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / "phase12"))
from mixed_memory import Tenant, mixed, timing_header
from runtime import database, sha
from relaydb import ProtocolError, RelayClient

from analyze_permit_trace import analyze, write


RATE = 60
DRAIN_SECONDS = 0.25
TRACE_HEADER = "X-RelayDB-Permit-Trace"
MAX_RESPONSE = 512 * 1024
MIX = ("context", "ann", "memory_read", "graph", "context", "lexical")
CURRENT = ContextVar("permit_fixture_request")


class Gate:
    def __init__(self, width):
        self.released_ns = None
        self.barrier = Barrier(width, action=self.stamp, timeout=5)

    def stamp(self):
        self.released_ns = time.monotonic_ns()


@dataclass(frozen=True)
class Arrival:
    case: str
    repeat: int
    arm: str
    slot: int
    lane: str
    serial: int
    tenant: str
    scheduled_ns: int
    dispatched_ns: int
    gate: Gate | None


class Transport:
    def __init__(self, endpoint, width):
        origin = urlsplit(endpoint)
        if origin.scheme != "http" or origin.hostname != "127.0.0.1" or not origin.port:
            raise ValueError("the permit diagnostic requires its private loopback fixture")
        self.connections = [HTTPConnection(origin.hostname, origin.port, timeout=5) for _ in range(width)]

    def close(self):
        for connection in self.connections:
            connection.close()

    def warm(self, credentials):
        for slot, (connection, credential) in enumerate(zip(self.connections, credentials, strict=True)):
            command = {"version": 1, "request_id": f"warm-{slot}", "command": {"op": "event_head"}}
            value, code, _, stats = self.exchange(connection, credential, json.dumps(command).encode())
            if code or not value.get("result") or stats["trace"] is not None or connection.sock is None:
                raise RuntimeError(f"loopback keep-alive or opt-in isolation failed for slot {slot}")

    def exchange(self, connection, credential, payload, gate=None, traced=False):
        spans = {"worker_started_ns": time.monotonic_ns(), "trace": None, "trace_header_error": None}
        headers = {"Authorization": f"Bearer {credential}", "Content-Type": "application/json"}
        if traced:
            headers.update({TRACE_HEADER: "1", "X-RelayDB-Timing": "1"})
        try:
            spans["connection_reused"] = connection.sock is not None
            if not spans["connection_reused"]:
                connection.connect()
            if gate is not None:
                spans["gate_ready_ns"] = time.monotonic_ns()
                gate.barrier.wait()
                spans["gate_released_ns"] = gate.released_ns
            spans["send_started_ns"] = time.monotonic_ns()
            connection.request("POST", "/v1/command", payload, headers)
            spans["request_sent_ns"] = time.monotonic_ns()
            with connection.getresponse() as response:
                spans["headers_ns"] = time.monotonic_ns()
                spans["http_status"] = response.status
                spans.update(timing_header(response.getheader("Server-Timing")))
                header = response.getheader(TRACE_HEADER)
                if header is not None:
                    try:
                        spans["trace"] = json.loads(header)
                        if not isinstance(spans["trace"], dict):
                            raise ValueError("permit response header must be an object")
                    except ValueError:
                        spans["trace_header_error"] = "invalid_permit_header"
                body = response.read(MAX_RESPONSE + 1)
            spans["body_completed_ns"] = time.monotonic_ns()
            spans["response_bytes"] = len(body)
            if len(body) > MAX_RESPONSE:
                connection.close()
                return {}, "FRAME_TOO_LARGE", None, spans
            value = json.loads(body)
            if not isinstance(value, dict):
                raise ValueError("expected a JSON command envelope")
            error = value.get("error", {})
            code = error.get("code") if isinstance(error, dict) else "INVALID_RESPONSE"
            reason = error.get("reason") if isinstance(error, dict) else None
            if not code and "result" not in value:
                code = "INVALID_RESPONSE"
            return value, code, reason if isinstance(reason, str) else None, spans
        except BrokenBarrierError:
            return {}, "FIXTURE_GATE_TIMEOUT", None, spans
        except (OSError, HTTPException, ValueError):
            connection.close()
            return {}, "FIXTURE_TRANSPORT_ERROR", None, spans


class TracedClient(RelayClient):
    def __init__(self, endpoint, credential, transport, executor, out):
        super().__init__(endpoint, credential)
        self.credential = credential
        self.transport = transport
        self.executor = executor
        self.out = out

    async def _exchange(self, url, data, opener=None, timeout=12):
        if url != self._http or not data:
            raise ValueError("permit diagnostic only accepts authenticated HTTP commands")
        arrival = CURRENT.get()
        command = json.loads(data)["command"]
        digest = sha256(json.dumps(command, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        submitted = time.monotonic_ns()
        value, code, reason, spans = await asyncio.get_running_loop().run_in_executor(
            self.executor, self.transport.exchange, self.transport.connections[arrival.slot],
            self.credential, data, arrival.gate, True,
        )
        self.out.write(json.dumps({
            "kind": "request", "arm": arrival.arm, "case": arrival.case, "repeat": arrival.repeat,
            "slot": arrival.slot, "serial": arrival.serial, "tenant": arrival.tenant, "lane": arrival.lane,
            "operation": command["op"], "request_sha256": digest,
            "scheduled_ns": arrival.scheduled_ns, "dispatched_ns": arrival.dispatched_ns,
            "client_submitted_ns": submitted, "client_completed_ns": time.monotonic_ns(),
            "status": code or "ok", "reason": reason, **spans,
        }, separators=(",", ":")) + "\n")
        if code:
            raise ProtocolError(code, reason)
        return value


async def wave(tenants, case, repeat, arm, width):
    gate = Gate(width) if arm == "burst" else None
    start = time.monotonic_ns() + 20_000_000

    async def execute(slot):
        tenant = tenants[slot % len(tenants)]
        lane = "context" if case == "context" else MIX[slot % len(MIX)]
        due = start if gate else start + slot * 1_000_000_000 // RATE
        await asyncio.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
        serial = repeat * width + slot
        token = CURRENT.set(Arrival(case, repeat, arm, slot, lane, serial, tenant.name,
                                    due, time.monotonic_ns(), gate))
        try:
            await tenant.op(lane, serial)
        except ProtocolError:
            # All server outcomes and any probe transport failure are recorded in the raw trace.
            pass
        finally:
            CURRENT.reset(token)

    await asyncio.gather(*(execute(slot) for slot in range(width)))
    await asyncio.sleep(DRAIN_SECONDS)


async def run(args):
    binary = args.binary.resolve()
    fingerprint = sha(binary)
    for key in tuple(os.environ):
        if key.startswith("RELAYDB_"):
            del os.environ[key]
    os.environ["RELAYDB_PERMIT_TRACE"] = "1"
    args.output.mkdir(parents=True)
    raw = args.output / "requests.jsonl"
    with raw.open("x") as out, database(binary, args.backend, mixed.TENANTS) as db:
        out.write(json.dumps({"kind": "configuration", "binary_sha256": fingerprint,
                              "driver_sha256": sha(Path(__file__)), "backend": args.backend,
                              "platform": platform.platform(), "private_loopback": True,
                              "pace_requests_per_second": RATE, "width": args.width, "repeats": args.repeats,
                              "cases": ["context", "mixed"], "sources_per_tenant": mixed.SOURCES,
                              "tenants": list(mixed.TENANTS), "drain_seconds": DRAIN_SECONDS}) + "\n")
        with db.running():
            tenants = [Tenant(name, db.clients[name]) for name in mixed.TENANTS]
            for tenant in tenants:
                await tenant.seed()
            transport = Transport(db.endpoint, args.width)
            with ThreadPoolExecutor(max_workers=args.width, thread_name_prefix="permit-fixture") as executor:
                try:
                    keys = [db.keys[tenants[i % len(tenants)].name] for i in range(args.width)]
                    transport.warm(keys)
                    for tenant in tenants:
                        tenant.client = TracedClient(db.endpoint, db.keys[tenant.name], transport, executor, out)
                    for case in ("context", "mixed"):
                        for repeat in range(1, args.repeats + 1):
                            arms = ("paced", "burst") if repeat % 2 else ("burst", "paced")
                            for arm in arms:
                                await wave(tenants, case, repeat, arm, args.width)
                finally:
                    transport.close()
    if sha(binary) != fingerprint:
        raise RuntimeError("benchmark executable changed during the probe")
    report = analyze(raw)
    write(args.output / "summary.json", report)
    return int(not report["valid_capture"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new raw and analyzed evidence directory")
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--width", type=int, default=16, choices=range(4, 17), metavar="4–16")
    parser.add_argument("--repeats", type=int, default=4, choices=range(1, 17), metavar="1–16")
    sys.exit(asyncio.run(run(parser.parse_args())))


if __name__ == "__main__":
    main()
