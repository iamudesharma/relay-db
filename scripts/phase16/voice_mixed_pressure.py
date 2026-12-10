"""Diagnostic tenant fixture for bounded graph, memory and vector reads alongside voice."""

from collections import Counter
import json
import math
import time
from http.client import HTTPException

from voice_duplex_integration import command


OPERATIONS = ("transact", "get", "graph_query", "persistent_memory", "search")
APPLICATION_OPERATIONS = (*OPERATIONS, "index_publish", "index_verify")
WIDTH = 8
MODEL = "voice-pressure-fixture"
VERSION = "1"
DIMENSIONS = 100


def fixture_vector(slot):
    return [1.0, slot / WIDTH] + [0.0] * (DIMENSIONS - 2)


def seed(port, token):
    fact = {"valid_from": 0, "evidence": "voice-pressure-fixture", "inferred": False}
    items = [f"item-{slot}" for slot in range(WIDTH)]
    mutations = [{"op": "put_node", "value": {
        "node": {"id": identity, "properties": {}, "fact": fact}, "labels": ["PressureFixture"],
    }} for identity in ["anchor", *items]]
    mutations.extend({"op": "put_edge", "value": {"edge": {
        "id": f"link-{identity}", "from": "anchor", "to": identity,
        "relationship": "RELATES_TO", "fact": fact,
    }, "properties": {}}} for identity in items)
    graph = command(port, token, "graph_transact", collection="pressure_graph",
                    idempotency_key="pressure-graph-seed", mutations=mutations)
    if not graph["committed"]:
        raise ValueError("pressure graph seed did not commit")

    for slot in range(WIDTH):
        result = command(port, token, "persistent_memory", collection="pressure_memory", request={
            "op": "remember", "id": f"memory-{slot}", "mutation_id": f"pressure-memory-seed-{slot}",
            "input": {"category": "decision", "key": f"option-{slot}", "subject": "pressure-project",
                      "text": f"Fixture option {slot} is available.", "properties": {"slot": slot},
                      "source": {"kind": "application", "reference": f"pressure-fixture-{slot}"}},
        })
        if (result["id"], result["version"]) != (f"memory-{slot}", 1):
            raise ValueError("pressure memory seed did not commit")

    vectors = command(port, token, "graph_transact", collection="pressure_vectors",
                      idempotency_key="pressure-vector-seed", mutations=[
        {"op": "define_search_index", "value": {"source": "vectors", "model": MODEL,
          "model_version": VERSION, "dimensions": DIMENSIONS,
          "max_records": 32, "max_index_bytes": 1 << 20}},
        *[{"op": "upsert_vector", "value": {"id": f"vector-{slot}",
           "values": fixture_vector(slot),
           "metadata": {"model": MODEL, "model_version": VERSION}}} for slot in range(WIDTH)],
    ])
    if not vectors["committed"]:
        raise ValueError("pressure vector seed did not commit")

    for op in OPERATIONS[2:]:
        invoke(port, token, op, 0)


def invoke(port, token, op, ordinal):
    if op == "transact":
        result = command(port, token, op, idempotency_key=f"voice-pressure-{ordinal}", mutations=[
            {"op": "upsert", "collection": "pressure",
             "document": {"id": "fixture", "body": {"position": ordinal}}},
        ])
        valid = result["committed"]
    elif op == "get":
        result = command(port, token, op, collection="pressure", id="fixture")
        valid = result and result["id"] == "fixture"
    elif op == "graph_query":
        result = command(port, token, op, collection="pressure_graph", query={
            "valid_at": 1, "limits": {"timeout_ms": 250},
            "operation": {"op": "neighbors", "start": "anchor", "limit": WIDTH + 1,
                          "step": {"direction": "outgoing", "relationship": "RELATES_TO"}},
        })
        paths = result["data"]["paths"]
        valid = len(paths) == WIDTH and {path["nodes"][-1] for path in paths} == {
            f"item-{slot}" for slot in range(WIDTH)
        }
    elif op == "persistent_memory":
        slot = (ordinal // len(OPERATIONS)) % WIDTH
        result = command(port, token, op, collection="pressure_memory", request={"op": "recall", "query": {
            "category": "decision", "subject": "pressure-project", "properties": {"slot": slot},
            "limit": 2, "timeout_ms": 250,
        }})
        valid = [(record["id"], record["version"]) for record in result["records"]] == [(f"memory-{slot}", 1)]
        valid = valid and result["complete"]
    elif op == "search":
        result = command(port, token, op, collection="pressure_vectors", request={"op": "query", "query": {
            "valid_at": 1, "mode": "exact", "require_complete": True, "limit": 1,
            "max_scan": 2 * WIDTH, "timeout_ms": 250, "vector": {
                "model": MODEL, "model_version": VERSION, "embedding": fixture_vector(0),
            },
        }})
        valid = [hit["id"] for hit in result["hits"]] == ["vector-0"] and not result["incomplete"]
    elif op in ("index_publish", "index_verify"):
        request = {"op": "rebuild", "timeout_ms": 250} if op == "index_publish" else {"op": "verify"}
        reply = command(port, token, "search", collection="pressure_vectors", request=request)
        state = reply["state"]
        valid = state["ready"] and state["source_watermark"] == state["indexed_watermark"]
    else:
        raise ValueError("unknown pressure operation")
    if not valid:
        raise ValueError(f"incorrect pressure result for {op}")


def failure(error):
    if isinstance(error, RuntimeError):
        response = str(error).partition(": HTTP ")[2]
        status, separator, code = response.partition(", ")
        if separator and status.isdecimal():
            status = int(status)
            if status == 429 or code in ("OVERLOADED", "MAINTENANCE"):
                return "refused", status, code
            if code in ("DEADLINE_EXCEEDED", "WRITE_OUTCOME_UNKNOWN"):
                return code.lower(), status, code
            return "server_error", status, code
    if isinstance(error, (OSError, HTTPException)):
        return "transport_error", None, type(error).__name__
    return "validation_error", None, type(error).__name__


def run(port, token, hz, stop_signal, output, operations=OPERATIONS, handlers=None):
    handlers = handlers or {}
    began = time.monotonic()
    ordinal = 0
    counts = {op: Counter() for op in operations}
    latencies = {op: [] for op in operations}
    with output.open("x") as log:
        while not stop_signal.wait(max(0, began + ordinal / hz - time.monotonic())):
            op = operations[ordinal % len(operations)]
            sent = time.monotonic()
            try:
                if op in handlers:
                    handlers[op](ordinal)
                else:
                    invoke(port, token, op, ordinal)
                outcome, status, code = "ok", 200, None
            except (OSError, HTTPException, ValueError, RuntimeError, LookupError, TypeError) as error:
                outcome, status, code = failure(error)
            done = time.monotonic()
            duration_ms = (done - sent) * 1000
            log.write(json.dumps({"ordinal": ordinal, "operation": op, "due_s": ordinal / hz,
                                  "sent_s": sent - began, "done_s": done - began,
                                  "duration_ms": duration_ms, "outcome": outcome,
                                  "http_status": status, "error_code": code}) + "\n")
            counts[op][outcome] += 1
            if outcome == "ok":
                latencies[op].append(duration_ms)
            ordinal += 1
    per_operation = {}
    for op, outcomes in counts.items():
        samples = sorted(latencies[op])
        latency = {"min": samples[0], "max": samples[-1]} if samples else {}
        for percentile in (50, 95, 99):
            if len(samples) >= math.ceil(100 / (100 - percentile)):
                latency[f"p{percentile}"] = samples[math.ceil(len(samples) * percentile / 100) - 1]
        per_operation[op] = {
            "offered": sum(outcomes.values()), "outcomes": dict(outcomes),
            "successful_latency_ms": latency,
        }
    return {"offered": ordinal, "succeeded": sum(outcomes["ok"] for outcomes in counts.values()),
            "refused": sum(outcomes["refused"] for outcomes in counts.values()),
            "elapsed_s": time.monotonic() - began, "rate": hz, "operations": per_operation}
