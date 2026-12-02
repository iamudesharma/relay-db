"""Measure one authenticated graph-memory request against the two-call workflow."""
import argparse
import asyncio
from collections import Counter
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / "phase15_3"))
from memory_corpus import (
    AT, CATEGORY, COLLECTION, GRAPH, HOLDOUTS, LIMIT, MODEL, Paced, axis,
    database, emit, host, host_pressure, make_sampler, seed_cases, sha, subject,
)
from relaydb import ProtocolError, RelayClient


def size(value):
    return len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())


def percentile(values, fraction):
    if values:
        return sorted(values)[math.ceil(len(values) * fraction) - 1]
    return None


def composition(topic, step, recall):
    return {
        "graph_collection": GRAPH, "memory_collection": COLLECTION,
        "start": {"by": "id", "id": f"anchor-{topic}"}, "step": step,
        "valid_at_ms": AT, "path_limit": 12, "limits": {"timeout_ms": 1000},
        "recall": recall,
    }


async def invoke(client, topic, position, composed):
    step = {"direction": "outgoing", "relationship": "RELATES_TO"}
    recall = {
        "category": CATEGORY, "text": HOLDOUTS[position][1], "subject": subject(topic),
        "embedding": {**MODEL, "values": axis(position)}, "limit": LIMIT,
        "properties": {"environment": "production"}, "timeout_ms": 1000,
    }
    if composed:
        reply = await client.graph_memory_context(composition(topic, step, recall))
        assert reply["graph_complete"]
        return (
            reply["context"], reply["links"], reply["candidate_revisions"], size(reply),
            {"initial": reply["graph_work"], "confirmation": reply["confirmation_work"]},
        )
    graph = await client.graph_query(GRAPH, {
        "valid_at": AT, "limits": {"timeout_ms": 1000}, "operation": {
            "op": "neighbors", "start": f"anchor-{topic}", "limit": 13, "step": step,
        },
    })
    links = [{
        "memory_id": path["nodes"][-1],
        "memory_version": path["edges"][0]["properties"]["memory_version"],
        "edge_id": path["edges"][0]["edge"]["id"],
        "edge_version": path["edges"][0]["version"],
        "relationship": path["edges"][0]["edge"]["relationship"],
        "evidence": path["edges"][0]["edge"]["fact"]["evidence"],
    } for path in graph["data"]["paths"][:12]]
    identities = sorted((link["memory_id"], link["memory_version"]) for link in links)
    context = await client.persistent_memory(COLLECTION, {
        "op": "recall", "query": {**recall, "valid_at_ms": AT, "identities": [
            {"id": identity, "version": version} for identity, version in identities
        ]},
    })
    return context, links, len(identities), size(graph) + size(context), {"initial": graph["work"]}


def evidence_signature(links):
    return sorted((link["memory_id"], link["memory_version"], link["edge_id"],
                   link["edge_version"], link["evidence"]) for link in links)


def sdk_checks(db, dart):
    request = json.dumps(composition(HOLDOUTS[0][0], {
        "direction": "outgoing", "relationship": "RELATES_TO",
    }, {"limit": LIMIT, "timeout_ms": 1000}))
    env = {
        **{key: value for key, value in os.environ.items() if not key.startswith("RELAYDB_")},
        "RELAYDB_ENDPOINT": db.endpoint,
        "RELAYDB_API_KEY": db.keys["bench"],
    }
    root = SCRIPTS.parent
    javascript = """
import assert from "node:assert/strict";
import { RelayClient } from "./sdks/javascript/index.js";
const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const result = await client.graphMemoryContext(JSON.parse(process.argv[1]));
assert.equal(result.context.records.length, 3);
assert.equal(result.links.length, 3);
assert.equal(result.complete, true);
"""
    subprocess.run(["node", "--input-type=module", "-e", javascript, request],
                   env=env, cwd=root, check=True, timeout=15)
    supported = ["python", "javascript"]
    if dart:
        subprocess.run([str(dart), "run", "sdks/dart/test/graph_memory_context.dart", request],
                       env=env, cwd=root, check=True, timeout=20)
        supported.append("dart")
    return supported


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    sample = make_sampler()
    binary_hash = sha(args.binary)
    rows = []
    with (args.output / "observations.jsonl").open("x") as out:
        emit(out, event="configuration", backend=args.backend, rounds=args.rounds,
             binary_sha256=binary_hash, workload_sha256=sha(__file__),
             fixture_sha256=sha(SCRIPTS / "phase15_3/memory_corpus.py"),
             host={**host(), "page_cache": "same live server, OS cache retained"}, pressure=host_pressure(),
             pace_ms=25, transport="authenticated_loopback_http")
        with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
            limited = db.local("credential-issue", "bench", "default", "--role", "reader",
                               "--collection", GRAPH)["api_key"]
            with db.running():
                paced = Paced(db.clients["bench"])
                labels = await seed_cases(paced)
                paced.interval = 0.025
                emit(out, event="resources", stage="before", values=sample(db.process.pid))
                for repetition in range(args.rounds):
                    for position, (topic, *_terms) in enumerate(HOLDOUTS):
                        paired = {}
                        arms = (False, True) if (repetition + position) % 2 == 0 else (True, False)
                        for composed in arms:
                            await paced.wait()
                            started = time.perf_counter_ns()
                            arm = "single_request" if composed else "two_requests"
                            try:
                                context, links, candidates, response_bytes, work = await invoke(
                                    paced.client, topic, position, composed,
                                )
                            except ProtocolError as error:
                                row = dict(arm=arm, topic=topic, repetition=repetition,
                                           status=error.code, reason=error.reason,
                                           ms=(time.perf_counter_ns() - started) / 1e6)
                            else:
                                ms = (time.perf_counter_ns() - started) / 1e6
                                records = context["records"]
                                paired[arm] = (records, context["conflicts"], evidence_signature(links))
                                expected = labels[topic]["active"]
                                correct = sum(
                                    expected.get(record["id"], (None, None))[0] == record["version"]
                                    and record["source"] == expected[record["id"]][1]["source"]
                                    and record["source_verification"] == (
                                        "verified_finalized_turn" if record["source"]["kind"] == "conversation"
                                        else "supplied"
                                    )
                                    for record in records
                                )
                                row = dict(arm=arm, topic=topic, repetition=repetition, status="ok",
                                           ms=ms, candidates=candidates, returned=len(records),
                                           labeled=len(expected), correct=correct, complete=context["complete"],
                                           response_bytes=response_bytes, context_bytes=context["context_bytes"],
                                           round_trips=1 if composed else 2, work=work)
                            rows.append(row)
                            emit(out, event="query", **row)
                        if len(paired) == 2:
                            assert paired["single_request"] == paired["two_requests"]
                prohibited = RelayClient(db.endpoint, limited)
                try:
                    await invoke(prohibited, HOLDOUTS[0][0], 0, True)
                except ProtocolError as error:
                    assert error.code == "FORBIDDEN"
                else:
                    raise AssertionError("graph-only credential accessed composed memory")
                outside, *_rest = await invoke(db.clients["outside"], HOLDOUTS[0][0], 0, True)
                assert not outside["records"]
                emit(out, event="authorization", graph_only="FORBIDDEN", outside_records=0)
                emit(out, event="resources", stage="after", values=sample(db.process.pid))
                emit(out, event="sdk", verified=sdk_checks(db, args.dart))
        emit(out, event="host", stage="after", pressure=host_pressure())
    assert sha(args.binary) == binary_hash
    summary = {}
    for arm in ("two_requests", "single_request"):
        attempted = [row for row in rows if row["arm"] == arm]
        successful = [row for row in attempted if row["status"] == "ok"]
        elapsed = [row["ms"] for row in successful]
        summary[arm] = dict(
            outcomes=Counter(row["status"] for row in attempted),
            p50_ms=percentile(elapsed, 0.5), p95_ms=percentile(elapsed, 0.95),
            p99_ms=percentile(elapsed, 0.99),
            response_bytes_p95=percentile([row["response_bytes"] for row in successful], 0.95),
            candidate_counts=sorted(set(row["candidates"] for row in successful)),
            returned=sum(row["returned"] for row in successful),
            correct=sum(row["correct"] for row in successful),
            incomplete=sum(not row["complete"] for row in successful),
        )
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))
    assert all(metrics["outcomes"] == {"ok": args.rounds * len(HOLDOUTS)}
               for metrics in summary.values())
    assert all(metrics["correct"] == metrics["returned"] == args.rounds * 24
               for metrics in summary.values())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 33), default=5)
    parser.add_argument("--dart", type=Path)
    if not __debug__:
        parser.error("qualification requires assertions")
    asyncio.run(run(parser.parse_args()))
