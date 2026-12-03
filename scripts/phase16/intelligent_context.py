"""Compare bounded intelligent context with the archived graph-memory controls."""
import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path
import time

from graph_memory_context import (
    AT, CATEGORY, COLLECTION, GRAPH, HOLDOUTS, LIMIT, MODEL, Paced,
    SCRIPTS, axis, database, emit, evidence_signature, host, host_pressure,
    invoke, make_sampler, percentile, seed_cases, sha, size, subject,
)
from relaydb import ProtocolError, RelayClient


ARMS = ("two_requests", "graph_memory", "intelligent")


def query(topic, position):
    return {
        "memory_collection": COLLECTION,
        "sources": {
            "graph": {
                "collection": GRAPH, "start": {"by": "id", "id": f"anchor-{topic}"},
                "step": {"direction": "outgoing", "relationship": "RELATES_TO"},
                "path_limit": 12, "limits": {"timeout_ms": 1000},
            },
            "lexical": HOLDOUTS[position][1],
            "semantic": {**MODEL, "values": axis(position)},
            "structured": True,
        },
        "recall": {
            "category": CATEGORY, "subject": subject(topic),
            "valid_at_ms": AT, "limit": LIMIT,
            "properties": {"environment": "production"}, "timeout_ms": 1000,
        },
        "candidate_budget": 32,
    }


def comparison_signatures(context, links):
    aliases = {
        (link["retained_as"]["id"], link["retained_as"]["version"]):
        (link["memory_id"], link["memory_version"])
        for link in links if link.get("retained_as") is not None
    }
    alias_ids = {alias[0]: original[0] for alias, original in aliases.items()}
    conflicts = [
        {**conflict,
         "preferred_id": alias_ids.get(conflict["preferred_id"], conflict["preferred_id"]),
         "competing_ids": [alias_ids.get(identity, identity) for identity in conflict["competing_ids"]]}
        for conflict in context["conflicts"]
    ]
    return [
        (*aliases.get((row["id"], row["version"]), (row["id"], row["version"])),
         row["source"], row["source_verification"])
        for row in context["records"]
    ], conflicts, len(aliases)


def matches_record(row, canonical, expected):
    identity, version, source, verification = canonical
    labeled_version, labeled = expected.get(identity, (None, None))
    defaults = {"classification": "explicit", "polarity": "neutral"}
    return labeled_version == version and source == labeled["source"] and (
        verification == ("verified_finalized_turn" if source["kind"] == "conversation" else "supplied")
        and all(row.get(field) == labeled.get(field, defaults.get(field)) for field in (
            "category", "key", "subject", "text", "properties", "classification",
            "polarity", "related_entities", "valid_from_ms", "valid_until_ms", "retention_until_ms",
        ))
    )


async def request(client, topic, position, arm):
    if arm != "intelligent":
        context, links, candidates, payload, work = await invoke(
            client, topic, position, arm == "graph_memory",
        )
        return context, links, candidates, payload, work, context["complete"]
    answer = await client.intelligent_context(query(topic, position))
    assert [row["source"] for row in answer["sources"]] == ["graph", "semantic", "lexical", "structured"]
    assert sum(row["candidate_budget"] for row in answer["sources"]) == 32
    return (answer["context"], answer["links"], answer["sources"][0]["eligible_candidates"],
            size(answer), {"graph": answer["graph"], "sources": answer["sources"]}, answer["complete"])


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    sample = make_sampler()
    binary_hash = sha(args.binary)
    rows = []
    comparisons = []
    with (args.output / "observations.jsonl").open("x") as out:
        emit(out, event="configuration", backend=args.backend, rounds=args.rounds,
             binary_sha256=binary_hash, workload_sha256=sha(__file__),
             control_sha256=sha(SCRIPTS / "phase16/graph_memory_context.py"),
             fixture_sha256=sha(SCRIPTS / "phase15_3/memory_corpus.py"),
             host=host(), pressure=host_pressure(), pace_ms=25,
             transport="authenticated_loopback_http")
        with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
            limited = db.local("credential-issue", "bench", "default", "--role", "reader",
                               "--collection", GRAPH)["api_key"]
            with db.running():
                client = Paced(db.clients["bench"])
                labels = await seed_cases(client)
                client.interval = .025
                emit(out, event="resources", stage="before", values=sample(db.process.pid))
                for repetition in range(args.rounds):
                    for position, (topic, *_terms) in enumerate(HOLDOUTS):
                        pair = {}
                        offset = (repetition + position) % len(ARMS)
                        for arm in ARMS[offset:] + ARMS[:offset]:
                            await client.wait()
                            started = time.perf_counter_ns()
                            try:
                                context, links, candidates, payload, work, complete = await request(
                                    client.client, topic, position, arm,
                                )
                            except ProtocolError as error:
                                elapsed = (time.perf_counter_ns() - started) / 1e6
                                row = {"arm": arm, "status": error.code, "reason": error.reason}
                            else:
                                elapsed = (time.perf_counter_ns() - started) / 1e6
                                records, conflicts, retained_aliases = comparison_signatures(context, links)
                                expected = labels[topic]["active"]
                                matches = [matches_record(row, signature, expected)
                                           for row, signature in zip(context["records"], records, strict=True)]
                                correct = sum(matches)
                                exact_ids = sum(matched and row["id"] == signature[0]
                                                for row, signature, matched in zip(context["records"], records, matches, strict=True))
                                pair[arm] = (records, conflicts, evidence_signature(links))
                                row = dict(arm=arm, status="ok", correct=correct, returned=len(records),
                                           labeled=len(expected), candidates=candidates, complete=complete,
                                           response_bytes=payload, round_trips=2 if arm == "two_requests" else 1,
                                           context_bytes=context["context_bytes"], work=work,
                                           exact_id_hits=exact_ids, retained_aliases=retained_aliases)
                            row.update(topic=topic, repetition=repetition, ms=elapsed)
                            rows.append(row)
                            emit(out, event="query", **row)
                        if len(pair) == len(ARMS):
                            records, conflicts, evidence = pair["graph_memory"]
                            selected, selected_conflicts, selected_evidence = pair["intelligent"]
                            comparison = dict(
                                matching_records=sorted(records, key=lambda record: record[0]) == sorted(
                                    selected, key=lambda record: record[0],
                                ),
                                ordered=selected == records,
                                matching_conflicts=selected_conflicts == conflicts,
                                matching_evidence=selected_evidence == evidence,
                                matching_controls=pair["two_requests"] == pair["graph_memory"],
                            )
                            comparisons.append(comparison)
                            emit(out, event="comparison", topic=topic, repetition=repetition,
                                 **comparison)
                selection = query(HOLDOUTS[0][0], 0)
                prohibited = RelayClient(db.endpoint, limited)
                try:
                    await prohibited.intelligent_context(selection)
                except ProtocolError as error:
                    assert error.code == "FORBIDDEN"
                else:
                    raise AssertionError("graph-only credential accessed composed memory")
                outsider = await db.clients["outside"].intelligent_context(selection)
                assert not outsider["context"]["records"] and not outsider["links"]
                emit(out, event="authorization", graph_only="FORBIDDEN", outside_records=0)
                emit(out, event="resources", stage="after", values=sample(db.process.pid))
        emit(out, event="host", stage="after", pressure=host_pressure())
    assert sha(args.binary) == binary_hash
    report = {}
    for arm in ARMS:
        attempted = [row for row in rows if row["arm"] == arm]
        successful = [row for row in attempted if row["status"] == "ok"]
        elapsed = [row["ms"] for row in successful]
        report[arm] = dict(
            outcomes=Counter(row["status"] for row in attempted),
            p50_ms=percentile(elapsed, .50), p95_ms=percentile(elapsed, .95),
            p99_ms=percentile(elapsed, .99), round_trips=2 if arm == "two_requests" else 1,
            response_bytes_p95=percentile([row["response_bytes"] for row in successful], .95),
            candidate_counts=sorted({row["candidates"] for row in successful}),
            correct=sum(row["correct"] for row in successful),
            exact_id_hits=sum(row["exact_id_hits"] for row in successful),
            retained_aliases=sum(row["retained_aliases"] for row in successful),
            returned=sum(row["returned"] for row in successful),
            incomplete=sum(not row["complete"] for row in successful),
        )
    matching = dict(Counter(key for row in comparisons for key, passed in row.items() if passed))
    summary = dict(arms=report, comparisons=len(comparisons), matching=matching)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))
    assert all(metrics["outcomes"] == {"ok": args.rounds * len(HOLDOUTS)} for metrics in report.values())
    assert all(metrics["correct"] == metrics["returned"] == args.rounds * 24 for metrics in report.values())
    assert all(matching.get(key) == len(comparisons) for key in (
        "matching_records", "matching_conflicts", "matching_evidence", "matching_controls",
    ))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 33), default=5)
    if not __debug__:
        parser.error("qualification requires assertions")
    asyncio.run(run(parser.parse_args()))
