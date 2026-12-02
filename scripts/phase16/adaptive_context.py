"""Compare fixed and adaptive context over matched authorized relevance probes."""
import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path
import time

from graph_memory_context import (
    GRAPH, HOLDOUTS, Paced, SCRIPTS, database, emit, evidence_signature,
    host, host_pressure, make_sampler, percentile, seed_cases, sha, size,
)
from intelligent_context import comparison_signatures, matches_record, query
from relaydb import ProtocolError, RelayClient


PARAPHRASES = (
    "restore the earlier dispatch policy following interrupted forwarding",
    "resume an existing approval after connection loss",
    "maximum operating temperature for monitored heating",
    "restrict troubleshooting to the operator interface",
    "preserve a restoration copy when changing storage formats",
    "review evidence from two evaluation periods before enabling a change",
    "retain the amended account and its independent original",
    "confirm a stopped operation before sending it again",
)


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    sample = make_sampler()
    binary_hash = sha(args.binary)
    rows = []
    ordered_matches = 0
    with (args.output / "observations.jsonl").open("x") as out:
        emit(out, event="configuration", backend=args.backend, rounds=args.rounds,
             binary_sha256=binary_hash, workload_sha256=sha(__file__),
             control_sha256=sha(SCRIPTS / "phase16/intelligent_context.py"),
             fixture_sha256=sha(SCRIPTS / "phase15_3/memory_corpus.py"),
             transport="authenticated_loopback_http", pace_ms=25,
             shard_count=4, readers_per_shard=1,
             durability="sqlite_wal_full" if args.backend == "sqlite" else "native_global_wal",
             host=host(), pressure=host_pressure())
        with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
            limited = db.local("credential-issue", "bench", "default", "--role", "reader",
                               "--collection", GRAPH)["api_key"]
            with db.running():
                client = Paced(db.clients["bench"])
                caps = await client.client.capabilities()
                assert caps["adaptive_intelligent_context"] is True
                emit(out, event="capabilities", adaptive_intelligent_context=True)
                labels = await seed_cases(client)
                client.interval = .025
                emit(out, event="resources", stage="before", values=sample(db.process.pid))
                for turn in range(args.rounds):
                    for position, (topic, *_terms) in enumerate(HOLDOUTS):
                        request = query(topic, position)
                        request["sources"]["lexical"] = PARAPHRASES[position]
                        request["max_context_tokens"] = 4096
                        expected = labels[topic]["active"]
                        compared = {}
                        order = ("fixed", "adaptive") if (turn + position) % 2 == 0 else ("adaptive", "fixed")
                        for arm in order:
                            await client.wait()
                            started = time.perf_counter_ns()
                            try:
                                result = await client.client.intelligent_context({**request, "execution": arm})
                            except ProtocolError as error:
                                row = dict(status=error.code, reason=error.reason,
                                           elapsed_ms=(time.perf_counter_ns() - started) / 1e6)
                            else:
                                elapsed_ms = (time.perf_counter_ns() - started) / 1e6
                                assert result["execution"]["mode"] == arm
                                assert result["token_budget"]["estimated_tokens"] <= request["max_context_tokens"]
                                assert sum(item["candidate_budget"] for item in result["sources"]) == request["candidate_budget"]
                                records, conflicts, aliases = comparison_signatures(result["context"], result["links"])
                                correct = sum(matches_record(row, signature, expected) for row, signature in
                                              zip(result["context"]["records"], records, strict=True))
                                links = evidence_signature(result["links"])
                                labels_ok = len(links) == len(expected) and all(
                                    identity in expected and version == expected[identity][0] and
                                    evidence == identity for identity, version, _edge, _revision, evidence in links
                                )
                                compared[arm] = (records, conflicts, links)
                                row = dict(status="ok", elapsed_ms=elapsed_ms, correct=correct,
                                           returned=len(records), labeled=len(expected), aliases=aliases,
                                           evidence_matches=labels_ok, conflicts=len(conflicts),
                                           complete=result["complete"], bytes=size(result), round_trips=1,
                                           execution=result["execution"], sources=result["sources"],
                                           estimated_tokens=result["token_budget"]["estimated_tokens"])
                            row.update(arm=arm, topic=topic, turn=turn)
                            rows.append(row)
                            emit(out, event="query", **row)
                        if len(compared) == 2:
                            matched = compared["fixed"] == compared["adaptive"]
                            ordered_matches += int(matched)
                            emit(out, event="comparison", topic=topic, turn=turn, identical=matched)

                request = query(HOLDOUTS[0][0], 0)
                request["execution"] = "adaptive"
                restricted = RelayClient(db.endpoint, limited)
                try:
                    await restricted.intelligent_context(request)
                except ProtocolError as error:
                    assert error.code == "FORBIDDEN"
                else:
                    raise AssertionError("graph-only credential accessed adaptive memory")
                outside = await db.clients["outside"].intelligent_context(request)
                assert not outside["context"]["records"] and not outside["links"]
                emit(out, event="authorization", graph_only="FORBIDDEN", outside_records=0)
                emit(out, event="resources", stage="after", values=sample(db.process.pid))
        emit(out, event="host", stage="after", pressure=host_pressure())

    assert sha(args.binary) == binary_hash
    report = {}
    for arm in ("fixed", "adaptive"):
        offered = [row for row in rows if row["arm"] == arm]
        successful = [row for row in offered if row["status"] == "ok"]
        elapsed = [row["elapsed_ms"] for row in successful]
        report[arm] = dict(
            outcomes=Counter(row["status"] for row in offered),
            p50_ms=percentile(elapsed, .50), p95_ms=percentile(elapsed, .95),
            p99_ms=percentile(elapsed, .99), returned=sum(row["returned"] for row in successful),
            correct=sum(row["correct"] for row in successful),
            incomplete=sum(not row["complete"] for row in successful),
            exact_evidence=sum(row["evidence_matches"] for row in successful),
            index_hydration_keys_p95=percentile([row["execution"]["index_hydration_keys"] for row in successful], .95),
            storage_reads_p95=percentile([row["execution"]["storage_reads"] for row in successful], .95),
            bytes_p95=percentile([row["bytes"] for row in successful], .95),
            estimated_tokens_p95=percentile([row["estimated_tokens"] for row in successful], .95),
            shared_range=sum(any(source["plan"] == "shared_structured_postings" for source in row["sources"])
                             for row in successful),
        )
    summary = dict(arms=report, ordered_matches=ordered_matches)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))
    assert ordered_matches == args.rounds * len(HOLDOUTS)
    assert all(item["returned"] == item["correct"] == args.rounds * 24 for item in report.values())
    assert all(item["exact_evidence"] == ordered_matches for item in report.values())
    assert all(item["incomplete"] == 0 for item in report.values())
    assert report["adaptive"]["shared_range"] == ordered_matches


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--rounds", type=int, choices=range(1, 33), default=5)
    if not __debug__:
        parser.error("qualification requires assertions")
    asyncio.run(run(parser.parse_args()))
