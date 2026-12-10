"""Qualify bounded memory recall against authored holdouts in shared corpora."""
import argparse
import asyncio
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase11"))
from runtime import Paced, database, sha
from benchmark_phase83 import host, make_sampler
from relaydb import ProtocolError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase15_1"))
from arrivals import host_pressure


COLLECTION = "corpus-memory"
GRAPH = "corpus-relationships"
CATEGORY = "change-policy"
MODEL = {"model": "authored-corpus", "version": "1"}
SEED = 522031
AT = 1000
LIMIT = 8

# Holdout queries and relevant assertions are fixed independently of results.
# The revised facts deliberately paraphrase the operator's language.
HOLDOUTS = (
    ("harbor", "harbor queue rollback", "Harbor uses deferred retry windows.",
     "After a failed handoff, restore the preceding routing plan and hold new work.",
     "Exclude any policy that replays a failed route immediately."),
    ("copper", "copper duplicate receipt", "Copper accepted a second approval after reconnect.",
     "Reconnecting must recover the prior authorization without issuing another grant.",
     "A reconnect must never generate a second receipt."),
    ("cedar", "cedar thermostat limit", "Cedar followed the previous thermostat setting.",
     "Set the upper heating boundary to sixteen degrees during supervised operation.",
     "Never run the heater above the permitted boundary."),
    ("onyx", "onyx public endpoint", "Onyx published a public diagnostic endpoint.",
     "Troubleshooting traffic belongs on the operator-only loopback interface.",
     "A public service must not expose a diagnostic snapshot."),
    ("basil", "basil retained backup", "Basil applies the former backup rule.",
     "Retain one confirmed recovery image before advancing the data layout.",
     "Forbid automatic removal of the last recovery image."),
    ("linen", "linen batch promotion", "Linen permitted promotion after one successful batch.",
     "A proposed operating change requires two passing windows and an explicit sign-off.",
     "A single test window cannot authorize promotion."),
    ("nacre", "nacre correction conflict", "Nacre ran the previous conflict procedure.",
     "Keep the original report and the amended statement available for review.",
     "Never overwrite independently sourced contradictory observations."),
    ("ember", "ember cancellation acknowledgement", "Ember used the earlier cancellation rule.",
     "Wait for explicit confirmation before retrying a stopped operation.",
     "A disconnected caller cannot assume the write was abandoned."),
)
DISTRACTORS = (
    "Night staff logged maintenance on the loading bay and handed the next shift a checklist.",
    "The receiving team tracked the thermal enclosure and requested a change review.",
    "An operator closed the service window and archived the confirmation receipt.",
    "A disconnected workstation tried a rollback under the old route plan.",
    "The regional office kept a second backup and posted the rotation schedule.",
    "Reviewers counted late callbacks while replenishing training materials for the afternoon.",
)


def emit(out, **row):
    print(json.dumps(row, separators=(",", ":"), ensure_ascii=False), file=out, flush=True)


def subject(topic):
    return f"project-{topic}"


def axis(position):
    return [1.0 if index == position else 0.0 for index in range(len(HOLDOUTS))]


def memory_input(topic, text, reference, embedding, **overrides):
    return dict({
        "category": CATEGORY, "key": "approval", "text": text, "subject": subject(topic),
        "related_entities": [topic], "properties": {"environment": "production"},
        "source": {"kind": "application", "reference": reference},
        "embedding": {**MODEL, "values": embedding},
        "polarity": "positive", "valid_from_ms": 1,
    }, **overrides)


async def remember(client, record_id, value, shared=False):
    request = {
        "op": "remember", "id": record_id, "mutation_id": f"create-{record_id}", "input": value,
    }
    if shared:
        reply = await shared_memory(client, request)
    else:
        reply = await memory(client, request)
    assert (reply["id"], reply["version"]) == (record_id, 1)


async def shared_memory(client, request):
    await client.wait()
    return await client.client.persistent_memory(COLLECTION, request, scope="shared")


async def finalized_source(client, topic, session, transcript):
    name = f"{topic}-{session}"
    opened = await client.call(client.client.command, {
        "op": "voice_open", "session_id": name, "conversation_id": f"review-{topic}", "ttl_seconds": 3600,
    })
    fence = opened["fence"]
    await client.call(client.client.command, {
        "op": "voice_commit", "fence": fence, "turn": {"transcript": transcript, "generated": "Recorded."},
    })
    return {"kind": "conversation", "fence": fence}


async def seed_cases(client, cases=HOLDOUTS):
    labels = {}
    for pos, (topic, _query, earlier, revised, exclusion) in enumerate(cases):
        previous_source = await finalized_source(client, topic, "first-review", earlier)
        current_source = await finalized_source(client, topic, "followup", revised)
        prior = memory_input(topic, earlier, f"{topic}-session-01", axis(pos), source=previous_source)
        current = memory_input(topic, revised, f"{topic}-session-07", axis(pos),
                               valid_from_ms=800, classification="correction", source=current_source)
        confirm = dict(current, source={"kind": "application", "reference": f"{topic}-session-11"})
        opposed = memory_input(topic, exclusion, f"{topic}-session-15", axis(pos),
                               polarity="negative", valid_from_ms=850)
        expired = memory_input(topic, earlier, f"{topic}-session-05", axis(pos),
                                valid_until_ms=900, key="expired-policy")
        wrong_env = memory_input(topic, prior["text"], f"{topic}-session-22", axis(pos),
                                 properties={"environment": "staging"})
        record_id = f"{topic}-current"
        for suffix, value in (("current", prior), ("confirmation", confirm), ("exclusion", opposed),
                              ("expired", expired), ("forgotten", prior), ("staging", wrong_env)):
            await remember(client, f"{topic}-{suffix}", value)
        if pos == 0:
            await remember(client, f"{topic}-repeat", opposed)
            await remember(client, f"{topic}-shared", current, shared=True)
        response = await client.call(client.client.persistent_memory, COLLECTION, {
            "op": "correct", "id": record_id, "mutation_id": f"revise-{topic}",
            "expected_version": 1, "input": current,
        })
        assert response["version"] == 2
        response = await client.call(client.client.persistent_memory, COLLECTION, {
            "op": "forget", "id": f"{topic}-forgotten", "mutation_id": f"forget-{topic}",
            "expected_version": 1,
        })
        assert response["version"] == 2
        active = {record_id: (2, current), f"{topic}-confirmation": (1, confirm),
                  f"{topic}-exclusion": (1, opposed)}
        labels[topic] = {"active": active, "historical": {record_id: (1, prior), f"{topic}-expired": (1, expired)},
                         "ineligible": [f"{topic}-forgotten", f"{topic}-staging", f"{topic}-shared"]}
        facts = {record_id: dict(valid_from=value["valid_from_ms"], evidence=record_id, inferred=False)
                 for record_id, (_, value) in active.items()}
        anchor = f"anchor-{topic}"
        facts[anchor] = dict(valid_from=1, evidence=f"{topic}-project", inferred=False)
        nodes = [{"op": "put_node", "value": {"node": {"id": record_id, "properties": {}, "fact": fact},
                  "labels": ["MemoryEvidence"]}} for record_id, fact in facts.items()]
        edges = [{"op": "put_edge", "value": {"edge": {
            "id": f"link-{record_id}", "from": anchor, "to": record_id,
            "relationship": "RELATES_TO", "fact": facts[record_id]},
            "properties": {"memory_version": version}, "confidence": None}}
            for record_id, (version, _value) in active.items()]
        await client.wait()
        await client.client.graph_transact(GRAPH, nodes + edges, idempotency_key=f"graph-{topic}")
    return labels


def distractor(index, rng):
    topic, query, *_ = HOLDOUTS[index % len(HOLDOUTS)]
    session = 1 + index // 5
    text = f"{rng.choice(DISTRACTORS)} Session {session} mentioned {query} during an unrelated review."
    # Some distractors share the requested subject. All occupy the model and
    # category buckets. Distinct conflict keys keep unrelated claims independent.
    project = topic if index % 3 == 0 else f"training-{index % 19}"
    return memory_input(project, text, f"session-{session:06d}", [rng.uniform(-1, 1) for _ in HOLDOUTS],
                        properties={"environment": "training"}, key=f"note-{index:06d}",
                        valid_until_ms=900 if index % 17 == 0 else None)


async def old_prefix(client):
    ids, after = [], None
    for _ in range(2):
        page = await client.call(client.client.persistent_memory, COLLECTION, {
            "op": "list", "limit": 32, "after": after,
        })
        ids.extend(row["id"] for row in page["records"])
        after = page["next_after"]
    assert len(ids) == 64 and len(set(ids)) == 64
    return ids


async def graph_guard(client, topic):
    reply = await client.client.graph_query(GRAPH, {"valid_at": AT, "operation": {
        "op": "neighbors", "start": f"anchor-{topic}", "limit": 12,
        "step": {"direction": "outgoing", "relationship": "RELATES_TO"},
    }})
    return {(path["nodes"][-1], path["edges"][0]["properties"]["memory_version"])
            for path in reply["data"]["paths"]}


def scores(results, relevant, topic):
    def identity(row):
        if row["id"] == f"{topic}-repeat":
            return f"{topic}-exclusion"
        return row["id"]

    found = set()
    dcg = 0.0
    for rank, row in enumerate(results, 2):
        key = identity(row)
        if key in relevant and key not in found and row["version"] == relevant[key][0]:
            found.add(key)
            dcg += 1 / math.log2(rank)
    ideal = sum(1 / math.log2(rank) for rank in range(2, len(relevant) + 2))
    return sorted(found), dcg / ideal


async def probe(client, out, rows, labels, prefix, topic, text, pos, graph_identity_filter):
    active = labels[topic]["active"]
    historical = labels[topic]["historical"]
    broad = dict(category=CATEGORY, valid_at_ms=AT, limit=LIMIT, timeout_ms=1000)
    scoped = {**broad, "subject": subject(topic), "properties": {"environment": "production"}}
    embedding = {**MODEL, "values": axis(pos)}
    profiles = {
        "broad_lexical": {**broad, "text": text},
        "broad_semantic": {**broad, "embedding": embedding},
        "broad_temporal": {**broad, "valid_at_ms": 600},
        "scoped_temporal": {**scoped, "valid_at_ms": 600},
        "scoped_lexical": {**scoped, "text": text},
        "scoped_semantic": {**scoped, "embedding": embedding},
        "scoped_hybrid": {**scoped, "text": text, "embedding": embedding},
        "graph_assisted": {**scoped, "text": text, "embedding": embedding},
    }
    emit(out, event="holdout", rows=rows, topic=topic, text=text, target=list(active),
         historical=list(historical), beyond_prefix=sorted(active.keys() - set(prefix)))
    for profile, query in profiles.items():
        expected = historical if "temporal" in profile else active
        await client.wait()
        started = time.perf_counter_ns()
        allowed_paths = None
        try:
            if profile == "graph_assisted":
                allowed_paths = await graph_guard(client, topic)
                if graph_identity_filter:
                    query = {**query, "identities": [{"id": record_id, "version": version}
                                                     for record_id, version in sorted(allowed_paths)]}
            context = await client.client.persistent_memory(COLLECTION, {"op": "recall", "query": query})
        except ProtocolError as error:
            emit(out, event="query", rows=rows, topic=topic, profile=profile, status=error.code,
                 compared=len(expected), ms=(time.perf_counter_ns() - started) / 1e6)
            continue
        elapsed_ms = (time.perf_counter_ns() - started) / 1e6
        assert context["kind"] == "context"
        upstream = context["records"]
        assert len(upstream) <= LIMIT and context["context_bytes"] <= 16 << 10
        assert context["estimated_tokens"] <= 4096
        if allowed_paths is not None:
            assert allowed_paths == {(record_id, version) for record_id, (version, _) in active.items()}
            if graph_identity_filter:
                assert all((row["id"], row["version"]) in allowed_paths for row in upstream)
        results = (upstream if allowed_paths is None else
                   [row for row in upstream if (row["id"], row["version"]) in allowed_paths])
        visible = [dict(id=row["id"], version=row["version"], polarity=row["polarity"],
                        valid_from_ms=row["valid_from_ms"], valid_until_ms=row.get("valid_until_ms"),
                        subject=row.get("subject"), properties=row["properties"], source=row["source"],
                        source_verification=row["source_verification"])
                   for row in results]
        matches, ndcg = scores(visible, expected, topic)
        forbidden = set(labels[topic]["ineligible"]) if "subject" in query else {
            f"{topic}-forgotten", f"{topic}-shared"}
        requested_time = query["valid_at_ms"]
        stale = [row["id"] for row in visible if row["id"] in forbidden
                 or requested_time < row["valid_from_ms"]
                 or (row["valid_until_ms"] is not None and requested_time >= row["valid_until_ms"])
                 or (row["id"] in expected and row["version"] != expected[row["id"]][0])]
        out_of_scope = [row["id"] for row in visible if "subject" in query and
                        (row["subject"] != query["subject"] or row["properties"] != query["properties"])]
        provenance = {record_id: value["source"] for record_id, (_, value) in expected.items()}
        if f"{topic}-exclusion" in provenance:
            provenance[f"{topic}-repeat"] = provenance[f"{topic}-exclusion"]
        provenance_mismatch = [row["id"] for row in visible if row["id"] in provenance
                               and (row["source"] != provenance[row["id"]]
                                    or row["source_verification"] != (
                                        "verified_finalized_turn" if provenance[row["id"]]["kind"] == "conversation"
                                        else "supplied"))]
        emit(out, event="query", rows=rows, topic=topic, profile=profile, status="ok",
             complete=context["complete"], compared=len(expected), matched=matches,
             returned=len(results), upstream_count=len(upstream), ndcg=ndcg,
             ms=elapsed_ms, context_bytes=context["context_bytes"], lexical_plan=context["lexical_plan"],
             conflicts=context["conflicts"], records=visible, stale=stale, out_of_scope=out_of_scope,
             provenance_mismatch=provenance_mismatch, graph_guard=sorted(allowed_paths or ()),
             labeled_outside_legacy_prefix=sorted(set(expected) - set(prefix)),
             missing_labeled=sorted(set(expected) - set(matches)))
        assert not stale and not out_of_scope and not provenance_mismatch


async def memory(client, query):
    return await client.call(client.client.persistent_memory, COLLECTION, query)


async def require_error(client, request, code):
    try:
        await memory(client, request)
    except ProtocolError as error:
        assert error.code == code
    else:
        raise AssertionError(f"expected {code}")


async def run(args, out):
    binary_sha = sha(args.binary)
    emit(out, event="configuration", binary_sha256=binary_sha, driver_sha256=sha(Path(__file__)),
         backend=args.backend, seed=SEED, shards=4, readers_per_shard=1,
         max_distractors=args.max_distractors, holdouts=len(HOLDOUTS), request_spacing_ms=12.5,
         graph_identity_filter=args.graph_identity_filter,
         transport="authenticated_loopback_http", sqlite_durability="wal_full" if args.backend == "sqlite" else None,
         native_durability="shared_wal" if args.backend == "native" else None,
         corpus_id_order="runtime-random 128-bit cursor measured for each corpus")
    emit(out, event="host", position="before", machine=host(), pressure=host_pressure())
    rng = random.Random(SEED)
    sample = make_sampler()
    with database(args.binary, args.backend, tenants=("bench", "other-tenant")) as db:
        with db.running():
            client = Paced(db.clients["bench"])
            labels = await seed_cases(client)
            previous = 0
            for count in (1000, 10000):
                if count > args.max_distractors:
                    break
                started = time.perf_counter()
                for index in range(previous, count):
                    await remember(client, f"noise-{index:06d}", distractor(index, rng))
                elapsed = time.perf_counter() - started
                emit(out, event="population", rows=count + 41, distractor_rows=count,
                     new_distractor_rows=count-previous, seconds=elapsed)
                rows = count + 41  # Five live private rows per topic and one same-source repeat.
                prefix = await old_prefix(client)
                emit(out, event="prefix", rows=rows, records=prefix)
                for pos, (topic, query, *_statements) in enumerate(HOLDOUTS):
                    await probe(client, out, rows, labels, prefix, topic, query, pos, args.graph_identity_filter)
                emit(out, event="process_sample", rows=rows, server=sample(db.process.pid))
                previous = count
        with db.running():
            client = Paced(db.clients["bench"])
            outsider = Paced(db.clients["other-tenant"])
            history = await memory(client, {"op": "history", "id": "harbor-current"})
            assert [row["version"] for row in history["versions"]] == [2, 1]
            assert (await memory(client, {"op": "history", "id": "harbor-forgotten"}))["versions"] == []
            assert (await memory(outsider, {"op": "inspect", "id": "harbor-current"}))["record"] is None
            assert (await shared_memory(client, {"op": "inspect", "id": "harbor-shared"}))["record"]["id"] == "harbor-shared"
            assert (await shared_memory(outsider, {"op": "inspect", "id": "harbor-shared"}))["record"] is None
            request = {"op": "correct", "id": "harbor-current", "mutation_id": "revise-harbor",
                       "expected_version": 1, "input": labels["harbor"]["active"]["harbor-current"][1]}
            assert (await memory(client, request))["version"] == 2
            altered = {**request, "input": {**request["input"], "text": "A different reviewer decision."}}
            await require_error(client, altered, "IDEMPOTENCY_CONFLICT")
            await require_error(client, {**request, "mutation_id": "stale-review"}, "VERSION_CONFLICT")
            proof = dict(prior_history=[2, 1], forgotten_history=[], cross_tenant_private=False,
                         cross_tenant_shared=False, authorized_shared=True, replayed_correction_version=2,
                         mismatched_replay="IDEMPOTENCY_CONFLICT", stale_review="VERSION_CONFLICT")
    emit(out, event="host", position="after", load=host()["host_load_1_5_15"], pressure=host_pressure())
    emit(out, event="recovery", **proof)
    assert sha(args.binary) == binary_sha


def summarize(rows):
    data = defaultdict(list)
    for row in rows:
        if row["event"] == "query":
            data[row["rows"], row["profile"]].append(row)
    result = []
    for (size, profile), group in sorted(data.items()):
        ok = [row for row in group if row["status"] == "ok"]
        latencies = sorted(row["ms"] for row in ok)
        result.append(dict(rows=size, profile=profile, attempts=len(group),
                           outcomes=dict(Counter(row["status"] for row in group)),
                           hits=sum(len(row["matched"]) for row in ok),
                           labeled=sum(row["compared"] for row in group),
                           returned=sum(row["returned"] for row in ok),
                           incomplete=sum(not row["complete"] for row in ok),
                           mean_ndcg=sum(row["ndcg"] for row in ok) / len(group),
                           p50_ms=latencies[math.ceil(len(latencies)*.50)-1] if ok else None,
                           p95_ms=latencies[math.ceil(len(latencies)*.95)-1] if ok else None,
                           stale=sum(len(row["stale"]) for row in ok),
                           out_of_scope=sum(len(row["out_of_scope"]) for row in ok),
                           provenance_mismatches=sum(len(row["provenance_mismatch"]) for row in ok)))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--max-distractors", type=int, choices=(1000, 10000), default=1000)
    parser.add_argument("--graph-identity-filter", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    raw = args.output / "capture.jsonl"
    with raw.open("x") as out:
        asyncio.run(run(args, out))
    rows = list(map(json.loads, raw.read_text().splitlines()))
    beyond = Counter()
    for row in rows:
        if row["event"] == "holdout":
            beyond[row["rows"]] += len(row["beyond_prefix"])
    summary = dict(configuration=rows[0], population=[row for row in rows if row["event"] == "population"],
                   host=[row for row in rows if row["event"] == "host"],
                   process_samples=[row for row in rows if row["event"] == "process_sample"],
                   labeled_targets_beyond_prefix=beyond,
                   profiles=summarize(rows), recovery=rows[-1], capture_sha256=sha(raw))
    with (args.output / "summary.json").open("x") as out:
        json.dump(summary, out, indent=2)
        out.write("\n")


if __name__ == "__main__":
    main()
