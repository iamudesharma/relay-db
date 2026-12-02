"""Matched context tails over independently authored subject and cohort labels."""

import argparse
import asyncio
from collections import Counter
from contextlib import closing
import http.client
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

from graph_memory_context import Paced, database, emit, host, host_pressure, make_sampler, percentile, sha
from memory_corpus import COLLECTION, remember


CATEGORY = "site-policy"
MODEL = {"model": "authored-tail-v1", "version": "1"}
AT = 1_000
EXAMPLES = (
    ("bridge", "route", "bridge diversion", "Send detachable trailers through the bypass.",
     "The loaded-trailer route is recorded on the bridge permit.", "Exclude vehicles above the axle limit."),
    ("harborlock", "route", "high tide lock", "Open the north channel at the high tide mark.",
     "The shallow draft route remains permitted during a spring tide.", "Avoid the unmanned south gate."),
    ("siding", "route", "rail siding handoff", "Assign the east siding to evening transfers.",
     "The yard supervisor records sealed evening loads.", "Keep the west siding clear of detached wagons."),
    ("transit", "route", "snow transit route", "Keep the plow route ahead of the morning shuttle.",
     "Publish the covered stop list before the first departure.", "Close the grade during freezing rain."),
    ("kiln", "facility", "kiln thermal hold", "Maintain the cooling hold until the sensor resets.",
     "The shift log records the measured vent temperature.", "Avoid a manual restart during a hold."),
    ("floodgate", "facility", "floodgate high water alert", "Use the upper gauge for the closure alert.",
     "The east sensor remains a corroborating reading.", "Exclude unattended overnight overrides."),
    ("ventilation", "facility", "ventilation filter service", "Replace the first filter bank quarterly.",
     "The maintenance ledger confirms airflow after service.", "Keep the clean-room bypass shut during replacement."),
    ("coolant", "facility", "coolant recirculation tank", "Purge the secondary circuit at the end of each shift.",
     "Record the inventory and pressure reading together.", "Avoid blending return fluid with untested stock."),
    ("ledger", "records", "ledger reconciliation", "Keep a second signature on adjustment entries.",
     "The audit record carries the invoice evidence reference.", "Reject entries with a missing receipt."),
    ("warranty", "records", "warranty claim scheduling", "Attach the sale receipt before assigning a claim.",
     "The repair record remains linked to its original claim ID.", "Avoid closing a claim before evidence review."),
    ("transfer", "records", "custody transfer checkpoint", "Record custody at each confirmed handoff.",
     "The retained identifier links both reports for reconciliation.", "Exclude transitions missing a second signature."),
    ("inspection", "records", "inspection evidence retention", "Retain the accepted inspection photographs.",
     "The form records the responsible reviewer and date.", "Prevent archiving while a correction remains open."),
)


def vector(index):
    return [float(column == index) for column in range(len(EXAMPLES))]


def fact(topic, cohort, index, text, suffix, polarity="positive", valid_until=None):
    return {
        "category": CATEGORY, "subject": topic, "key": "current-policy",
        "text": text, "properties": {"cohort": cohort}, "polarity": polarity,
        "valid_from_ms": 1, "valid_until_ms": valid_until,
        "source": {"kind": "application", "reference": f"ledger/{topic}/{suffix}"},
        "embedding": {**MODEL, "values": vector(index)},
    }


async def seed(client):
    labels = {}
    for index, (topic, cohort, _words, order, evidence, exclusion) in enumerate(EXAMPLES):
        for suffix, value in (
                ("order", fact(topic, cohort, index, order, "order")),
                ("evidence", fact(topic, cohort, index, evidence, "evidence")),
                ("exclusion", fact(topic, cohort, index, exclusion, "exclusion", "negative"))):
            identity = f"{topic}-{suffix}"
            await remember(client, identity, value)
            labels[identity] = value
        await remember(client, f"{topic}-expired", fact(
            topic, cohort, index, "The prior arrangement has been retired.", "expired", valid_until=200))
        await remember(client, f"{topic}-training", fact(
            topic, "training", index, "This record covers a rehearsal scenario only.", "training"))
    return labels


def probe_request(index, profile, arm):
    topic, cohort, words, *_ = EXAMPLES[index]
    return {
        "memory_collection": COLLECTION, "execution": arm, "candidate_budget": 64,
        "max_context_tokens": 8192,
        "sources": {"lexical": words, "semantic": {**MODEL, "values": vector(index)}, "structured": True},
        "recall": {"category": CATEGORY, "valid_at_ms": AT, "properties": {"cohort": cohort},
                   "limit": 16, "timeout_ms": 1000, **({"subject": topic} if profile == "subject" else {})},
    }


def open_http(endpoint):
    address = urlsplit(endpoint)
    return http.client.HTTPConnection(address.hostname, address.port, timeout=5)


def invoke(client, key, query):
    payload = json.dumps({"version": 1, "request_id": "context-tail", "command": {
        "op": "intelligent_context", "query": query,
    }}).encode()
    started = time.perf_counter_ns()
    client.request("POST", "/v1/command", payload, {
        "Authorization": f"Bearer {key}", "Content-Type": "application/json", "X-RelayDB-Timing": "1",
    })
    response = client.getresponse()
    timing = response.getheader("Server-Timing")
    assert timing, "expected diagnostic timing header"
    body = response.read()
    elapsed = (time.perf_counter_ns() - started) / 1e6
    stages = {}
    for value in timing.split(","):
        name, field = value.strip().split(";", 1)
        kind, measure = field.split("=", 1)
        stages[name] = float(measure) if kind == "dur" else int(measure.strip('"'))
    return json.loads(body), elapsed, stages, len(body)


def relevance(answer, labels, index, profile):
    topic, cohort, *_ = EXAMPLES[index]
    expected = {identity for identity, label in labels.items() if label["properties"]["cohort"] == cohort
                and (profile == "cohort" or label["subject"] == topic)}
    members = answer["context"]["records"]
    relevant = {row["id"] for row in members if row["id"] in expected and row["version"] == 1
                and row["source"] == labels[row["id"]]["source"]
                and row["polarity"] == labels[row["id"]]["polarity"]}
    return len(relevant), len(expected), len(members), [row["id"] for row in members]


async def run(args, out):
    digest = sha(args.binary)
    emit(out, event="configuration", backend=args.backend, rounds=args.rounds, authored_topics=len(EXAMPLES),
         profiles=["subject", "cohort"], pace_ms=25, binary_sha256=digest, script_sha256=sha(__file__),
         transport="authenticated_loopback_http_keepalive", host=host(), pressure=host_pressure())
    results, comparisons = [], []
    sample = make_sampler()
    with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
        limited = db.local("credential-issue", "bench", "default", "--role", "reader",
                           "--collection", "unrelated")["api_key"]
        with db.running():
            labels = await seed(Paced(db.clients["bench"]))
            emit(out, event="resources", stage="before", values=sample(db.process.pid))
            pacer = Paced(db.clients["bench"], interval=.025)
            with closing(open_http(db.endpoint)) as connection:
                for turn in range(args.rounds):
                    for index, (topic, *_labels) in enumerate(EXAMPLES):
                        for position, profile in enumerate(("subject", "cohort")):
                            pair = {}
                            order = ("adaptive", "fixed") if (turn + index + position) % 2 else ("fixed", "adaptive")
                            for arm in order:
                                await pacer.wait()
                                payload, elapsed_ms, stages, bytes_ = invoke(
                                    connection, db.keys["bench"], probe_request(index, profile, arm))
                                row = dict(arm=arm, status=payload.get("error", {}).get("code", "ok"),
                                           elapsed_ms=elapsed_ms, timing=stages, bytes=bytes_,
                                           turn=turn, topic=topic, profile=profile)
                                if row["status"] == "ok":
                                    answer = payload["result"]
                                    assert answer["execution"]["mode"] == arm
                                    found, labeled, returned, members = relevance(answer, labels, index, profile)
                                    pair[arm] = (members, answer["context"]["conflicts"], answer["complete"])
                                    row.update(correct=found, labeled=labeled, returned=returned,
                                               complete=answer["complete"], execution=answer["execution"],
                                               source_plans=[source["plan"] for source in answer["sources"]])
                                results.append(row)
                                emit(out, event="query", **row)
                            identical = len(pair) == 2 and pair["fixed"] == pair["adaptive"]
                            comparisons.append(identical)
                            emit(out, event="comparison", turn=turn, topic=topic, profile=profile, identical=identical)
                restricted, *_ = invoke(connection, limited, probe_request(0, "cohort", "adaptive"))
                outside, *_ = invoke(connection, db.keys["outside"], probe_request(0, "cohort", "adaptive"))
                assert restricted["error"]["code"] == "FORBIDDEN"
                assert not outside["result"]["context"]["records"]
                emit(out, event="authorization", outside_records=0, wrong_collection="FORBIDDEN")
            emit(out, event="resources", stage="after", values=sample(db.process.pid))
    emit(out, event="host", stage="after", pressure=host_pressure())
    assert digest == sha(args.binary)
    summary = {}
    for profile in ("subject", "cohort"):
        summary[profile] = {}
        for arm in ("fixed", "adaptive"):
            offered = [row for row in results if row["profile"] == profile and row["arm"] == arm]
            ok = [row for row in offered if row["status"] == "ok"]
            p99 = lambda key: percentile([row["timing"][key] for row in ok], .99)
            summary[profile][arm] = {
                "outcomes": Counter(row["status"] for row in offered),
                "latency_ms": {f"p{pct}": percentile([row["elapsed_ms"] for row in ok], pct/100)
                               for pct in (50, 95, 99, 100)},
                "stage_p99_ms": {key: p99(key) for key in ("auth", "decode", "dispatch", "serialize",
                                                          "reader_queue", "reader_service")},
                "labeled": sum(row["labeled"] for row in ok), "correct": sum(row["correct"] for row in ok),
                "returned": sum(row["returned"] for row in ok), "incomplete": sum(not row["complete"] for row in ok),
                "storage_reads_p95": percentile([row["execution"]["storage_reads"] for row in ok], .95),
                "hydration_keys_p95": percentile([row["execution"]["index_hydration_keys"] for row in ok], .95),
            }
    return {"arms": summary, "attempted_pairs": len(comparisons), "ordered_matches": sum(comparisons)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--rounds", type=int, choices=range(2, 17), default=12)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "observations.jsonl").open("x") as out:
        summary = asyncio.run(run(args, out))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))
    if summary["ordered_matches"] != summary["attempted_pairs"] or any(
            arm["labeled"] != arm["correct"] or arm["returned"] != arm["correct"] or arm["incomplete"]
            for profile in summary["arms"].values() for arm in profile.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
