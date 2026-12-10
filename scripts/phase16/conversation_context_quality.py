"""Evaluate fixed and adaptive context on independently authored conversation holdouts."""

import argparse
import asyncio
from collections import Counter
import json
import math
from pathlib import Path
import time

from graph_memory_context import Paced, database, emit, host, host_pressure, percentile, sha, size
from intelligent_context import comparison_signatures, matches_record, query
from relaydb import ProtocolError, RelayClient
from memory_corpus import GRAPH, axis, memory_input, remember, seed_cases


CASES = (
    ("studio", "When and how should you call about my rehearsal, if at all?",
     "Just call me before my rehearsal if anything changes.",
     "Actually, text me after rehearsal instead. That's the only time I can check.",
     "Please don't ring my phone while I'm in that room."),
    ("lunch", "Help book food around what we said about peanuts and Friday lunch.",
     "Let's try the curry place near the office.",
     "Since last week I've been arranging Fridays at the place that has a separate nut-free kitchen.",
     "Avoid restaurants where peanuts are prepared on shared surfaces."),
    ("travel", "What do you remember about aisle seats on my evening flight?",
     "Could you choose any available seat?",
     "On evening flights I need to walk around, so pick a place next to the central walkway.",
     "Please don't reserve a middle seat on the evening flights."),
    ("library", "How do I want the borrowed books returned before the library closes?",
     "I'll bring the books to the front desk during my lunch break.",
     "The new arrangement is to drop them in the outdoor returns box on my way home.",
     "Don't leave books unattended in the library lobby."),
    ("pets", "What did I decide about feeding the cats before the sitter arrives?",
     "Please have the sitter bring a full bag of the old dry food.",
     "We switched to the pre-portioned wet meals in the little fridge. Tell the sitter that.",
     "Don't give the cats the dry kibble we used last month."),
    ("bike", "Can you recall the bicycle route and bridge we discussed for school?",
     "We go along the river path to school each morning.",
     "The safe way now is the path beside the park and across the pedestrian overpass.",
     "The south bridge is out of bounds for the morning ride."),
    ("gardening", "Where do I want to keep the seedlings when frost is predicted?",
     "Leave the starter trays on the balcony overnight.",
     "If temperatures fall below freezing, move the trays into the utility room before dusk.",
     "No trays should stay outside overnight in freezing weather."),
    ("receipts", "Where should the paper receipts for the art supplies go?",
     "Put the receipts in the regular mail tray.",
     "Keep the originals in the lockbox with the blue label for the reimbursement filing.",
     "Please don't put these receipts in the unlocked front-office tray."),
)


def nudge_evidence(rows):
    max_bm25 = max((row.get("bm25_score", 0) for row in rows), default=0) or 1

    def score(row):
        semantic = row["similarity"]
        return (
            0.25 * row.get("bm25_score", 0) / max_bm25
            + 0.50 * (max(semantic, 0) if semantic is not None else 0)
            + 0.15 * (row["source_verification"] == "verified_finalized_turn")
            + 0.10 * (row["classification"] == "correction" or row["polarity"] == "negative")
        )

    # Stable sort of already authorized results. Keep all records and conflict links.
    return sorted(range(len(rows)), key=lambda i: score(rows[i]), reverse=True)


def top_three(indices, matched):
    labels = [matched[i] for i in indices[:3]]
    return sum(labels), sum(hit / math.log2(i + 2) for i, hit in enumerate(labels)) / sum(
        1 / math.log2(i + 2) for i in range(3)
    )


async def run(args):
    args.output.mkdir(exist_ok=False, parents=True)
    digest = sha(args.binary)
    samples = []
    with (args.output / "observations.jsonl").open("x") as out:
        emit(out, event="configuration", backend=args.backend, binary_sha256=digest,
             driver_sha256=sha(__file__), host=host(), pressure=host_pressure())
        with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
            restricted_key = db.local("credential-issue", "bench", "default", "--role", "reader",
                                      "--collection", GRAPH)["api_key"]
            with db.running():
                paced = Paced(db.clients["bench"])
                labels = await seed_cases(paced, CASES)
                for position, (topic, prompt, *_) in enumerate(CASES):
                    for index, note in enumerate(("Reminder for another household.",
                                                  "Read this title in a calendar item.")):
                        record_id = f"{topic}-similar-{index}"
                        related = axis(position)
                        related[(position + 1) % len(CASES)] = 0.65
                        decoy = memory_input(topic, f"{note} The title was: {prompt}",
                                             record_id, related, key=record_id, polarity="neutral")
                        await remember(paced, record_id, decoy)
                        labels[topic].setdefault("eligible_distractors", {})[record_id] = (1, decoy)
                paced.interval = 0.025
                for position, (topic, prompt, *_) in enumerate(CASES):
                    expected = labels[topic]["active"]
                    decoys = labels[topic]["eligible_distractors"]
                    request = query(topic, position)
                    request["sources"]["lexical"] = prompt
                    request["max_context_tokens"] = 4096
                    emit(out, event="labels", topic=topic, expected=expected, distractors=decoys)
                    order = ("fixed", "adaptive") if position % 2 == 0 else ("adaptive", "fixed")
                    for arm in order:
                        await paced.wait()
                        start = time.perf_counter_ns()
                        reply = await paced.client.intelligent_context({**request, "execution": arm})
                        elapsed_ms = (time.perf_counter_ns() - start) / 1e6
                        context, links = reply["context"], reply["links"]
                        assert reply["execution"]["mode"] == arm
                        signatures, conflicts, _ = comparison_signatures(context, links)
                        records = context["records"]
                        hits = [matches_record(row, sig, expected)
                                for row, sig in zip(records, signatures, strict=True)]
                        assert all(hit or matches_record(row, sig, decoys)
                                   for row, sig, hit in zip(records, signatures, hits, strict=True))
                        assert all(link["memory_version"] == expected[link["memory_id"]][0]
                                   and link["evidence"] == link["memory_id"]
                                   for link in links)
                        ranked = top_three(list(range(len(records))), hits)
                        weighted = top_three(nudge_evidence(records), hits)
                        row = dict(arm=arm, topic=topic, elapsed_ms=elapsed_ms, complete=reply["complete"],
                                   returned=len(records), relevant=sum(hits), graph_evidence=len(links),
                                   conflicts=len(conflicts), bytes=size(reply),
                                   tokens=reply["token_budget"]["estimated_tokens"],
                                   storage_reads=reply["execution"]["storage_reads"],
                                   hits_at_3=ranked[0], ndcg_at_3=ranked[1],
                                   weighted_hits_at_3=weighted[0], weighted_ndcg_at_3=weighted[1])
                        samples.append(row)
                        emit(out, event="response", **row, records=records, graph_links=links,
                             conflict_records=conflicts, sources=reply["sources"])
                try:
                    prohibited = RelayClient(db.endpoint, restricted_key)
                    await prohibited.intelligent_context(request)
                except ProtocolError as error:
                    assert error.code == "FORBIDDEN"
                else:
                    raise AssertionError("graph grant leaked memory")
                outside = await db.clients["outside"].intelligent_context(request)
                assert not outside["context"]["records"] and not outside["links"]
                emit(out, event="authorization", graph_only="FORBIDDEN", outside_records=0)
            emit(out, event="server_exit", code=db.process.returncode)
        emit(out, event="host", stage="after", host=host(), pressure=host_pressure())
    assert sha(args.binary) == digest

    report = {}
    for arm in ("fixed", "adaptive"):
        rows = [row for row in samples if row["arm"] == arm]
        assert len(rows) == len(CASES)
        total_relevant = len(rows) * 3
        report[arm] = dict(
            scopes=len(rows), result_counts=dict(Counter(row["returned"] for row in rows)),
            incomplete=sum(not row["complete"] for row in rows),
            recall=sum(row["relevant"] for row in rows) / total_relevant,
            recall_at_3=sum(row["hits_at_3"] for row in rows) / total_relevant,
            ndcg_at_3=sum(row["ndcg_at_3"] for row in rows) / len(rows),
            weighted_recall_at_3=sum(row["weighted_hits_at_3"] for row in rows) / total_relevant,
            weighted_ndcg_at_3=sum(row["weighted_ndcg_at_3"] for row in rows) / len(rows),
            conflicts=sum(row["conflicts"] for row in rows),
            graph_evidence=sum(row["graph_evidence"] for row in rows),
            high_sample_ms=max(row["elapsed_ms"] for row in rows),
            median_ms=percentile([row["elapsed_ms"] for row in rows], .5),
            high_context_tokens=max(row["tokens"] for row in rows),
            high_response_bytes=max(row["bytes"] for row in rows),
            storage_reads=dict(Counter(row["storage_reads"] for row in rows)),
        )
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--backend", choices=("sqlite", "native"), required=True)
    parser.add_argument("--binary", type=Path, required=True)
    if not __debug__:
        parser.error("qualification requires assertions")
    asyncio.run(run(parser.parse_args()))
