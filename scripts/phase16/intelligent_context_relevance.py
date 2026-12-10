"""Compare fact-group ranking on separate, authored conversation splits."""

import argparse
import asyncio
from dataclasses import dataclass
import json
import math
from pathlib import Path
import time

from graph_memory_context import Paced, database, emit, host, host_pressure, percentile, sha, size
from intelligent_context import comparison_signatures, matches_record
from memory_corpus import CATEGORY, COLLECTION, GRAPH, MODEL, finalized_source, memory_input, remember, subject
from relaydb import ProtocolError, RelayClient


@dataclass(frozen=True)
class Case:
    topic: str
    query: str
    before: str
    current: str
    negative: str
    related: str
    old_view: bool = False


DEVELOPMENT = (
    Case("chorus", "Which rehearsal recording belongs in the choir's shared folder?",
         "Add the unedited rehearsal audio to the general drive.",
         "The members get the clipped verse after the director signs off.",
         "Exclude the warm-up conversation with the new singers.",
         "Ask Gabriel to approve the excerpt before sending the link."),
    Case("sketch", "Who can see my sketches for the fabric order?",
         "Send the scanned drawings to the entire studio.",
         "The supplier only needs flat thumbnails of the front and sleeve.",
         "Don't attach the marked-up notebook pages.",
         "The selected swatch is stored with the approved samples."),
    Case("coach", "What was the earlier plan for the coach while tickets were printed?",
         "The team was to meet by the east gate and board at seven.",
         "Now everyone meets at the plaza and leaves with the last group.",
         "Don't ask riders to enter through the locked service door.",
         "Nora has the passenger count and emergency phone number.", True),
    Case("museum", "How should we catalog the loan details for the museum pieces?",
         "Put the labels in the visiting curator's spreadsheet.",
         "Record the lender and value in separate columns of our internal register.",
         "Do not put valuations on the publicly displayed placards.",
         "The loan agreement expires at the end of the exhibition."),
)

HOLDOUT = (
    Case("bakery", "What can we do about pastry trays for the breakfast pickup?",
         "Ask for a selection of pastries from the corner bakery.",
         "The parent group needs individually wrapped items from the dairy-free counter.",
         "Keep the items glazed with butter off the order.",
         "The volunteer driver can collect the boxes from the side entrance."),
    Case("workbench", "Where should the bench tools go while we're out?",
         "Leave the tools on the bench until we return.",
         "The vises and calipers should go in the locked grey cabinet.",
         "Don't store the blades with the open class materials.",
         "Leave the cabinet key with the evening caretaker."),
    Case("costumes", "Before last month's changes, how did we handle the costume returns?",
         "Clean garments went to Riley's front counter by closing.",
         "From this week they go into the labelled locker by the loading bay.",
         "Never place damp fabric in the closed container.",
         "Accessories must be packed apart from the outer garments.", True),
    Case("rivertrip", "What did we agree about water stops and the afternoon hike?",
         "Let's refill at the bridge and head straight up.",
         "Top up bottles at the staffed shelter before taking the shaded trail.",
         "Avoid the unmarked springs beyond the rail crossing.",
         "Tell the walk leader if anyone leaves the group at the shelter."),
    Case("handover", "How should the shop hand over the parcel customer list?",
         "Send everybody the spreadsheet with the list of names.",
         "The incoming manager gets a one-time secured export.",
         "Never forward raw contact details into the open channel.",
         "Check that the duty manager acknowledged receiving the package."),
    Case("cottage", "What was the previous system for setting out lamps at the cottage?",
         "Leave a battery lantern in each guest room by sunset.",
         "The new arrangement is to keep a rechargeable light in the hallway.",
         "Please leave the open-flame lamps out of guest bedrooms.",
         "The maintenance contact can open the circuit cupboard.", True),
    Case("press", "What did we decide about the printed programme for the spring show?",
         "Print the draft layout with the list at the back.",
         "Wait for signed performer spellings before sending the cover and inserts.",
         "Never put personal mobile numbers in the handout.",
         "Reserve a small batch in large type for the front desk."),
    Case("interviews", "Where should we save the candidate interviews after the panel?",
         "Drop any recordings into the regular team folder.",
         "Move the approved audio files into the access-controlled review vault.",
         "Exclude unconsented practice answers from the official record.",
         "Only the appointed hiring coordinator can extend access."),
    Case("schooltrip", "What was the original parent pickup plan for the school trip?",
         "Families collected children at the small lot beside the gym.",
         "Use the community-centre parking loop for the next trip.",
         "No children may wait by the road without a teacher.",
         "The attendance lead keeps the signed departure sheet.", True),
    Case("letterbox", "Can I leave the post we'd planned to deliver on the route?",
         "The volunteer can leave all envelopes on any front bench.",
         "Use the indoor designated receptacle for marked packages.",
         "Don't put reimbursement forms in the unlocked outside box.",
         "Return uncollected packages to the treasurer."),
    Case("inspection", "What is the handoff for the lift inspection this Friday?",
         "Book whoever is available and post a notice.",
         "The contracted engineer gets sole access after the caretaker opens the plant room.",
         "Leave the passenger lift out of service until the formal clearance.",
         "Ask the caretaker to retain the amended safety checklist."),
    Case("poster", "Who can send the new poster and when can we publish it?",
         "Anyone in publicity can post the working poster today.",
         "The communications lead releases the approved design once the venue confirms the time.",
         "Keep draft sponsor marks off anything published.",
         "Larger-print copies are needed for the volunteer table."),
    Case("choirbus", "What was the earlier collection point for the choir shuttle?",
         "Wait by the small access road behind the auditorium.",
         "The coach now stops at the signed bay at the south plaza.",
         "Do not block the emergency route by the rehearsal building.",
         "The driver will take mobility equipment through the side hatch.", True),
    Case("inventory", "What did we establish about counting the studio equipment?",
         "Add everything in the rehearsal space to one count.",
         "Inventory items separately by owner before transferring them to storage.",
         "Don't include borrowed amplifiers in the transfer.",
         "The piano keys have a dedicated entry in the handover list."),
    Case("parade", "How do we direct parade visitors who need an accessible route?",
         "Point everyone to the steps beside the station.",
         "Offer the paved entrance on the east side next to the information kiosk.",
         "Avoid the gravel lane, which becomes impassable after rain.",
         "The step-free toilets are inside the library lobby."),
    Case("printmaking", "What was our earlier approach for returning the printmaking plates?",
         "Ask the tutor to check the clean plates back in before group dismissal.",
         "Now each person places metal sheets directly in the labelled tray.",
         "Keep the wet pieces out of the locked display case.",
         "The checkout list is kept at the reception desk.", True),
)

ARMS = ("default", "evidence_balanced")


def vector(main=1.0, neighboring=0.0):
    return [main, neighboring, 0.0, 0.0]


async def seed_case(client, case, position):
    topic = case.topic
    previous = await finalized_source(client, topic, "previous", case.before)
    updated = await finalized_source(client, topic, "updated", case.current)
    prior = memory_input(topic, case.before, f"{topic}-history", vector(), source=previous)
    current = memory_input(topic, case.current, f"{topic}-revised", vector(),
                           source=updated, classification="correction", valid_from_ms=800)
    intentional = memory_input(topic, case.negative, f"{topic}-exclusion", vector(1.0, 0.05),
                               polarity="negative")
    confirmation_text = case.before if case.old_view else case.current
    independently_reported = memory_input(
        topic, confirmation_text, f"{topic}-independent", vector(1.0, 0.12),
        valid_until_ms=800 if case.old_view else None,
    )
    related = memory_input(topic, case.related, f"{topic}-practical", vector(1.0, 0.22),
                           key="practical-followup", polarity="neutral")
    target = f"{topic}-decision"
    wrong_entity = memory_input(topic, case.query, f"{topic}-unrelated-entity", vector(),
                                subject=f"{topic}-training", key="wrong-entity")
    forgotten = dict(prior, text=f"{case.query} Former diary annotation.")
    expired = dict(prior, text=f"{case.query} Old temporary note.", valid_until_ms=500)
    records = {
        target: prior,
        f"{topic}-confirmation": independently_reported,
        f"{topic}-negative": intentional,
        f"{topic}-practical": related,
        f"{topic}-wrong-entity": wrong_entity,
        f"{topic}-forgotten": forgotten,
        f"{topic}-expired": expired,
    }
    distractors = {}
    for index, (decoy, values) in enumerate((
        (f"An internal training slide quotes: {case.query}", vector(1.0, 0.48)),
        (f"That same wording was an example on a scheduling exercise: {case.query}", vector(0.95, 0.65)),
        ("Our rehearsal changed the arrival rota for a separate project.", vector(1.0, 0.01)),
        ("The staff office counted fixtures in the south wing.", vector(0.15, 1.0)),
        ("Keep a printed copy of the maintenance sheet at reception.", vector(0.45, 1.0)),
        ("The regional notice describes a completely different contributor list.", vector(0.4, 1.0)),
        ("The delivery van stops at the old library entrance.", vector(0.55, 1.0)),
        ("Defer the printer's calibration until after the monthly stock count.", vector(0.6, 1.0)),
    )):
        ident = f"{topic}-example-{index}"
        distractors[ident] = (1, memory_input(topic, decoy, ident, values, key=f"note-{index}",
                                             polarity="neutral"))
    for ident, value in records.items():
        await remember(client, ident, value)
    if position % 4 == 2 and not case.old_view:
        await remember(client, f"{topic}-same-source-alias", current)
    for ident, (_, value) in distractors.items():
        await remember(client, ident, value)
    changed = await client.call(client.client.persistent_memory, COLLECTION, {
        "op": "correct", "id": target, "mutation_id": f"correction-{topic}",
        "expected_version": 1, "input": current,
    })
    assert changed["version"] == 2
    forgotten_id = f"{topic}-forgotten"
    await client.call(client.client.persistent_memory, COLLECTION, {
        "op": "forget", "id": forgotten_id, "mutation_id": f"forget-{topic}", "expected_version": 1,
    })

    expected = {
        target: (1, prior) if case.old_view else (2, current),
        f"{topic}-confirmation": (1, independently_reported),
        f"{topic}-negative": (1, intentional),
        f"{topic}-practical": (1, related),
    }
    # Let different signals disagree. A graph-only note is unrelated, and
    # some candidates may have compatible semantics but no graph support.
    links = {key: expected[key][0] for key in expected
             if position % 4 != 3 or not key.endswith("practical")}
    links[f"{topic}-example-3"] = 1
    if position % 3 == 0:
        links[f"{topic}-example-0"] = 1
    if position % 4 == 1:
        links[f"{topic}-confirmation"] = 99
    links[forgotten_id] = 1
    facts = {key: {"valid_from": 1, "evidence": key, "inferred": False} for key in links}
    anchor = f"anchor-{topic}"
    facts[anchor] = {"valid_from": 1, "evidence": anchor, "inferred": False}
    nodes = [{"op": "put_node", "value": {"node": {"id": key, "properties": {}, "fact": fact},
             "labels": ["MemoryEvidence"]}} for key, fact in facts.items()]
    edges = [{"op": "put_edge", "value": {"edge": {
        "id": f"link-{key}", "from": anchor, "to": key, "relationship": "RELATES_TO",
        "fact": facts[key]}, "properties": {"memory_version": version}, "confidence": None}}
        for key, version in links.items()]
    await client.wait()
    await client.client.graph_transact(GRAPH, nodes + edges, idempotency_key=f"graph-{topic}")
    return expected, distractors, links


def request(case):
    return {
        "memory_collection": COLLECTION, "execution": "adaptive", "max_context_tokens": 8192,
        "sources": {
            "graph": {"collection": GRAPH, "start": {"by": "id", "id": f"anchor-{case.topic}"},
                      "step": {"direction": "outgoing", "relationship": "RELATES_TO"},
                      "path_limit": 12, "limits": {"timeout_ms": 1000}},
            "lexical": case.query, "semantic": {**MODEL, "values": vector()}, "structured": True,
        },
        "candidate_budget": 64,
        "recall": {"subject": subject(case.topic), "category": CATEGORY, "limit": 10,
                   "valid_at_ms": 600 if case.old_view else 1000, "timeout_ms": 1000,
                   "properties": {"environment": "production"}},
    }


def top_k(hits, cutoff, labeled):
    selected = hits[:cutoff]
    ranking = [i for i, hit in enumerate(selected, 1) if hit]
    dcg = sum(1 / math.log2(i + 1) for i in ranking)
    ideal = sum(1 / math.log2(i + 1) for i in range(1, min(labeled, cutoff) + 1))
    return {
        "recall": sum(selected) / labeled, "precision": sum(selected) / cutoff,
        "mrr": 1 / ranking[0] if ranking else 0, "ndcg": dcg / ideal,
    }


def assess(reply, expected, distractors, authorized_links):
    context, links = reply["context"], reply["links"]
    signatures, conflicts, aliases = comparison_signatures(context, links)
    records = context["records"]
    selected = [(row, signature) for row, signature in zip(records, signatures, strict=True)]
    gold = [matches_record(row, sig, expected) for row, sig in selected]
    irrelevant = [matches_record(row, sig, distractors) for row, sig in selected]
    denied = sum(not valid and not distractor for valid, distractor in zip(gold, irrelevant, strict=True))
    assert not denied and not aliases
    assert all(authorized_links.get(link["memory_id"]) == link["memory_version"]
               and link["evidence"] == link["memory_id"]
               for link in links)
    found = {row["id"] for (row, _), hit in zip(selected, gold, strict=True) if hit}
    linked = sum(link["memory_id"] in expected for link in links)
    expected_links = sum(authorized_links.get(key) == revision for key, (revision, _) in expected.items())
    return {
        "found": found, "metrics_at_3": top_k(gold, 3, len(expected)),
        "metrics_at_10": top_k(gold, 10, len(expected)),
        "rank_displacement_at_3": sorted(row["id"] for row, hit in zip(records[3:], gold[3:], strict=True) if hit),
        "forbidden_or_stale": denied, "eligible_irrelevant": sum(irrelevant),
        "evidence_recall": linked / expected_links, "returned": len(records),
        "conflicts": len(conflicts), "bytes": size(reply), "context_bytes": context["context_bytes"],
        "tokens": reply["token_budget"]["estimated_tokens"],
        "storage_reads": reply["execution"]["storage_reads"], "complete": reply["complete"],
    }


async def probe(client, case, position, expected, distractors, links, out):
    selection = request(case)
    pool = await client.call(client.client.intelligent_context, {
        **selection, "recall": {**selection["recall"], "limit": 32},
    })
    inventory = assess(pool, expected, distractors, links)
    emit(out, event="authorized_pool", topic=case.topic,
         records=[{
             "id": row["id"], "version": row["version"], "key": row["key"],
             "lexical_matches": row["lexical_matches"], "bm25_score": row.get("bm25_score"),
             "similarity": row.get("similarity"), "source_verification": row["source_verification"],
         } for row in pool["context"]["records"]],
         graph=pool["links"], sources=pool["sources"])
    evaluated = []
    arms = ARMS if position % 2 == 0 else ARMS[::-1]
    for arm in arms:
        await client.wait()
        started = time.perf_counter_ns()
        reply = await client.client.intelligent_context(
            selection if arm == "default" else {**selection, "ranking": arm},
        )
        elapsed = (time.perf_counter_ns() - started) / 1e6
        assert reply.get("ranking") == (None if arm == "default" else arm)
        result = assess(reply, expected, distractors, links)
        seen = result.pop("found")
        case_result = dict(arm=arm, elapsed_ms=elapsed,
                           pre_ranking_misses=sorted(expected.keys() - inventory["found"]),
                           response_cutoff_misses=sorted(inventory["found"] - seen),
                           historical=case.old_view, **result)
        evaluated.append(case_result)
        emit(out, event="response", topic=case.topic, **case_result, sources=reply["sources"],
             ranked=reply["context"]["records"], graph=reply["links"],
             conflict_records=reply["context"]["conflicts"])
    return evaluated


def report(samples):
    result = {}
    for arm in ARMS:
        rows = [row for row in samples if row["arm"] == arm]
        metrics = {}
        for k in (3, 10):
            measures = [row[f"metrics_at_{k}"] for row in rows]
            metrics[f"at_{k}"] = {score: sum(row[score] for row in measures) / len(rows)
                                  for score in measures[0]}
        result[arm] = {
            **metrics, "queries": len(rows),
            "historical_queries": sum(row["historical"] for row in rows),
            "stale_or_forbidden": sum(row["forbidden_or_stale"] for row in rows),
            "eligible_irrelevant": sum(row["eligible_irrelevant"] for row in rows),
            "pre_ranking_misses": sum(len(row["pre_ranking_misses"]) for row in rows),
            "response_cutoff_misses": sum(len(row["response_cutoff_misses"]) for row in rows),
            "rank_displacement_at_3": sum(len(row["rank_displacement_at_3"]) for row in rows),
            "mean_evidence_recall": sum(row["evidence_recall"] for row in rows) / len(rows),
            "incomplete": sum(not row["complete"] for row in rows),
            "response_bytes_p50": percentile([row["bytes"] for row in rows], .50),
            "response_bytes_max": max(row["bytes"] for row in rows),
            "logical_reads_p50": percentile([row["storage_reads"] for row in rows], .50),
            "logical_reads_max": max(row["storage_reads"] for row in rows),
            "p50_ms": percentile([row["elapsed_ms"] for row in rows], .50),
            "max_ms": max(row["elapsed_ms"] for row in rows),
        }
    return result


async def run(args):
    args.output.mkdir()
    cases = DEVELOPMENT if args.split == "development" else HOLDOUT
    binary_hash = sha(args.binary)
    samples = []
    with (args.output / "observations.jsonl").open("x") as out:
        emit(out, event="configuration", backend=args.backend, split=args.split,
             binary_sha256=binary_hash, driver_sha256=sha(__file__), host=host(),
             pressure=host_pressure(), source="authored_conversation_with_authored_vectors")
        with database(args.binary, args.backend, tenants=("bench", "outside")) as db:
            graph_only = db.local("credential-issue", "bench", "default", "--role", "reader",
                                  "--collection", GRAPH)["api_key"]
            with db.running():
                client = Paced(db.clients["bench"], interval=.02)
                for pos, case in enumerate(cases):
                    expected, distractors, links = await seed_case(client, case, pos)
                    emit(out, event="labels", topic=case.topic, query=case.query,
                         expected=expected, distractors=distractors, requested_graph_revisions=links)
                    samples.extend(await probe(client, case, pos, expected, distractors, links, out))
                selection = {**request(cases[0]), "ranking": "evidence_balanced"}
                try:
                    prohibited = RelayClient(db.endpoint, graph_only)
                    await prohibited.intelligent_context(selection)
                except ProtocolError as error:
                    assert error.code == "FORBIDDEN"
                else:
                    raise AssertionError("the graph grant exposed memory")
                other = await db.clients["outside"].intelligent_context(selection)
                assert not other["context"]["records"] and not other["links"]
                emit(out, event="authorization", graph_only="FORBIDDEN", outsider_records=0)
            emit(out, event="server_exit", code=db.process.returncode)
        emit(out, event="host", stage="after", host=host(), pressure=host_pressure())
    assert sha(args.binary) == binary_hash
    result = dict(split=args.split, backend=args.backend, arms=report(samples))
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--split", choices=("development", "holdout"), required=True)
    parser.add_argument("--backend", choices=("native", "sqlite"), required=True)
    parser.add_argument("--binary", type=Path, required=True)
    if not __debug__:
        parser.error("qualification requires assertions")
    asyncio.run(run(parser.parse_args()))
