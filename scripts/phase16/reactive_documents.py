"""Local authenticated reactive replay and independent HTTP read diagnostic."""

import argparse
import asyncio
import json
import math
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit, urlunsplit

from websockets.asyncio.client import connect

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS / "phase15_3"))
from memory_corpus import database, emit, host, host_pressure, make_sampler, sha


COLLECTION = "watched"
ID = "subject"
INTERVAL = 0.080
PAGE = {"scan_limit": 32, "filters": [{"field": "open", "value": True}],
        "select": {"kind": "indexed_records", "limit": 4}}
TARGETS = {"key": {"by": "key", "id": ID}, "predicate": {"by": "query", "query": PAGE}}


def milliseconds(start):
    return (time.perf_counter() - start) * 1_000


def timings(values):
    values = sorted(values)
    return {f"p{percent}": values[math.ceil(len(values) * percent / 100) - 1]
            for percent in (50, 95, 99)}


async def send(socket, label, command, **body):
    await socket.send(json.dumps({"version": 1, "request_id": label,
                                  "command": {"op": command, **body}}))


async def receive(socket, kind):
    message = json.loads(await asyncio.wait_for(socket.recv(), 8))
    assert message["type"] == kind, message.get("error", {}).get("code", message["type"])
    return message


async def acknowledge(socket, label, token):
    await send(socket, "ack", "reactive_acknowledge", subscription_id=label, resume_token=token)
    assert (await receive(socket, "response"))["result"]["acknowledged"]


async def register(socket, label, target):
    began = time.perf_counter()
    await send(socket, label, "reactive_subscribe", query={"collection": COLLECTION, "target": target})
    message = await receive(socket, "response")
    elapsed = milliseconds(began)
    result = message["result"]
    assert result["subscription_id"] == label and result["snapshot"]["cursor"] == result["cursor"]
    await acknowledge(socket, label, result["resume_token"])
    return result["cursor"]["sequence"], elapsed


async def read_page(socket, label, began, previous):
    message = await receive(socket, "reactive_changes")
    elapsed = milliseconds(began)
    page = message["page"]
    assert message["subscription_id"] == label
    assert len(page["events"]) == 1 and page["events"][0]["record_id"] == ID
    assert page["events"][0]["collection"] == COLLECTION
    assert previous < page["events"][0]["sequence"] == page["cursor"]["sequence"]
    await acknowledge(socket, label, message["resume_token"])
    return page["cursor"]["sequence"], {"dispatch_to_notification_ms": elapsed,
                                           "event_id": page["events"][0]["event_id"]}


async def write(client, index):
    began = time.perf_counter()
    await client.command({"op": "transact", "idempotency_key": f"reactive-{index}", "mutations": [{
        "op": "upsert", "collection": COLLECTION,
        "document": {"id": ID, "body": {"open": index % 2 == 0, "ordinal": index}},
    }]})
    return milliseconds(began)


async def foreground(client, out, mode, rounds):
    samples = []
    for index in range(rounds):
        began = time.perf_counter()
        reply = await client.command({"op": "get", "collection": "read-control", "id": ID})
        elapsed = milliseconds(began)
        assert reply["id"] == ID
        samples.append(elapsed)
        emit(out, event="foreground", mode=mode, index=index, ms=elapsed)
        await asyncio.sleep(max(0, INTERVAL - (time.perf_counter() - began)))
    return samples


async def run(args, out):
    fingerprint = sha(args.binary)
    emit(out, event="configuration", backend=args.backend, driver_sha256=sha(__file__),
         binary_sha256=fingerprint, machine=host(), pressure=host_pressure(),
         interval_ms=INTERVAL * 1_000, rounds=args.rounds, transport="loopback_http_and_websocket")
    sample = make_sampler()
    writes, push = [], {label: [] for label in TARGETS}
    with database(args.binary, args.backend, tenants=("bench",)) as db:
        with db.running():
            owner = db.clients["bench"]
            await owner.command({"op": "transact", "mutations": [{
                "op": "upsert", "collection": "read-control", "document": {"id": ID, "body": {"ready": True}},
            }]})
            assert (await owner.capabilities())["reactive_document_subscriptions"]
            emit(out, event="resources", stage="before", values=sample(db.process.pid))
            quiet = await foreground(owner, out, "quiet", args.rounds)
            uri = urlsplit(db.endpoint)
            websocket = urlunsplit(("ws", uri.netloc, "/v1/ws", "", ""))
            headers = {"Authorization": f"Bearer {db.keys['bench']}"}
            async with connect(websocket, additional_headers=headers, proxy=None, max_queue=2) as key:
                async with connect(websocket, additional_headers=headers, proxy=None, max_queue=2) as predicate:
                    sockets = {"key": key, "predicate": predicate}
                    positions = {}
                    for label, target in TARGETS.items():
                        positions[label], elapsed = await register(sockets[label], label, target)
                        emit(out, event="register", mode=label, ms=elapsed)
                    busy = asyncio.create_task(foreground(owner, out, "mixed", args.rounds))
                    for index in range(args.rounds):
                        began = time.perf_counter()
                        outcome = await asyncio.gather(
                            write(owner, index),
                            *(read_page(sockets[label], label, began, positions[label]) for label in TARGETS),
                        )
                        writes.append(outcome[0])
                        emit(out, event="write", index=index, ms=outcome[0])
                        pair = []
                        for label, (sequence, row) in zip(TARGETS, outcome[1:]):
                            positions[label] = sequence
                            push[label].append(row["dispatch_to_notification_ms"])
                            pair.append(row["event_id"])
                            emit(out, event="notification", mode=label, index=index, sequence=sequence, **row)
                        assert pair[0] == pair[1]
                        await asyncio.sleep(max(0, INTERVAL - (time.perf_counter() - began)))
                    mixed = await busy
            emit(out, event="resources", stage="after", values=sample(db.process.pid))
    assert sha(args.binary) == fingerprint
    emit(out, event="end", pressure=host_pressure())
    return dict(rounds=args.rounds, write_ms=timings(writes), quiet_get_ms=timings(quiet),
                mixed_get_ms=timings(mixed), notifications_ms={label: timings(values) for label, values in push.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, choices=range(16, 257), default=32)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "observations.jsonl").open("x") as out:
        summary = asyncio.run(run(args, out))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
