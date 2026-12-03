"""Compare configured workflow polling and scoped committed-status wakeups."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit

from reactive_documents import (
    connect, database, emit, host, host_pressure, make_sampler, receive, send, sha, timings,
)


COLLECTION = "observed-workflows"
TOPIC = "relaydb.workflow.status.v1"


async def job(client, request):
    return (await client.command({
        "op": "durable_workflow", "collection": COLLECTION, "request": request,
    }))["workflow"]


def step(name, predecessors):
    return {"key": name, "dependencies": predecessors,
            "task": {"kind": "verify", "payload": {"step": name}}}


def live_bytes(root):
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_file():
                total += path.stat().st_size
        except FileNotFoundError:
            continue
    return total


async def drive(db, name, rounds, out):
    client = db.clients[name]
    initial = await client.command({"op": "event_head"})
    socket_url = "ws://" + urlsplit(db.endpoint).netloc + "/v1/ws"
    headers = {"Authorization": f"Bearer {db.keys[name]}"}
    completed = []
    async with connect(socket_url, additional_headers=headers, proxy=None, max_queue=2) as socket:
        await send(socket, "workflow", "subscribe", after=initial,
                   filter={"collection": COLLECTION, "topic": TOPIC})
        assert (await receive(socket, "response"))["result"]["cursor"] == initial
        # Give the optional in-process reader time to establish its initial cursor.
        await asyncio.sleep(0.15)
        previous = initial["sequence"]
        for ordinal in range(rounds):
            started = time.perf_counter()
            workflow = await job(client, {
                "op": "workflow_enqueue_observed",
                "spec": {"idempotency_key": f"timing-{ordinal}", "steps": [
                    step("root", []), step("left", ["root"]), step("right", ["root"]),
                    step("join", ["left", "right"]),
                ]},
            })
            acknowledged = time.perf_counter()
            events = []
            async with asyncio.timeout(20):
                while len(events) < 4:
                    page = (await receive(socket, "events"))["page"]
                    for event in page["events"]:
                        assert event["operation"] == "workflow_status"
                        assert event["collection"] == COLLECTION
                        assert event["record_id"] == workflow["id"]
                        assert previous < event["sequence"]
                        previous = event["sequence"]
                        events.append({
                            "sequence": previous, "state": event["conversation_id"],
                            "recorded_at_ms": event["occurred_at_ms"],
                            "observed_after_ack_ms": 1000 * (time.perf_counter() - acknowledged),
                        })
            assert [event["state"] for event in events] == ["running"] * 3 + ["completed"]
            row = {
                "scope": name, "ordinal": ordinal, "workflow_id": workflow["id"], "events": events,
                "enqueue_ms": 1000 * (acknowledged - started),
                "first_progress_recorded_ms": events[1]["recorded_at_ms"] - events[0]["recorded_at_ms"],
                "first_progress_observed_after_ack_ms": events[1]["observed_after_ack_ms"],
                "terminal_observed_after_ack_ms": events[-1]["observed_after_ack_ms"],
            }
            completed.append(row)
            emit(out, event="workflow", **row)
    return name, initial, completed


async def sample_while_active(db, complete, out):
    sampler = make_sampler()
    results = []
    client = next(iter(db.clients.values()))
    while not complete.is_set():
        start = time.perf_counter()
        document = await client.command({"op": "get", "collection": "control", "id": "foreground"})
        assert document["id"] == "foreground"
        result = {
            "get_ms": 1000 * (time.perf_counter() - start),
            "process": sampler(db.process.pid),
        }
        results.append(result)
        emit(out, event="foreground", **result)
        try:
            await asyncio.wait_for(complete.wait(), 0.10)
        except TimeoutError:
            pass
    return results


async def verify_reopen(db, processed):
    for name, initial, rows in processed:
        client = db.clients[name]
        for row in rows:
            state = await job(client, {"op": "workflow_inspect", "id": row["workflow_id"]})
            assert state["state"] == "completed"
            assert len(state["steps"]) == 4
            assert all(step["state"] == "completed" and step["attempts"] == 1 for step in state["steps"])
        recorded = await client.command({"op": "replay", "after": initial, "limit": 32,
                                         "filter": {"collection": COLLECTION, "topic": TOPIC}})
        assert not recorded["has_more"]
        seen = [(event["record_id"], event["sequence"], event["conversation_id"])
                for event in recorded["events"]]
        expected = [(row["workflow_id"], event["sequence"], event["state"])
                    for row in rows for event in row["events"]]
        assert seen == expected


async def run(args, out):
    fingerprint = sha(args.binary)
    names = [f"scope-{index}" for index in range(args.scopes)]
    emit(out, event="configuration", backend=args.backend, mode=args.mode, scopes=args.scopes,
         rounds=args.rounds, binary_sha256=fingerprint, driver_sha256=sha(__file__),
         host=host(), pressure=host_pressure(), poll_ms=250, status_wake_min_ms=100,
         batch_reconciliation=True,
         continue_after_commit=os.environ.get("RELAYDB_I7_CONTINUE") == "1")
    with database(args.binary, args.backend, tenants=()) as db:
        placements = [db.local("tenant-create", name) for name in names]
        assert len({placement["shard"] for placement in placements}) == args.scopes
        db.keys = {name: placement["api_key"] for name, placement in zip(names, placements)}
        config = Path(db.cli[2])
        settings = json.loads(config.read_text())
        settings["workflow_runtime"] = []
        for name in names:
            grant = db.local("credential-issue", name, "default", "--role", "writer",
                             "--collection", COLLECTION)
            settings["workflow_runtime"].append({
                "credential_id": grant["credential_id"], "collection": COLLECTION,
                "wake_on_status": args.mode == "wake",
                "continue_after_commit": os.environ.get("RELAYDB_I7_CONTINUE") == "1",
                "options": {"worker_id": name, "batch_reconciliation": True},
            })
        config.write_text(json.dumps(settings))
        with db.running():
            client = next(iter(db.clients.values()))
            await client.command({"op": "transact", "mutations": [{
                "op": "insert", "collection": "control", "document": {"id": "foreground", "body": {}},
            }]})
            before = live_bytes(db.root)
            complete = asyncio.Event()
            start = time.perf_counter()
            async with asyncio.TaskGroup() as tasks:
                resources = tasks.create_task(sample_while_active(db, complete, out))
                workers = [tasks.create_task(drive(db, name, args.rounds, out)) for name in names]
                try:
                    await asyncio.gather(*workers)
                finally:
                    complete.set()
            elapsed = time.perf_counter() - start
            processed = [worker.result() for worker in workers]
            samples = resources.result()
            after = live_bytes(db.root)
        with db.running():
            await verify_reopen(db, processed)
        rows = [row for _, _, scoped in processed for row in scoped]
    assert sha(args.binary) == fingerprint
    emit(out, event="recovery", verified_workflows=len(rows), verified_events=len(rows) * 4,
         pressure=host_pressure())
    return {
        "backend": args.backend, "mode": args.mode, "active_scopes": args.scopes,
        "completed_workflows": len(rows), "completed_jobs": len(rows) * 4, "elapsed_s": elapsed,
        "jobs_per_second": len(rows) * 4 / elapsed, "verified_events": len(rows) * 4,
        "enqueue_ms": timings([row["enqueue_ms"] for row in rows]),
        "first_progress_recorded_ms": timings([row["first_progress_recorded_ms"] for row in rows]),
        "first_progress_observed_after_ack_ms": timings(
            [row["first_progress_observed_after_ack_ms"] for row in rows]),
        "terminal_observed_after_ack_ms": timings(
            [row["terminal_observed_after_ack_ms"] for row in rows]),
        "foreground_get_ms": timings([sample["get_ms"] for sample in samples]),
        "peak_sampled_rss_bytes": max(sample["process"].get("resident_bytes", 0) for sample in samples),
        "live_bytes_before": before, "live_bytes_after": after,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("mode", choices=("poll", "wake"))
    parser.add_argument("scopes", type=int, choices=(1, 4))
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, choices=range(1, 9), default=4)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "observations.jsonl").open("x") as out:
        summary = asyncio.run(run(args, out))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
