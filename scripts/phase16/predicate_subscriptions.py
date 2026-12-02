"""Compare bounded predicate and invalidation watches on loopback WebSockets."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from collections import Counter
import json
from pathlib import Path
import time
from urllib.parse import urlsplit, urlunsplit

from reactive_documents import (
    PAGE, acknowledge, connect, database, emit, foreground, host, host_pressure,
    make_sampler, milliseconds, register, sha, timings,
)
from mixed import operator_metrics


async def mutate(owner, ordinal, row, matches):
    began = time.perf_counter()
    await owner.command({"op": "transact", "idempotency_key": f"predicate-screen-{ordinal}",
                         "mutations": [{"op": "upsert", "collection": "watched", "document": {
                             "id": row, "body": {"open": matches, "ordinal": ordinal},
                         }}]})
    return milliseconds(began)


async def notification(socket, label, began, previous, row, expected, predicate):
    raw = await asyncio.wait_for(socket.recv(), 8)
    message = json.loads(raw)
    assert message["type"] == "reactive_changes", message.get("error", {}).get("code", message["type"])
    elapsed = milliseconds(began)
    assert message["subscription_id"] == label
    page = message["page"]
    events = page["events"]
    assert previous < page["cursor"]["sequence"]
    invalidated = predicate and len(events) == 1 and events[0]["operation"] == "invalidate"
    if expected is None and not invalidated:
        assert events == [], page
    else:
        assert len(events) == 1 and events[0]["record_id"] == row, page
        assert events[0]["operation"] == expected or invalidated, page
        assert events[0]["sequence"] == page["cursor"]["sequence"]
    await acknowledge(socket, label, message["resume_token"])
    actual = events[0]["operation"] if events else None
    payload_bytes = len(raw.encode("utf-8") if isinstance(raw, str) else raw)
    return (page["cursor"]["sequence"], elapsed, events[0]["event_id"] if events else None,
            actual, payload_bytes)


async def run(args, out):
    fingerprint = sha(args.binary)
    emit(out, event="configuration", backend=args.backend, mode=args.mode,
         active_websockets=args.subscribers, active_watches=args.subscribers,
         writes_per_second=args.rate, rounds=args.rounds, binary_sha256=fingerprint,
         driver_sha256=sha(__file__), host=host(), pressure=host_pressure())
    sample = make_sampler()
    counts = Counter()
    invalidated = set()
    writes, pushes, payload_sizes, lateness = [], [], [], []
    cases = [("member", True, "enter"), ("distractor", False, None),
             ("member", True, "update"), ("member", False, "exit"),
             ("distractor", False, None)]
    target = {"by": args.mode, "query": PAGE}
    with database(args.binary, args.backend, tenants=("bench",)) as db:
        with db.running(operator=True):
            owner = db.clients["bench"]
            await owner.command({"op": "transact", "mutations": [{
                "op": "upsert", "collection": "read-control",
                "document": {"id": "subject", "body": {"ready": True}},
            }]})
            assert (await owner.capabilities())["reactive_predicate_subscriptions"]
            quiet = await foreground(owner, out, "quiet", args.rounds)
            uri = urlsplit(db.endpoint)
            ws_endpoint = urlunsplit(("ws", uri.netloc, "/v1/ws", "", ""))
            headers = {"Authorization": f"Bearer {db.keys['bench']}"}
            before_process = sample(db.process.pid)
            before_operator = operator_metrics(db)
            emit(out, event="resources", stage="before", values=before_process)
            emit(out, event="operator_metrics", stage="before", values=before_operator)
            async with AsyncExitStack() as stack:
                sockets, positions = {}, {}
                for index in range(args.subscribers):
                    label = f"watch-{index}"
                    socket = await stack.enter_async_context(connect(
                        ws_endpoint, additional_headers=headers, proxy=None, max_queue=2))
                    sockets[label] = socket
                    positions[label], elapsed = await register(socket, label, target)
                    emit(out, event="registration", label=label, ms=elapsed)
                mixed_task = asyncio.create_task(foreground(owner, out, "mixed", args.rounds))
                began_run = time.perf_counter()
                for ordinal in range(args.rounds):
                    due = began_run + ordinal / args.rate
                    await asyncio.sleep(max(0, due - time.perf_counter()))
                    began = time.perf_counter()
                    lateness.append((began - due) * 1000)
                    row, matches, delta = cases[ordinal % len(cases)]
                    expected = delta if args.mode == "predicate" else "upsert"
                    results = await asyncio.gather(mutate(owner, ordinal, row, matches), *(
                        notification(socket, label, began, positions[label], row,
                                     "invalidate" if label in invalidated else expected,
                                     args.mode == "predicate")
                        for label, socket in sockets.items()
                    ))
                    writes.append(results[0])
                    same_event = {event_id for _, _, event_id, _, _ in results[1:] if event_id}
                    assert len(same_event) <= 1
                    for label, (sequence, ms, event_id, actual, size) in zip(sockets, results[1:]):
                        if actual == "invalidate":
                            invalidated.add(label)
                        positions[label] = sequence
                        pushes.append(ms)
                        payload_sizes.append(size)
                        counts[actual or "cursor_only"] += 1
                        emit(out, event="notification", ordinal=ordinal, label=label, ms=ms,
                             sequence=sequence, event_id=event_id, operation=actual, payload_bytes=size)
                    emit(out, event="write", ordinal=ordinal, ms=results[0],
                         scheduled_offset_ms=ordinal / args.rate * 1000,
                         dispatch_lateness_ms=lateness[-1])
                measured = time.perf_counter() - began_run
                mixed = await mixed_task
                active_process = sample(db.process.pid)
                emit(out, event="resources", stage="active", values=active_process)
            after_operator = operator_metrics(db)
            emit(out, event="operator_metrics", stage="after", values=after_operator)
    assert sha(args.binary) == fingerprint
    emit(out, event="end", pressure=host_pressure())
    refusals = {name: after_operator["search_admission"][name] - value
                for name, value in before_operator["search_admission"].items()}
    rss = [probe.get("resident_bytes") for probe in (before_process, active_process)]
    return {"writes": len(writes), "frames": len(pushes),
            "invalidated_watches": len(invalidated), "elapsed_seconds": measured,
            "notification_payload_bytes": sum(payload_sizes),
            "sampled_process_rss_bytes": rss, "search_admission_refusals": refusals,
            "dispatch_lateness_ms": timings(lateness), "notification_ms": timings(pushes),
            "writes_ms": timings(writes), "foreground_quiet_ms": timings(quiet),
            "foreground_mixed_ms": timings(mixed), "operations": dict(counts)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("mode", choices=("query", "predicate"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--subscribers", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--rate", type=int, choices=range(1, 21), default=10)
    parser.add_argument("--rounds", type=int, choices=range(16, 129), default=20)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "observations.jsonl").open("x") as out:
        summary = asyncio.run(run(args, out))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
