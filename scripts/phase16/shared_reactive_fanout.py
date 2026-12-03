"""Measure equivalent predicate watches while preserving tenant admission limits."""

import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import json
from pathlib import Path
import time
from urllib.parse import urlsplit, urlunsplit

from predicate_subscriptions import mutate, notification
from reactive_documents import PAGE, connect, database, emit, host, host_pressure, make_sampler, register, sha, timings
from mixed import operator_metrics
from relaydb import ProtocolError


WATCH_RATES = {1: 8, 4: 8, 8: 8, 16: 4, 32: 2, 64: 0.8}
CASES = [("member", True, "enter"), ("distractor", False, None),
         ("member", True, "update"), ("member", False, "exit"), ("distractor", False, None)]


async def foreground(client, out, lane, period, count, start):
    latencies = []
    refused = Counter()
    for index in range(count):
        target = start + index * period
        await asyncio.sleep(max(0, target - time.perf_counter()))
        began = time.perf_counter()
        try:
            response = await client.command({"op": "get", "collection": "read-control", "id": "subject"})
        except ProtocolError as error:
            refused[error.code] += 1
            emit(out, event="failure", lane=lane, index=index, outcome=error.code)
            continue
        assert response["id"] == "subject"
        elapsed = (time.perf_counter() - began) * 1000
        latencies.append(elapsed)
        emit(out, event="foreground", lane=lane, index=index, ms=elapsed,
             dispatch_lateness_ms=(began - target) * 1000)
    return latencies, refused


def metrics_delta(before, after, section):
    left, right = before.get(section) or {}, after.get(section) or {}
    return {key: value - left.get(key, 0) for key, value in right.items()}


async def run(args, out):
    fingerprint = sha(args.binary)
    rate = WATCH_RATES[args.watches]
    foreground_period = 0.17
    foreground_count = max(10, round(args.rounds / rate / foreground_period))
    emit(out, event="configuration", backend=args.backend, implementation=args.implementation,
         active_websockets=args.watches, active_watches=args.watches, independent_predicates=1,
         writes_per_second=rate, rounds=args.rounds, readers_per_shard=1,
         foreground_count=foreground_count, foreground_period_ms=foreground_period * 1000,
         binary_sha256=fingerprint, driver_sha256=sha(__file__), host=host(), pressure=host_pressure())
    sample = make_sampler()
    counts, errors, invalidated = Counter(), Counter(), set()
    writes, notification_times, lateness, rss = [], [], [], []
    with database(args.binary, args.backend, tenants=("bench",)) as db:
        with db.running(operator=True):
            owner = db.clients["bench"]
            await owner.command({"op": "transact", "mutations": [{
                "op": "upsert", "collection": "read-control",
                "document": {"id": "subject", "body": {"ready": True}},
            }]})
            cursor = await owner.command({"op": "event_head"})
            caps = await owner.capabilities()
            assert caps["reactive_predicate_subscriptions"]
            assert caps.get("reactive_shared_evaluation", False) == (args.implementation == "shared")
            quiet, quiet_refusals = await foreground(
                owner, out, "quiet", foreground_period, foreground_count, time.perf_counter())
            host_uri = urlsplit(db.endpoint)
            endpoint = urlunsplit(("ws", host_uri.netloc, "/v1/ws", "", ""))
            headers = {"Authorization": f"Bearer {db.keys['bench']}"}
            sockets, positions = {}, {}
            async with AsyncExitStack() as stack:
                for index in range(args.watches):
                    if index > 0 and index % 24 == 0:
                        await asyncio.sleep(1.1)
                    label = f"watch-{index}"
                    socket = await stack.enter_async_context(connect(
                        endpoint, additional_headers=headers, proxy=None, max_queue=2))
                    sockets[label] = socket
                    positions[label], elapsed = await register(socket, label, {"by": "predicate", "query": PAGE})
                    emit(out, event="registration", label=label, ms=elapsed)
                # Reset the existing tenant rate window after admission-heavy registration.
                await asyncio.sleep(1.1)
                before = operator_metrics(db)
                emit(out, event="operator_metrics", stage="before", values=before)
                base = time.perf_counter() + .05
                reads = asyncio.create_task(foreground(owner, out, "mixed", foreground_period, foreground_count, base))
                for ordinal in range(args.rounds):
                    due = base + ordinal / rate
                    await asyncio.sleep(max(0, due - time.perf_counter()))
                    began = time.perf_counter()
                    lateness.append((began - due) * 1000)
                    row, matches, delta = CASES[ordinal % len(CASES)]
                    responses = await asyncio.gather(mutate(owner, ordinal, row, matches), *(
                        notification(socket, label, began, positions[label], row,
                                     "invalidate" if label in invalidated else delta, True)
                        for label, socket in sockets.items()
                    ), return_exceptions=True)
                    write = responses[0]
                    if isinstance(write, BaseException):
                        errors["write"] += 1
                        emit(out, event="failure", lane="write", ordinal=ordinal, error=type(write).__name__)
                    else:
                        writes.append(write)
                        emit(out, event="write", ordinal=ordinal, ms=write, dispatch_lateness_ms=lateness[-1])
                    for label, result in zip(sockets, responses[1:]):
                        if isinstance(result, BaseException):
                            errors["socket"] += 1
                            reason = result.args[0] if result.args and isinstance(result.args[0], str) else "unknown"
                            reason = reason if reason in {"OVERLOADED", "RATE_LIMITED", "DEADLINE_EXCEEDED",
                                                         "RESYNC_REQUIRED", "BACKPRESSURE"} else "unknown"
                            emit(out, event="failure", lane="socket", ordinal=ordinal, label=label,
                                 error=type(result).__name__, outcome=reason)
                            continue
                        sequence, ms, event_id, operation, size = result
                        positions[label] = sequence
                        counts[operation or "cursor_only"] += 1
                        if operation == "invalidate":
                            invalidated.add(label)
                        notification_times.append(ms)
                        emit(out, event="notification", ordinal=ordinal, label=label, ms=ms,
                             sequence=sequence, event_id=event_id, operation=operation, payload_bytes=size)
                    process = sample(db.process.pid)
                    emit(out, event="resources", ordinal=ordinal, values=process)
                    if process.get("resident_bytes") is not None:
                        rss.append(process["resident_bytes"])
                    if errors:
                        break
                mixed, mixed_refusals = await reads
                after = operator_metrics(db)
                emit(out, event="operator_metrics", stage="after", values=after)
            # This check exercises the ordinary durable replay route with all watches closed.
            await asyncio.sleep(1.1)
            replay = await owner.command({"op": "replay", "after": cursor,
                                          "filter": {"collection": "watched"}, "limit": 64})
            emit(out, event="retained_replay", rows=len(replay["events"]), cursor=replay["cursor"],
                 has_more=replay["has_more"])
            if len(replay["events"]) != len(writes):
                errors["unreconciled_writes"] = abs(len(replay["events"]) - len(writes))
    assert sha(args.binary) == fingerprint
    emit(out, event="end", pressure=host_pressure())
    return {"offered_writes": args.rounds, "completed_writes": len(writes),
            "expected_frames": args.rounds * args.watches, "received_frames": len(notification_times),
            "invalidated_watches": len(invalidated), "retained_events": len(replay["events"]),
            "errors": dict(errors), "ops": dict(counts), "peak_sampled_server_rss": max(rss, default=None),
            "search_admission": metrics_delta(before, after, "search_admission"),
            "reactive_sharing": metrics_delta(before, after, "reactive_sharing"),
            "dispatch_lateness_ms": timings(lateness), "write_ms": timings(writes) if writes else None,
            "notification_ms": timings(notification_times) if notification_times else None,
            "foreground_quiet_ms": timings(quiet) if quiet else None,
            "foreground_mixed_ms": timings(mixed) if mixed else None,
            "foreground_quiet_refusals": quiet_refusals, "foreground_mixed_refusals": mixed_refusals}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("backend", choices=("sqlite", "native"))
    parser.add_argument("implementation", choices=("baseline", "shared"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--watches", type=int, choices=WATCH_RATES, required=True)
    parser.add_argument("--rounds", type=int, choices=range(5, 33), default=10)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "observations.jsonl").open("x") as stream:
        summary = asyncio.run(run(args, stream))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))
    failed = (summary["errors"] or summary["foreground_quiet_refusals"] or summary["foreground_mixed_refusals"]
              or summary["received_frames"] != summary["expected_frames"])
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
