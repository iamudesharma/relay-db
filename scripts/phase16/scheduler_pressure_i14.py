#!/usr/bin/env python3
"""Bounded single-shard lifecycle traffic with real authenticated priority lanes."""
import argparse
import asyncio
from collections import Counter, defaultdict
import json
from pathlib import Path
import subprocess
import tempfile
import time
import traceback

from capacity import Client
from passage_retrieval import server_connection, percentile, sha
from voice_duplex_integration import command
from voice_mixed_pressure import failure, invoke, seed

LANES = ("voice", "realtime", "voice", "bulk", "workflow", "read")
TENANTS = 4
WORKERS = 32
NOTE = {"id": "control", "body": {"value": "control"}}


def request(lane, index, voice_ttl):
    if lane == "voice":
        return dict(op="voice_open", session_id=f"i14-{index}", conversation_id=f"i14-{index}", ttl_seconds=voice_ttl)
    if lane == "read":
        return dict(op="get", collection="pressure", id=NOTE["id"])
    if lane == "workflow":
        spec = dict(idempotency_key=f"workflow-{index}",
                    steps=[dict(key="verify", task=dict(kind="verify", payload={"offer": index}))])
        return dict(op="durable_workflow", collection="work", request=dict(op="workflow_enqueue", spec=spec))
    return dict(op="transact", priority=lane, idempotency_key=f"write-{index}", mutations=[
        dict(op="upsert", collection="pressure", document=dict(id=f"item-{slot}", body={"text": "p" * 2048}))
        for slot in range(32)
    ])


def valid_result(lane, index, result):
    if lane == "voice":
        return result.get("conversation_id") == f"i14-{index}"
    if lane == "read":
        return result.get("id") == NOTE["id"] and result.get("body") == NOTE["body"]
    if lane == "workflow":
        workflow = result.get("workflow") or {}
        return (workflow.get("collection") == "work"
                and [step["key"] for step in workflow.get("steps", ())] == ["verify"])
    return result.get("committed") is True


async def drive(port, grants, rate, seconds, voice_ttl):
    queue = asyncio.Queue(128)
    loop = asyncio.get_running_loop()
    begin = loop.time() + .1
    observations = [None] * (rate * seconds)
    clients = [Client(port) for _ in range(WORKERS)]

    async def worker(client):
        try:
            while (offer := await queue.get()) is not None:
                index, due, lane, tenant = offer
                start = loop.time()
                try:
                    status, reply = await asyncio.wait_for(
                        client.request(grants[tenant], index, request(lane, index, voice_ttl)), 4)
                    outcome = (reply.get("error") or {}).get("code", f"HTTP_{status}")
                    if status == 200:
                        outcome = ("OK" if reply.get("request_id") == str(index)
                                   and valid_result(lane, index, reply.get("result") or {}) else "INVALID_RESULT")
                except (TimeoutError, OSError, EOFError, ValueError, KeyError, TypeError) as error:
                    outcome = type(error).__name__
                    client.close()
                end = loop.time()
                observations[index] = dict(lane=lane, tenant=tenant, due_ms=(due - begin) * 1000,
                                           client_queue_ms=(start - due) * 1000, response_ms=(end-due)*1000,
                                           in_window=end <= begin + seconds, outcome=outcome)
        finally:
            client.close()

    async def maintenance():
        output = []
        for index in range(seconds * 2):
            due = begin + index / 2
            await asyncio.sleep(max(0, due - loop.time()))
            operation = "index_publish" if index % 2 == 0 else "index_verify"
            started = time.monotonic()
            outcome = "OK"
            try:
                await asyncio.to_thread(invoke, port, grants[0], operation, index)
            except (ValueError, OSError, RuntimeError, LookupError) as error:
                _, _, outcome = failure(error)
            output.append(dict(lane=operation, response_ms=(time.monotonic()-started)*1000,
                               in_window=loop.time() <= begin+seconds, outcome=outcome))
        return output

    await asyncio.gather(*(c.open() for c in clients))
    workers = [asyncio.create_task(worker(c)) for c in clients]
    background = asyncio.create_task(maintenance())
    for index in range(len(observations)):
        due = begin + index / rate
        await asyncio.sleep(max(0, due - loop.time()))
        tenant = index % TENANTS
        lane = LANES[(index // TENANTS + tenant) % len(LANES)]
        if loop.time() - due > .020 or queue.full():
            observations[index] = dict(lane=lane, tenant=tenant, outcome="SCHEDULING_MISS" if not queue.full()
                                       else "GENERATOR_QUEUE_DROP", in_window=False)
        else:
            queue.put_nowait((index, due, lane, tenant))
    for _ in workers:
        await queue.put(None)
    await asyncio.gather(*workers)
    return observations + await background


def arm(binary, backend, bounded, out, rate, seconds, voice_ttl):
    out.mkdir()
    with tempfile.TemporaryDirectory(prefix="relaydb-i14-scheduler-") as root:
        args = [str(binary), "--data-dir", root]
        if backend == "native":
            args.extend(["--native-storage", "--global-wal", "--native-compact-wal"])
        if bounded:
            args.append("--bounded-background-progress")
        subprocess.run([*args, "init", "--shards", "1"], check=True, capture_output=True)
        grants = [json.loads(subprocess.check_output([*args, "tenant-create", f"pressure-{i}"]))["api_key"]
                  for i in range(TENANTS)]
        with server_connection(args, out / "server.log", out / "server.status",
                               ["--metrics-on-shutdown"]) as (_, connection):
            for token in grants:
                command(connection.port, token, "transact", mutations=[
                    dict(op="insert", collection="pressure", document=NOTE)])
                command(connection.port, token, "voice_open", session_id="pressure-expiry-probe",
                        conversation_id="pressure-expiry-probe", ttl_seconds=1)
            seed(connection.port, grants[0])
            rows = asyncio.run(drive(connection.port, grants, rate, seconds, voice_ttl))
            expiry_outcomes = []
            for token in grants:
                try:
                    command(connection.port, token, "voice_session", session_id="pressure-expiry-probe")
                except RuntimeError as error:
                    _, _, code = failure(error)
                    expiry_outcomes.append(code)
                else:
                    expiry_outcomes.append("ACTIVE")
    metrics = next(json.loads(line) for line in reversed((out/"server.log").read_text().splitlines())
                   if line.startswith('{"'))
    with (out/"observations.jsonl").open("x") as file:
        for row in rows:
            print(json.dumps(row), file=file)
    lanes = defaultdict(list)
    for row in rows:
        lanes[row["lane"]].append(row)
    result = dict(backend=backend, bounded=bounded, duration_s=seconds, offers_per_second=rate,
                  voice_ttl_seconds=voice_ttl, expiry_outcomes=expiry_outcomes,
                  binary_sha256=sha(binary), server_exit=int((out / "server.status").read_text()),
                  per_lane={}, writer=metrics["write_queues"])
    for lane, records in sorted(lanes.items()):
        accepted = [row["response_ms"] for row in records if row["in_window"] and row["outcome"] == "OK"]
        result["per_lane"][lane] = dict(outcomes=Counter(row["outcome"] for row in records),
                                       in_window=len(accepted), p50_ms=percentile(accepted, .50),
                                       p95_ms=percentile(accepted, .95), p99_ms=percentile(accepted, .99))
    (out/"summary.json").write_text(json.dumps(result, indent=2) + "\n")
    return int(result["server_exit"] != 0 or expiry_outcomes != ["NOT_FOUND"] * TENANTS)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("dual", type=Path)
    parser.add_argument("native", type=Path)
    parser.add_argument("--rate", type=int, default=360, metavar="100–384")
    parser.add_argument("--seconds", type=int, default=30, metavar="10–60")
    parser.add_argument("--voice-ttl-seconds", type=int, default=3, metavar="1–120")
    args = parser.parse_args()
    if not (100 <= args.rate <= 384 and 10 <= args.seconds <= 60 and 1 <= args.voice_ttl_seconds <= 120):
        parser.error("rate, duration or voice session TTL outside the workload bounds")
    args.output.mkdir()
    failed = False
    for backend, binary, policy in (("sqlite", args.dual, False), ("native", args.native, True),
                                    ("native", args.native, False), ("sqlite", args.dual, True)):
        label = f"{backend}-{'on' if policy else 'off'}"
        try:
            exit_code = arm(binary.resolve(), backend, policy, args.output / label, args.rate, args.seconds,
                            args.voice_ttl_seconds)
        except (ValueError, OSError, RuntimeError, LookupError, subprocess.SubprocessError):
            traceback.print_exc()
            exit_code = 1
        print(f"{label}={exit_code}", flush=True)
        failed |= exit_code != 0
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
