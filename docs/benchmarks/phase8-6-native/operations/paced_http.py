#!/usr/bin/env python3
"""Open-loop authenticated HTTP comparison against the disposable Phase 8.6 Rust server."""
import argparse
import asyncio
from collections import Counter
import gzip
import json
import math
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "scripts"))
from benchmark_phase83 import host, inputs, make_sampler, utc
from benchmark_phase84 import scenario
from benchmark_phase8_native import probe, sha256

MASK = (1 << 64) - 1
PROFILES = ("sqlite-production", "native-compact-events", "sqlite-device")
SEED = 7204
TEXT = "p" * 384


def coordinates(i):
    # Identical to storage_lab/queue.rs for uniform placements, 80% reads.
    x = (i + 1 + SEED * 0x9E3779B97F4A7C15) & MASK
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & MASK
    x ^= x >> 31
    return x % 4, (x >> 12) % 8, (x >> 20) % 1024, (i + 1) * 80 // 100 == i * 80 // 100


def operation(i, first, write):
    if not write:
        return {"op": "get", "collection": "notes", "id": f"record-{first:04}"}
    mutations = []
    for offset in range(32):
        index = (first + offset) % 1024
        mutations.append({"op": "upsert", "collection": "notes", "document": {
            "id": f"record-{index:04}",
            "body": {"index": index, "label": (index + i + 1) % 4, "text": TEXT}
        }})
    return {"op": "transact", "idempotency_key": f"request-{i+1}", "mutations": mutations}


class Client:
    def __init__(self, port):
        self.port = port
        self.reader = None
        self.writer = None

    async def open(self):
        self.reader, self.writer = await asyncio.open_connection("127.0.0.1", self.port, limit=64 * 1024)

    def close(self):
        if self.writer:
            self.writer.close()
            self.writer = None

    async def request(self, token, i, op):
        if self.writer is None:
            await self.open()
        msg = {"version": 1, "request_id": str(i), "command": op}
        body = json.dumps(msg, separators=(",", ":")).encode()
        header = (f"POST /v1/command HTTP/1.1\r\nHost: 127.0.0.1:{self.port}\r\n"
                  f"Authorization: Bearer {token}\r\nContent-Type: application/json\r\n"
                  f"Content-Length: {len(body)}\r\n\r\n").encode()
        self.writer.write(header + body)
        await self.writer.drain()
        head = await self.reader.readuntil(b"\r\n\r\n")
        status, *lines = head.split(b"\r\n")
        headers = dict(line.lower().split(b": ", 1) for line in lines if line)
        size = int(headers[b"content-length"])
        if size > 1024 * 1024:
            raise ValueError("oversized response")
        result = json.loads(await self.reader.readexactly(size))
        if headers.get(b"connection") == b"close":
            self.close()
        return int(status.split()[1]), result


async def control(child, command):
    child.stdin.write(command.encode() + b"\n")
    await child.stdin.drain()


def percentile(values, p):
    return sorted(values)[max(0, math.ceil(len(values) * p) - 1)] if values else None


async def run_case(binary, profile, args, trial, sample, out):
    config = scenario(profile, 4, args.seconds, args.rate)
    base = {key: value for key,value in os.environ.items()
            if not key.startswith(("RELAY_BENCH_", "PHASE84_", "PHASE85_"))}
    settings = {**config["environment"],
           "RELAY_BENCH_DWELL_US": "1000", "RELAY_BENCH_CACHE_PAGES": "1024",
           "RELAY_BENCH_DIRTY_PAGES": "1024", "RELAY_BENCH_SCHEDULE": "1",
           "RELAY_BENCH_SEGMENT_MIB": "64", "RELAY_BENCH_CHECKPOINT_MIB": "48",
           "RELAY_BENCH_BACKGROUND_SYNC": "1", "RELAY_BENCH_READERS_PER_SHARD": "2"}
    env = {**base, **settings}
    name = f"{trial}-{profile}"
    log = (out / f"{name}.stderr").open("x")
    child = await asyncio.create_subprocess_exec(str(binary), "http-server", profile, env=env, stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE, stderr=log, limit=2*1024*1024)
    clients = []
    sample_task = None
    worker_tasks = []
    try:
        ready = json.loads(await asyncio.wait_for(child.stdout.readline(), 600))
        grants = ready["grants"]
        assert len(grants) == 4 and all(len(g) == 8 for g in grants)
        port = int(ready["address"].rsplit(":", 1)[1])
        clients = [Client(port) for _ in range(args.connections)]
        await asyncio.gather(*(c.open() for c in clients))
        q = asyncio.Queue(args.queue)
        n = args.seconds * args.rate
        rows = [None] * n
        snapshot = []
        before = None
        loop = asyncio.get_running_loop()
        await control(child, "start")
        before = json.loads(await asyncio.wait_for(child.stdout.readline(), 20))
        t0 = loop.time() + 0.02
        deadline = t0 + args.seconds
        now_us = lambda: round((loop.time() - t0) * 1_000_000)
        first_write = None
        outstanding = 0
        offered = 0

        async def measure():
            while True:
                snapshot.append({"t_us": now_us(), "offered": offered, "outstanding": outstanding,
                                 "client_queue": q.qsize(), "server": sample(child.pid), "host_load": os.getloadavg()})
                await asyncio.sleep(1)

        async def worker(c):
            nonlocal first_write, outstanding
            while True:
                item = await q.get()
                if item is None:
                    return
                i, due, issued, shard, part, first, write = item
                sent = now_us()
                try:
                    status, msg = await asyncio.wait_for(c.request(grants[shard][part], i, operation(i, first, write)), 5)
                    if status == 200:
                        valid = (msg.get("request_id") == str(i) and (
                            msg["result"].get("committed") is True if write else
                            msg["result"]["id"] == f"record-{first:04}" and msg["result"]["body"]["index"] == first))
                        code = "OK" if valid else "INVALID_RESULT"
                    else:
                        code = msg.get("error",{}).get("code", "INVALID_RESPONSE")
                except (TimeoutError, OSError, EOFError, ValueError, KeyError, TypeError, asyncio.IncompleteReadError) as err:
                    status, code = 0, type(err).__name__
                    c.close()
                done = now_us()
                rows[i] = (i, int(write), shard, part, due, issued, sent, done, status, code)
                if write and code == "OK" and first_write is None:
                    first_write = (i, shard, part, first)
                outstanding -= 1
                q.task_done()

        worker_tasks = [asyncio.create_task(worker(c)) for c in clients]
        sample_task = asyncio.create_task(measure())
        for i in range(n):
            due = i * 1_000_000 // args.rate
            target = t0 + due / 1_000_000
            if loop.time() < target:
                await asyncio.sleep(target - loop.time())
            issued = now_us()
            shard, part, first, write = coordinates(i)
            offered += 1
            if loop.time() >= deadline:
                rows[i] = (i, int(write), shard, part, due, issued, issued, issued, 0, "GENERATOR_EXPIRED")
            else:
                try:
                    q.put_nowait((i, due, issued, shard, part, first, write))
                    outstanding += 1
                except asyncio.QueueFull:
                    rows[i] = (i, int(write), shard, part, due, issued, issued, issued, 0, "CLIENT_QUEUE_FULL")
        await q.join()
        drain_us = max(0, now_us() - args.seconds * 1_000_000)
        sample_task.cancel()
        for _ in clients:
            await q.put(None)
        await asyncio.gather(*worker_tasks)
        await control(child, "end")
        after = json.loads(await asyncio.wait_for(child.stdout.readline(), 20))
        # Validate idempotency *outside* the counted VFS/latency window.
        await asyncio.sleep(1.1)
        retry_checked = False
        if first_write:
            i, shard, part, first = first_write
            token = grants[shard][part]
            async def call(i, op):
                status, msg = await asyncio.wait_for(clients[0].request(token, i, op), 5)
                assert status == 200, status
                return msg["result"]
            head = await call("verify-1", {"op": "event_head"})
            saved = await call("retry", operation(i, first, True))
            assert saved["committed"] and (await call("verify-2", {"op": "event_head"})) == head
            retry_checked = True
        for c in clients:
            c.close()
        await control(child, "stop")
        assert await asyncio.wait_for(child.wait(), 30) == 0
        with gzip.open(out / f"{name}.csv.gz", "xt", compresslevel=3) as trace:
            trace.write("scheduled_id,write,shard,scope,due_us,issued_us,sent_us,done_us,http_status,outcome\n")
            trace.writelines(",".join(map(str, row)) + "\n" for row in rows)
        summaries = {}
        for kind in [0, 1]:
            selected = [r for r in rows if r[1] == kind]
            ok = [r for r in selected if r[9] == "OK"]
            summaries["write" if kind else "read"] = {
                "offered": len(selected), "completed": len(ok), "in_window": sum(r[7] <= args.seconds * 1_000_000 for r in ok),
                "outcomes": dict(Counter(r[9] for r in selected)), "http_status": dict(Counter(r[8] for r in selected)),
                "e2e_p99_us": percentile([r[7] - r[4] for r in ok], .99),
                "client_queue_p99_us": percentile([r[6] - r[5] for r in ok], .99),
                "generator_lag_p99_us": percentile([r[5] - r[4] for r in selected], .99),
                "request_response_p99_us": percentile([r[7] - r[6] for r in ok], .99),
                "below_50ms": sum(r[7] - r[4] < 50_000 for r in ok),
            }
        result = {"trial": trial, "profile": profile, "utc_end": utc(), "seconds": args.seconds, "rate": args.rate,
                  "storage_environment": settings, "connections": args.connections, "client_queue_limit": args.queue, "seed": SEED,
                  "offered": n, "final_drain_us": drain_us, "workload": summaries, "retry_verified": retry_checked,
                  "samples": snapshot, **before, **after}
        result["in_window_written_rows_s"] = summaries["write"]["in_window"] * 32 / args.seconds
        return result
    finally:
        for task in worker_tasks + ([sample_task] if sample_task else []):
            if not task.done():
                task.cancel()
        for c in clients:
            c.close()
        if child.returncode is None:
            child.terminate()
            await child.wait()
        log.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--rate", type=int, default=1300)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--connections", type=int, default=48)
    parser.add_argument("--queue", type=int, default=128)
    parser.add_argument("--profiles", nargs="+", choices=PROFILES, default=PROFILES)
    args = parser.parse_args()
    if not (1<=args.seconds<=1200 and 1<=args.rate<=2500 and 1<=args.repeats<=4
            and 1<=args.connections<=96 and 1<=args.queue<=512):
        parser.error("profile exceeds qualification bounds")
    binary=args.binary.resolve(strict=True)
    out=args.output
    out.mkdir(parents=True,exist_ok=False)
    sha = inputs()
    sha[str(Path(__file__).resolve().relative_to(ROOT))] = sha256(Path(__file__))
    sample=make_sampler()
    with (out/"results.jsonl").open("x", buffering=1) as output:
        print(json.dumps({"type":"environment","utc":utc(),"host":host(),"binary_sha256":sha256(binary),
                          "source_sha256":sha,"git_rev":probe("git","rev-parse","HEAD"),"toolchain":probe("rustc","-Vv"),
                          "argv":sys.argv[1:], "profiles":args.profiles}), file=output)
        for trial in range(1,args.repeats+1):
            for profile in (args.profiles if trial%2 else reversed(args.profiles)):
                print(utc(),trial,profile,flush=True)
                result=await run_case(binary,profile,args,trial,sample,out)
                print(json.dumps({"type":"measurement",**result}),file=output)

if __name__=="__main__":
    asyncio.run(main())
