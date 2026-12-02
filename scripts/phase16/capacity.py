"""Fixed-arrival 32-tenant generator and local HTTP capacity diagnostic."""
import argparse
import asyncio
from collections import Counter, defaultdict
import csv
import gzip
from hashlib import file_digest
import json
from pathlib import Path
import resource
import sys


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docs/benchmarks/phase8-6-native/operations"))
from paced_http import Client, coordinates, operation, percentile  # noqa: E402
from benchmark_phase83 import host, make_sampler  # noqa: E402
from benchmark_phase8_native import probe  # noqa: E402

LATE_US = 20_000
WORKERS = 64
QUEUE = 256


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


async def exercise(args, ready, child_pid):
    loop = asyncio.get_running_loop()
    end_us = args.seconds * 1_000_000
    n = args.seconds * args.rate
    observations = [None] * n
    clients = [Client(ready["port"]) for _ in range(WORKERS)] if ready else [None] * WORKERS
    if ready:
        await asyncio.gather(*(client.open() for client in clients))
    q = asyncio.Queue(QUEUE)
    start = loop.time() + .05
    clock = lambda: round((loop.time() - start) * 1_000_000)

    async def worker(client):
        while (entry := await q.get()) is not None:
            i, due, issued = entry
            sent = clock()
            shard, tenant, key, write = coordinates(i)
            command = operation(i, key, write)
            status = 0
            try:
                if client is None:
                    # Encode the same payload without requiring network or storage.
                    json.dumps({"version": 1, "request_id": str(i), "command": command},
                               separators=(",", ":")).encode()
                    code = "OK"
                else:
                    status, response = await asyncio.wait_for(
                        client.request(ready["grants"][shard][tenant], i, command), timeout=5)
                    if status == 200:
                        result = response.get("result")
                        valid = response.get("request_id") == str(i) and (
                            result.get("committed") is True if write else
                            result.get("id") == f"record-{key:04}" and result["body"]["index"] == key)
                        code = "OK" if valid else "INVALID_RESULT"
                    else:
                        code = response.get("error", {}).get("code", "INVALID_RESPONSE")
            except (TimeoutError, EOFError, ValueError, OSError, KeyError, TypeError, AttributeError) as exc:
                code = type(exc).__name__
                if client:
                    client.close()
            observations[i] = (i, int(write), due, issued, sent, clock(), status, code)

    workers = [asyncio.create_task(worker(client)) for client in clients]
    queue_peak = 0
    samples = []
    sampler = make_sampler()
    next_sample = 0
    cpu_before = resource.getrusage(resource.RUSAGE_SELF)
    for i in range(n):
        due = i * 1_000_000 // args.rate
        delay = start + due / 1_000_000 - loop.time()
        if delay > 0:
            await asyncio.sleep(delay)
        elif i % 8 == 0:
            await asyncio.sleep(0)
        issued = clock()
        if issued >= next_sample:
            samples.append({"issued_us": issued, "queue": q.qsize(),
                            "server_process": sampler(child_pid) if child_pid else None})
            next_sample += 1_000_000
        if issued - due > LATE_US:
            code = "SCHEDULING_MISS"
        elif q.full():
            code = "DRIVER_QUEUE_DROP"
        else:
            q.put_nowait((i, due, issued))
            queue_peak = max(queue_peak, q.qsize())
            continue
        observations[i] = (i, int(coordinates(i)[3]), due, issued, None, None, 0, code)
    for _ in workers:
        await q.put(None)
    await asyncio.gather(*workers)
    cpu_after = resource.getrusage(resource.RUSAGE_SELF)
    for client in clients:
        if client:
            client.close()

    outcome = Counter(row[-1] for row in observations)
    timings = defaultdict(list)
    within = 0
    for _, write, due, issued, sent, done, _, code in observations:
        timings["generator_lateness_us"].append(issued - due)
        if sent is not None:
            timings["client_queue_us"].append(sent - issued)
        if code == "OK" and done <= end_us:
            within += 1
            timings["write_us" if write else "read_us"].append(done - due)
            timings["write_transport_us" if write else "read_transport_us"].append(done - sent)
    return observations, {
        "offered": n, "dispatched": sum(row[4] is not None for row in observations),
        "in_window": within, "drain_ok": outcome["OK"] - within, "outcomes": outcome,
        "queue_peak": queue_peak, "workers": WORKERS, "queue_limit": QUEUE,
        "samples": samples,
        "lateness_limit_us": LATE_US, "in_window_per_second": within / args.seconds,
        "generator_cpu_seconds": (cpu_after.ru_utime - cpu_before.ru_utime
                                  + cpu_after.ru_stime - cpu_before.ru_stime),
        "generator_max_rss_native_units": cpu_after.ru_maxrss,
        "timings": {k: {f"p{p}": percentile(v, p/100) for p in (50, 95, 99)}
                    for k, v in timings.items()},
    }


async def main(args):
    prefix = args.output.resolve()
    prefix.parent.mkdir(parents=True, exist_ok=True)
    stderr = prefix.with_suffix(".stderr.log")
    binary = args.binary.resolve() if args.binary else None
    before, ready, child, final = host(), None, None, {}
    before["vm_stat"] = probe("vm_stat")
    with stderr.open("x") as error_log:
        try:
            if binary:
                child = await asyncio.create_subprocess_exec(
                    str(binary), args.backend, str(args.policy), stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE, stderr=error_log)
                ready = json.loads(await asyncio.wait_for(child.stdout.readline(), 120))
            rows, summary = await exercise(args, ready, child.pid if child else None)
            if child:
                try:
                    child.stdin.write(b"\n")
                    await child.stdin.drain()
                    final = json.loads(await asyncio.wait_for(child.stdout.readline(), 60))
                    final["fixture_exit"] = await asyncio.wait_for(child.wait(), 60)
                except (TimeoutError, OSError, ValueError) as exc:
                    final = {"fixture_shutdown_error": type(exc).__name__}
        finally:
            if child and child.returncode is None:
                child.kill()
                await child.wait()
    after = host()
    after["vm_stat"] = probe("vm_stat")
    summary.update({"backend": args.backend, "duration_s": args.seconds, "rate": args.rate,
                    "tenant_policy": args.policy if binary else None, "host_before": before,
                    "host_after": after, "binary_sha256": digest(binary) if binary else None,
                    "native_before": ready.get("native_before") if ready else None,
                    "writer_before": ready.get("writer_before") if ready else None, **final})
    with gzip.open(prefix.with_suffix(".csv.gz"), "xt", newline="") as file:
        out = csv.writer(file)
        out.writerow(("request", "write", "due_us", "issued_us", "sent_us", "done_us", "status", "outcome"))
        out.writerows(rows)
    with prefix.with_suffix(".json").open("x") as file:
        json.dump(summary, file, indent=2)
    print(json.dumps({k: summary[k] for k in ("backend", "rate", "offered", "in_window", "outcomes")}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("backend", choices=("generator", "sqlite", "native"))
    parser.add_argument("rate", type=int)
    parser.add_argument("seconds", type=int)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--policy", type=int, default=100)
    args = parser.parse_args()
    if (args.backend == "generator") != (args.binary is None) or not (
            1 <= args.rate <= 10000 and 1 <= args.seconds <= 120 and 100 <= args.policy <= 2000):
        parser.error("invalid workload or missing fixture binary")
    asyncio.run(main(args))
