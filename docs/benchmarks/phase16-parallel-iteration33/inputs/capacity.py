"""Fixed-arrival generator and 32-partition local HTTP capacity diagnostic."""
import argparse
import asyncio
from collections import Counter, defaultdict
import csv
import gzip
from hashlib import file_digest
import json
import os
from pathlib import Path
import resource
import sys
import time

sys.path.insert(1, str(Path(__file__).resolve().parents[2] / "scripts/phase16"))
from capacity_clock import clock_discontinuities, clock_qualified, clock_sample, platform_clocks
from observation_rows import ObservationRows


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docs/benchmarks/phase8-6-native/operations"))
from paced_http import Client as PlainClient, coordinates, operation, percentile  # noqa: E402
from benchmark_phase83 import host, make_sampler  # noqa: E402
from benchmark_phase8_native import probe  # noqa: E402

LATE_US = 20_000
WORKERS = 64
QUEUE = 256
MAX_WRITE_TRACES = 100_000


class Client(PlainClient):
    """Keep ordinary offers on the original client and trace selected writes."""

    async def request(self, token, i, op, *, timing=None, active_ns=None):
        if timing is None:
            return await super().request(token, i, op)
        if self.writer is None:
            await self.open()
        msg = {"version": 1, "request_id": str(i), "command": op}
        body = json.dumps(msg, separators=(",", ":")).encode()
        header = (f"POST /v1/command HTTP/1.1\r\nHost: 127.0.0.1:{self.port}\r\n"
                  f"Authorization: Bearer {token}\r\nContent-Type: application/json\r\n"
                  "X-RelayDB-Timing: 1\r\n"
                  f"Content-Length: {len(body)}\r\n\r\n").encode()
        timing["wire_sent_active_ns"] = active_ns()
        self.writer.write(header + body)
        await self.writer.drain()
        head = await self.reader.readuntil(b"\r\n\r\n")
        status, *lines = head.split(b"\r\n")
        headers = dict(line.lower().split(b": ", 1) for line in lines if line)
        size = int(headers[b"content-length"])
        if size > 1024 * 1024:
            raise ValueError("oversized response")
        data = await self.reader.readexactly(size)
        timing["wire_received_active_ns"] = active_ns()
        value = headers.get(b"server-timing", b"")
        if len(value) <= 4096:
            timing["server_timing"] = value.decode("ascii", "replace")
        result = json.loads(data)
        if headers.get(b"connection") == b"close":
            self.close()
        return int(status.split()[1]), result


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def write_lane(i, bulk_every):
    # The fixed 80/20 schedule offers one write at the start of each five slots.
    return "bulk" if bulk_every and (i // 5) % bulk_every == 0 else "realtime"


def request_shape(i, key, write, records, bulk_every=0):
    command = operation(i, key, write)
    if write:
        command["mutations"] = command["mutations"][:records]
        if write_lane(i, bulk_every) == "bulk":
            command["priority"] = "bulk"
    return command


def acknowledged_sample(rows, records):
    sample = {}
    for i, write, *_times, code in rows:
        if write and code == "OK":
            shard, tenant, key, _ = coordinates(i)
            operation = request_shape(i, key, write, records)
            sample.setdefault((shard, tenant), {
                "shard_slot": shard, "tenant_slot": tenant,
                "idempotency_key": operation["idempotency_key"],
                "mutations": operation["mutations"],
            })
    return list(sample.values())


def acknowledged_payload(rows, records):
    caller_bytes = body_bytes = 0
    for i, write, *_times, code in rows:
        if write and code == "OK":
            _, _, key, _ = coordinates(i)
            command = request_shape(i, key, write, records)
            caller_bytes += len(json.dumps(command, separators=(",", ":")).encode())
            body_bytes += sum(len(json.dumps(item["document"]["body"], separators=(",", ":")).encode())
                              for item in command["mutations"])
    return caller_bytes, body_bytes


async def exercise(args, ready, child_pid, write_traces=None):
    loop = asyncio.get_running_loop()
    end_us = args.seconds * 1_000_000
    n = args.seconds * args.rate
    observations = ObservationRows(n)
    clients = [Client(ready["port"]) for _ in range(WORKERS)] if ready else [None] * WORKERS
    if ready:
        await asyncio.gather(*(client.open() for client in clients))
    q = asyncio.Queue(QUEUE)
    active_clock = ready.get("active_clock") if ready else None
    if active_clock is not None:
        local = platform_clocks()
        if local is None or local[0] != active_clock:
            raise ValueError("fixture and generator have no shared monotonic clock")
        _, active_clock_id, continuous_clock_id = local

        def active_ns():
            return time.clock_gettime_ns(active_clock_id)

        def sample_clocks():
            return clock_sample(active_clock_id, continuous_clock_id)

        start_clock = sample_clocks()
        start_active_ns = start_clock["active_ns"] + 50_000_000
        start_epoch_us = start_clock["epoch_us"] + 50_000

        def elapsed_us(now_ns):
            return round((now_ns - start_active_ns) / 1_000)

        def clock():
            return elapsed_us(active_ns())

        def offer_delay(due):
            return (start_active_ns + due * 1_000 - active_ns()) / 1e9
    else:
        active_ns = sample_clocks = start_clock = start_active_ns = None
        start = loop.time() + .05
        start_epoch_us = time.time_ns() // 1000 + round((start - loop.time()) * 1e6)

        def clock():
            return round((loop.time() - start) * 1_000_000)

        def offer_delay(due):
            return start + due / 1_000_000 - loop.time()

    async def worker(client):
        while (entry := await q.get()) is not None:
            i, due, issued = entry
            shard, tenant, key, write = coordinates(i)
            tracing = write and write_traces is not None and len(write_traces) < MAX_WRITE_TRACES
            trace = {} if tracing else None
            sent_ns = active_ns() if tracing else None
            sent = elapsed_us(sent_ns) if tracing else clock()
            command = request_shape(i, key, write, getattr(args, "records", 32),
                                    getattr(args, "bulk_every", 0))
            status = 0
            try:
                if client is None:
                    # Encode the same payload without requiring network or storage.
                    json.dumps({"version": 1, "request_id": str(i), "command": command},
                               separators=(",", ":")).encode()
                    code = "OK"
                else:
                    grant = ready["grants"][shard][tenant]
                    request = (client.request(grant, i, command, timing=trace, active_ns=active_ns)
                               if tracing else client.request(grant, i, command))
                    status, response = await asyncio.wait_for(request, timeout=5)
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
            done_ns = active_ns() if tracing else None
            done = elapsed_us(done_ns) if tracing else clock()
            observations[i] = (i, int(write), due, issued, sent, done, status, code)
            if tracing and len(write_traces) < MAX_WRITE_TRACES:
                write_traces.append({"request": i, "status": status, "outcome": code,
                                     "due_active_ns": start_active_ns + due * 1_000,
                                     "issued_active_ns": start_active_ns + issued * 1_000,
                                     "sent_active_ns": sent_ns, "done_active_ns": done_ns, **trace})

    workers = [asyncio.create_task(worker(client)) for client in clients]
    queue_peak = 0
    samples = []
    sampler = make_sampler()

    async def collect_samples():
        while True:
            sample = sample_clocks() if sample_clocks else {}
            elapsed = elapsed_us(sample["active_ns"]) if sample else clock()
            queued = q.qsize()
            process = await asyncio.to_thread(sampler, child_pid) if child_pid else None
            samples.append({"issued_us": elapsed, "queue": queued, "server_process": process, **sample})
            await asyncio.sleep(1)

    sampling = asyncio.create_task(collect_samples())
    cpu_before = resource.getrusage(resource.RUSAGE_SELF)
    for i in range(n):
        due = i * 1_000_000 // args.rate
        delay = offer_delay(due)
        if delay > 0:
            await asyncio.sleep(delay)
        elif i % 8 == 0:
            await asyncio.sleep(0)
        issued = clock()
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
    end_clock = sample_clocks() if sample_clocks else None
    sampling.cancel()
    await asyncio.gather(sampling, return_exceptions=True)
    cpu_after = resource.getrusage(resource.RUSAGE_SELF)
    for client in clients:
        if client:
            client.close()

    outcome = Counter(row[-1] for row in observations)
    timings = defaultdict(list)
    by_lane = defaultdict(Counter)
    bulk_every = getattr(args, "bulk_every", 0)
    within = 0
    clock_events = clock_discontinuities([start_clock, *samples, end_clock]) if start_clock else []
    for i, write, due, issued, sent, done, _, code in observations:
        lane = write_lane(i, bulk_every) if write else "read"
        if bulk_every:
            by_lane[lane][code] += 1
        timings["generator_lateness_us"].append(issued - due)
        if sent is not None:
            timings["client_queue_us"].append(sent - issued)
        if code == "OK" and done <= end_us:
            within += 1
            timings["write_us" if write else "read_us"].append(done - due)
            timings["write_transport_us" if write else "read_transport_us"].append(done - sent)
            if bulk_every and write:
                timings[f"{lane}_write_us"].append(done - due)
    return observations, {
        "offered": n, "dispatched": sum(row[4] is not None for row in observations),
        "in_window": within, "drain_ok": outcome["OK"] - within, "outcomes": outcome,
        "queue_peak": queue_peak, "workers": WORKERS, "queue_limit": QUEUE,
        "observation_storage": "fixed_width",
        "samples": samples,
        "start_epoch_us": start_epoch_us,
        **({"active_clock": active_clock, "start_active_ns": start_active_ns,
            "http_origin_active_ns": ready.get("http_origin_active_ns"),
            "clock_anchor_bracket_ns": ready.get("clock_anchor_bracket_ns"),
            "clock_start": start_clock, "clock_end": end_clock,
            "clock_discontinuities": clock_events,
            "clock_qualified": clock_qualified(clock_events)} if start_clock else {}),
        "lateness_limit_us": LATE_US, "in_window_per_second": within / args.seconds,
        "generator_cpu_seconds": (cpu_after.ru_utime - cpu_before.ru_utime
                                  + cpu_after.ru_stime - cpu_before.ru_stime),
        "generator_max_rss_native_units": cpu_after.ru_maxrss,
        **({"bulk_every": bulk_every, "outcomes_by_lane": by_lane} if bulk_every else {}),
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
    records = getattr(args, "records", 32)
    shards = getattr(args, "shards", 4)
    group_us = getattr(args, "group_us", None)
    compact = getattr(args, "compact", False)
    wal_mode = getattr(args, "wal_mode", None)
    verify_reopen = getattr(args, "verify_reopen", False)
    early_encoding = getattr(args, "early_document_encoding", False)
    write_traces = [] if getattr(args, "trace_writes", False) else None
    wal_stall_trace = getattr(args, "trace_wal_stalls", False)
    single_organization = getattr(args, "single_organization", False)
    env = {name: value for name, value in os.environ.items() if not name.startswith("RELAYDB_CAPACITY_")}
    env["RELAYDB_CAPACITY_SHARDS"] = str(shards)
    if group_us is not None:
        env["RELAYDB_CAPACITY_GROUP_US"] = str(group_us)
    if compact:
        env["RELAYDB_CAPACITY_COMPACT"] = "1"
    if wal_mode:
        env["RELAYDB_CAPACITY_WAL_MODE"] = wal_mode
    if verify_reopen:
        env["RELAYDB_CAPACITY_VERIFY_REOPEN"] = "1"
    if early_encoding:
        env["RELAYDB_CAPACITY_EARLY_DOCUMENT_ENCODING"] = "1"
    if getattr(args, "timeline", False):
        env["RELAYDB_CAPACITY_TIMELINE"] = str(prefix.with_suffix(".timeline.jsonl").resolve())
    if args.backend == "native" and (write_traces is not None or wal_stall_trace):
        env["RELAYDB_CAPACITY_NATIVE_TRACE"] = str(prefix.with_suffix(".native-trace.jsonl").resolve())
    if wal_stall_trace:
        env["RELAYDB_CAPACITY_NATIVE_WAL_STALLS"] = "1"
    if getattr(args, "adaptive_groups", False):
        env["RELAYDB_CAPACITY_ADAPTIVE_GROUPS"] = "1"
    if single_organization:
        env["RELAYDB_CAPACITY_SINGLE_ORGANIZATION"] = "1"
    with stderr.open("x") as error_log:
        try:
            if binary:
                child = await asyncio.create_subprocess_exec(
                    str(binary), args.backend, str(args.policy), stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE, stderr=error_log, env=env)
                ready = json.loads(await asyncio.wait_for(child.stdout.readline(), 120))
                if single_organization and ready.get("organization_count") != 1:
                    raise ValueError("single-organization load requires a compatible fixture")
                if write_traces is not None and (ready.get("active_clock") is None
                                                  or ready.get("http_origin_active_ns") is None):
                    raise ValueError("write timing requires a fixture with monotonic trace support")
                if wal_stall_trace and (ready.get("active_clock") is None or not ready.get("wal_stall_trace")):
                    raise ValueError("WAL stall tracing requires a fixture with sparse monotonic trace support")
            rows, summary = await exercise(args, ready, child.pid if child else None, write_traces)
            if child:
                try:
                    sample = acknowledged_sample(rows, records) if verify_reopen else []
                    instruction = json.dumps(sample).encode() if verify_reopen else b""
                    child.stdin.write(instruction + b"\n")
                    await child.stdin.drain()
                    response = await asyncio.wait_for(child.stdout.readline(), 90)
                    exit_code = await asyncio.wait_for(child.wait(), 10)
                    final = {"fixture_exit": exit_code}
                    if response:
                        final.update(json.loads(response))
                    if verify_reopen:
                        final["expected_reopened_receipts"] = len(sample)
                except (TimeoutError, OSError, ValueError) as exc:
                    final = {"fixture_shutdown_error": type(exc).__name__}
        finally:
            if child and child.returncode is None:
                child.kill()
                await child.wait()
    after = host()
    after["vm_stat"] = probe("vm_stat")
    acknowledged_writes = sum(row[1] and row[-1] == "OK" for row in rows)
    caller_bytes, body_bytes = acknowledged_payload(rows, records) if wal_mode else (None, None)
    summary.update({"backend": args.backend, "duration_s": args.seconds, "rate": args.rate,
                    "shards": shards, "records_per_write": records, "group_us": group_us,
                    "early_document_encoding": early_encoding,
                    "prepared_compact": compact or wal_mode == "both", "wal_mode": wal_mode,
                    "acknowledged_writes": acknowledged_writes,
                    "acknowledged_record_updates": acknowledged_writes * records,
                    "acknowledged_command_json_bytes": caller_bytes,
                    "acknowledged_document_body_json_bytes": body_bytes,
                    "tenant_policy": args.policy if binary else None, "host_before": before,
                    **({"organization_count": ready["organization_count"],
                        "user_partition_count": ready["user_partition_count"]}
                       if ready and "organization_count" in ready else {}),
                    "host_after": after, "binary_sha256": digest(binary) if binary else None,
                    "native_before": ready.get("native_before") if ready else None,
                    "native_resources_before": ready.get("native_resources_before") if ready else None,
                    "storage_bytes_before": ready.get("storage_bytes_before") if ready else None,
                    "writer_before": ready.get("writer_before") if ready else None, **final})
    if wal_stall_trace:
        summary["wal_stall_trace"] = True
    with gzip.open(prefix.with_suffix(".csv.gz"), "xt", newline="") as file:
        out = csv.writer(file)
        out.writerow(("request", "write", "due_us", "issued_us", "sent_us", "done_us", "status", "outcome"))
        out.writerows(rows)
    if write_traces is not None:
        with prefix.with_suffix(".http-trace.jsonl").open("x") as file:
            for trace in write_traces:
                file.write(json.dumps(trace, separators=(",", ":")) + "\n")
        summary["write_trace_rows"] = len(write_traces)
        summary["write_trace_missing_headers"] = sum(not trace.get("server_timing") for trace in write_traces)
        summary["write_trace_omitted"] = sum(row[1] and row[4] is not None for row in rows) - len(write_traces)
    with prefix.with_suffix(".json").open("x") as file:
        json.dump(summary, file, indent=2)
    print(json.dumps({k: summary[k] for k in ("backend", "rate", "offered", "in_window", "outcomes")}))
    return int(bool(binary and (
        final.get("fixture_exit") != 0
        or (verify_reopen and final.get("reopened_receipts") != final.get("expected_reopened_receipts"))
        or summary.get("clock_qualified") is False
    )))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("backend", choices=("generator", "transport", "sqlite", "sqlite-device", "native"))
    parser.add_argument("rate", type=int)
    parser.add_argument("seconds", type=int)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--policy", type=int, default=100,
                        help="historical per-organization requests/s, or 0 to disable the quota")
    parser.add_argument("--single-organization", action="store_true",
                        help="seed 32 user partitions within one organization")
    parser.add_argument("--shards", type=int, choices=(1, 4), default=4)
    parser.add_argument("--records", type=int, choices=(1, 32), default=32)
    parser.add_argument("--bulk-every", type=int, choices=range(2, 17), default=0,
                        help="route every Nth write to the bulk lane")
    parser.add_argument("--group-us", type=int, choices=(0, 1000))
    parser.add_argument("--compact", action="store_true")
    parser.add_argument("--wal-mode", choices=("default", "compact", "prepared", "both"))
    parser.add_argument("--verify-reopen", action="store_true")
    parser.add_argument("--early-document-encoding", action="store_true")
    parser.add_argument("--timeline", action="store_true")
    tracing = parser.add_mutually_exclusive_group()
    tracing.add_argument("--trace-writes", action="store_true")
    tracing.add_argument("--trace-wal-stalls", action="store_true",
                         help="retain slow Native WAL syncs, a fixed WAL sample, and checkpoints")
    parser.add_argument("--adaptive-groups", action="store_true")
    args = parser.parse_args()
    if (args.backend == "generator") != (args.binary is None) or not (
            1 <= args.rate <= 10000 and 1 <= args.seconds <= 1200
            and args.rate * args.seconds <= 2_000_000
            and (args.policy == 0 or 100 <= args.policy <= 2000)
    ) or (args.compact and args.wal_mode) or (args.backend != "native" and (
        args.group_us is not None or args.compact or args.wal_mode or args.early_document_encoding
        or args.adaptive_groups or args.trace_wal_stalls
    )) or (args.backend == "transport" and args.verify_reopen) or (
        args.single_organization and args.backend in {"generator", "transport"}
    ) or (
        (args.timeline or args.trace_writes) and args.backend in {"generator", "transport"}
    ):
        parser.error("invalid workload or missing fixture binary")
    raise SystemExit(asyncio.run(main(args)))
