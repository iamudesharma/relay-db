"""Instrument the frozen capacity fixture and driver for a single local diagnosis."""
import argparse
import asyncio
from collections import deque
from client_calls import Calls
import ctypes
import gc
import json
import mmap
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import time

DIR = Path(__file__).resolve().parent
REPO = Path("/Users/udesh/Documents/Code/relay-db")
DYLIB = Path(os.environ.get("RELAY_DIAG_LIBRARY", DIR / "syscalls.dylib"))
sys.path[:0] = [str(REPO / "target/phase16-iteration34"), str(REPO / "scripts/phase16")]
import capacity

CLOCK = capacity.platform_clocks()[1]
COUNTERS = re.compile(r'\b(reader_refused|catalog_refused|reader_calls);desc="(\d+)"')


def active_ns():
    return time.clock_gettime_ns(CLOCK)


def syscall_path(out, lane):
    return out.with_suffix(f".{lane}-syscalls.bin")


def with_interposer(env, trace):
    env = dict(env)
    env["DYLD_INSERT_LIBRARIES"] = str(DYLIB)
    env["RELAY_DIAG_SYSCALL_TRACE"] = str(trace)
    return env


def without_interposer():
    return {k: v for k, v in os.environ.items()
            if k not in ("DYLD_INSERT_LIBRARIES", "RELAY_DIAG_SYSCALL_TRACE")}


def mark_file(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def driver_id():
    tid = ctypes.c_uint64()
    libc = ctypes.CDLL(None)
    libc.pthread_threadid_np.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64)]
    if libc.pthread_threadid_np(None, ctypes.byref(tid)):
        raise RuntimeError("could not identify driver thread")
    libc.pthread_self.restype = ctypes.c_void_p
    return {"native": tid.value, "pthread": libc.pthread_self()}


async def record(args, client_calls):
    exercise = capacity.exercise
    spawn = asyncio.create_subprocess_exec
    probe_active = None
    slow = deque(maxlen=4096)
    captured = None
    refusals = []
    stalls = []
    collections = []
    observed_reads = 0
    traced_reads = 0
    pending = 0
    last_completion = None
    trigger = None
    freeze_once = False
    observer = None
    observer_file = None
    freeze_timer = None
    started_gc = None

    def freeze():
        nonlocal freeze_once, captured
        if freeze_once:
            return
        capture_clock = active_ns()
        freeze_once = True
        captured = list(slow)
        if observer and observer.poll() is None:
            observer.terminate()
        client_calls.frozen = True
        if args.freeze_offset is not None and not args.scheduler_only:
            for lane in ("server",):
                with syscall_path(args.output, lane).open("r+b") as stream, mmap.mmap(
                    stream.fileno(), 4096
                ) as header:
                    struct.pack_into("=I", header, args.freeze_offset, 1)
        mark_file(args.output.with_suffix(".freeze.json"), {"freeze_active_ns": capture_clock})

    def notice(kind, now, **details):
        nonlocal trigger, freeze_timer
        if trigger is None and probe_active is not None and now - probe_active > 3_000_000_000:
            trigger = {"kind": kind, "noticed_active_ns": now, "inflight": pending, **details}
            mark_file(args.output.with_suffix(".trigger.json"), trigger)
            freeze_timer = asyncio.get_running_loop().call_later(.65, freeze)

    def sample_gc(phase, info):
        nonlocal started_gc
        if phase == "start":
            started_gc = active_ns()
        else:
            now = active_ns()
            if started_gc is not None and now-started_gc >= 500_000:
                collections.append((started_gc, now, info["generation"]))
            started_gc = None

    class TracedClient(capacity.Client):
        async def request(self, token, i, op, *, timing=None, active_ns=None):
            nonlocal pending, last_completion, observed_reads, traced_reads
            write = op["op"] != "get"
            pending += 1
            trace = {}
            try:
                status, message = await super().request(token, i, op, timing=trace,
                                                       active_ns=globals()["active_ns"])
                wire_end = trace["wire_received_active_ns"]
                if last_completion is not None and pending >= 4 and wire_end-last_completion >= 42_000_000:
                    notice("wire_completion_gap", wire_end, prior_completion_active_ns=last_completion)
                last_completion = wire_end
                header = trace.get("server_timing", "")
                if not write:
                    observed_reads += 1
                    traced_reads += bool(header)
                elapsed = wire_end-trace["wire_sent_active_ns"]
                if elapsed >= (16 if write else 7)*1_000_000 or status == 503:
                    shard, _, _, _ = capacity.coordinates(i)
                    row = {"request": i, "shard": shard+1, "write": write, "status": status,
                           "code": message.get("error", {}).get("code"),
                           "counters": {k:int(v) for k,v in COUNTERS.findall(header)}, **trace}
                    slow.append(row)
                    if status == 503:
                        refusals.append(row)
                        notice("http_503", wire_end, request=i, shard=shard+1)
                return status, message
            finally:
                pending -= 1

    async def spawn_frozen(*argv, **kwargs):
        if Path(argv[0]).resolve() == args.binary.resolve():
            if not args.scheduler_only:
                kwargs["env"] = with_interposer(kwargs["env"], syscall_path(args.output, "server"))
        return await spawn(*argv, **kwargs)

    async def observe(case, ready, server_pid, write_traces):
        nonlocal probe_active, observer, observer_file
        observer_file = args.output.with_suffix(".observer.tsv").open("x")
        observer = subprocess.Popen([str(DIR / "scheduler"), str(os.getpid()), str(server_pid)],
                                    stdout=observer_file, env=without_interposer())
        mark_file(args.output.with_suffix(".processes.json"),
                  {"client_pid": os.getpid(), "server_pid": server_pid, "driver_tid":driver_id()})
        probe_active = previous = active_ns()
        previous_cpu = time.thread_time_ns()
        loop = asyncio.get_running_loop()
        callback = None

        def heartbeat():
            nonlocal previous, previous_cpu, callback
            now, cpu = active_ns(), time.thread_time_ns()
            wall = now - previous
            if wall >= 8_000_000:
                stalls.append({"start_active_ns": previous, "end_active_ns": now, "period_ns": 4_000_000,
                               "cpu_delta_ns": cpu-previous_cpu})
                if wall >= 32_000_000:
                    notice("driver_heartbeat_gap", now, prior_heartbeat_active_ns=previous,
                           cpu_delta_ns=cpu-previous_cpu)
            if last_completion is not None and pending >= 8 and now-last_completion >= 42_000_000:
                notice("wire_completion_gap", now, prior_completion_active_ns=last_completion)
            previous, previous_cpu = now, cpu
            callback = loop.call_later(.004, heartbeat)

        callback = loop.call_later(.004, heartbeat)
        try:
            return await exercise(case, ready, server_pid, write_traces)
        finally:
            callback.cancel()
            if freeze_timer:
                freeze_timer.cancel()
            freeze()
            await asyncio.to_thread(observer.wait, timeout=12)
            observer_file.close()

    capacity.Client = TracedClient
    capacity.exercise = observe
    asyncio.create_subprocess_exec = spawn_frozen
    case = argparse.Namespace(output=args.output, binary=args.binary, seconds=args.seconds,
                              rate=1300, backend="native", policy=0, records=32, shards=4,
                              group_us=0, adaptive_groups=True, wal_mode="compact",
                              timeline=True, trace_wal_stalls=True, trace_writes=False, verify_reopen=True)
    gc.callbacks.append(sample_gc)
    try:
        return await capacity.main(case)
    finally:
        gc.callbacks.remove(sample_gc)
        asyncio.create_subprocess_exec = spawn
        mark_file(args.output.with_suffix(".progress.json"),
                  {"driver_heartbeat":stalls, "slow_point_reads":[x for x in captured or [] if not x["write"]],
                   "slow_writes":[x for x in captured or [] if x["write"]], "gc":collections,
                   "read_refusals":refusals, "timing_coverage":{"reads_with_timing":traced_reads,
                   "reads_without_timing":observed_reads-traced_reads}, "trigger":trigger})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("seconds", type=int, default=360)
    parser.add_argument("--scheduler-only", action="store_true")
    parser.add_argument("--freeze-offset", type=int)
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    client_calls = Calls(active_ns)
    client_calls.install()
    try:
        result = asyncio.run(record(args, client_calls))
    finally:
        client_calls.export(args.output.with_suffix(".client-calls.bin"))
    sys.exit(result)
