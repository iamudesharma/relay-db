"""Gate the frozen 20-minute Native benchmark on verified trace startup."""
import argparse
import asyncio
import ctypes
import importlib.util
import json
import os
from pathlib import Path
import sys
import time

from p99_watch import Watch

REPO = Path("/Users/udesh/Documents/Code/relay-db")
FIXTURE = REPO / "target/phase16-iteration34"
sys.path.insert(0, str(FIXTURE))
import capacity


def write_json(path, value):
    writing = path.with_suffix(path.suffix + ".writing")
    with writing.open("x") as stream:
        json.dump(value, stream)
        stream.write("\n")
    writing.rename(path)


def clock_marker():
    libc = ctypes.CDLL(None)
    libc.mach_absolute_time.restype = ctypes.c_uint64
    libc.mach_continuous_time.restype = ctypes.c_uint64
    timebase = (ctypes.c_uint32 * 2)()
    if libc.mach_timebase_info(ctypes.byref(timebase)) != 0:
        raise RuntimeError("Mach timebase unavailable")
    low = time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)
    absolute = libc.mach_absolute_time()
    continuous = libc.mach_continuous_time()
    epoch = time.time_ns()
    high = time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)
    return {"uptime_before_ns": low, "uptime_after_ns": high, "absolute_ticks": absolute,
            "continuous_ticks": continuous, "timebase_numer": timebase[0],
            "timebase_denom": timebase[1], "epoch_ns": epoch}


async def run(out, binary):
    exercise = capacity.exercise
    state = out.parent
    event_path = state / "live-p99-misses.jsonl"
    events = event_path.open("x", buffering=1)

    def found(record):
        record["noticed_active_ns"] = time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)
        events.write(json.dumps(record, separators=(",", ":")) + "\n")

    def anchor(start):
        write_json(state / "benchmark-start.json",
                   {"start_active_ns":start, "anchored":clock_marker(), "rate":1300, "duration_s":1200})

    async def gated(case, ready, child_pid, write_traces):
        write_json(state / "trace-targets.json", {"driver_pid": os.getpid(),
                   "fixture_pid": child_pid, "before_trace": clock_marker()})
        expires = time.monotonic() + 360
        while not (state / "trace-ready.json").exists():
            if (state / "trace-abort.json").exists() or time.monotonic() > expires:
                raise RuntimeError("kernel trace was never armed. No load was issued")
            await asyncio.sleep(.10)
        watch = Watch(1200, emit=found, on_anchor=anchor)
        try:
            with watch.instrument(capacity):
                return await exercise(case, ready, child_pid, write_traces)
        finally:
            write_json(state / "benchmark-stop.json", clock_marker())

    capacity.exercise = gated
    spec = importlib.util.spec_from_file_location("frozen_read_timing",
                                                 FIXTURE / "trace-read-overloads.py")
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)
    try:
        return await wrapper.run(argparse.Namespace(output=out, binary=binary,
                                                     seconds=1200, rate=1300))
    finally:
        events.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, default=FIXTURE / "capacity-candidate")
    args = parser.parse_args()
    sys.exit(asyncio.run(run(args.output.resolve(), args.binary.resolve())))
