"""Bounded audit for the uncompressed partial ATRC saved on this Mac."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import mmap
from pathlib import Path
import struct

FILE_HEADER = struct.Struct("<IHHQIIQQIIII")
CHUNK_HEADER = struct.Struct("<IHHQ")
THREAD = struct.Struct("<QI20s")
EVENT = struct.Struct("<QQQQQQIIQ")
TICK = struct.Struct("<Q")
SYSCALL_FCNTL = {0x040C0170, 0x040C0658}
SCHED = {0x01400000, 0x01400008}
MKRUNNABLE = 0x01400018
DISPATCH = 0x01400080
WAIT = 0x01400040
LOST = 0x07020008
RANGES_US = [(23_980_000, 24_170_000), (24_845_000, 25_088_000)]


def lower(data, offset, count, target):
    low, high = 0, count
    while low < high:
        mid = (low + high) // 2
        if TICK.unpack_from(data, offset + mid * EVENT.size)[0] < target:
            low = mid + 1
        else:
            high = mid
    return low


def chunks(data):
    magic, _, _, header_length, numer, denom, *_ = FILE_HEADER.unpack_from(data)
    if magic != 0x55AA0300 or (numer, denom) != (125, 3):
        raise ValueError("Not the expected uncompressed ATRC/timebase")
    at = 16 + header_length
    events, names = [], {}
    while at + CHUNK_HEADER.size <= len(data):
        tag, _, _, size = CHUNK_HEADER.unpack_from(data, at)
        offset = at + CHUNK_HEADER.size
        if offset + size > len(data):
            raise ValueError("Truncated chunk")
        if tag == 0x1D00:
            if size % THREAD.size:
                raise ValueError("Unrecognized thread map")
            for pos in range(offset, offset + size, THREAD.size):
                tid, pid, process = THREAD.unpack_from(data, pos)
                names[tid] = [pid, process.rstrip(b"\0").decode(errors="replace")]
        elif tag == 0x1E00:
            if size < 8 or (size - 8) % EVENT.size:
                raise ValueError("Unrecognized raw event chunk")
            offset += 8
            count = (size - 8) // EVENT.size
            if count:
                first = TICK.unpack_from(data, offset)[0]
                last = TICK.unpack_from(data, offset + (count - 1) * EVENT.size)[0]
                events.append((offset, count, first, last))
        at += CHUNK_HEADER.size + (size + 7) // 8 * 8
    return names, events


def analyze(data, spans, start_ns, bounds_us, driver_tid, durability_tid, fixture_pid):
    to_ns = lambda ticks: (ticks * 125 // 3) - start_ns
    lo, hi = ((start_ns + t * 1_000) * 3 // 125 for t in bounds_us)
    starts, wake, parked = {}, {}, {}
    calls, dispatches, blocked = [], [], []
    returns_by_pid = Counter()
    loss_markers = event_count = 0
    for offset, count, first, last in spans:
        if last < lo or first >= hi:
            continue
        for ix in range(lower(data, offset, count, lo), lower(data, offset, count, hi)):
            t, a, b, c, d, tid, code, cpu, _ = EVENT.unpack_from(data, offset + ix * EVENT.size)
            event_count += 1
            identity, flag = code & ~3, code & 3
            if code >> 16 == 0x040C and flag == 2:
                returns_by_pid[d] += 1
            if identity == LOST:
                loss_markers += 1
            if identity in SYSCALL_FCNTL:
                key = tid, identity
                if flag == 1:
                    starts[key] = t, a, b
                elif flag == 2 and (entry := starts.pop(key, None)) is not None:
                    started, fd, command = entry
                    if command == 51 and d == fixture_pid:
                        calls.append({
                            "start_ns": to_ns(started), "end_ns": to_ns(t),
                            "elapsed_ns": to_ns(t) - to_ns(started), "tid": tid, "fd": fd,
                            "command": command, "status": a, "return_pid": d,
                        })
            if identity == MKRUNNABLE and a in (driver_tid, durability_tid):
                wake[a] = (t, c)
                if (going_to_sleep := parked.pop(a, None)) is not None:
                    blocked.append({"tid": a, "from_ns": to_ns(going_to_sleep),
                                    "wake_ns": to_ns(t), "elapsed_ns": to_ns(t) - to_ns(going_to_sleep),
                                    "wake_result": c})
            elif identity in SCHED and (runnable := wake.pop(b, None)) is not None:
                when, result = runnable
                dispatches.append({"tid": b, "wake_ns": to_ns(when), "run_ns": to_ns(t),
                                   "elapsed_ns": to_ns(t) - to_ns(when), "wake_result": result,
                                   "dispatch_cpu": cpu})
            elif identity == DISPATCH and a in (driver_tid, durability_tid) and c & 1:
                parked[a] = t
    return {
        "bounds_offer_relative_us": bounds_us,
        "event_count": event_count, "lost_event_markers": loss_markers,
        "bsd_syscall_return_count_by_pid": returns_by_pid,
        "fixture_fullsync_calls": calls, "maximum_runnable_delays_by_tid": {
            str(tid): sorted((x for x in dispatches if x["tid"] == tid),
                             key=lambda x: -x["elapsed_ns"])[:8]
            for tid in (driver_tid, durability_tid)
        },
        "maximum_blocked_delays_by_tid": {
            str(tid): sorted((x for x in blocked if x["tid"] == tid),
                             key=lambda x: -x["elapsed_ns"])[:8]
            for tid in (driver_tid, durability_tid)
        },
    }


def main():
    args = argparse.ArgumentParser()
    args.add_argument("arm_dir", type=Path)
    args.add_argument("--driver-tid", type=int, default=13507341)
    args.add_argument("--durability-tid", type=int, default=13507624)
    opt = args.parse_args()
    arm = opt.arm_dir
    start = json.loads((arm / "benchmark-start.json").read_text())["start_active_ns"]
    pids = json.loads((arm / "trace-targets.json").read_text())
    with (arm / "kernel.atrc").open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
        names, spans = chunks(data)
        assert names[opt.driver_tid][0] == pids["driver_pid"]
        assert names[opt.durability_tid][0] == pids["fixture_pid"]
        results = [analyze(data, spans, start, r, opt.driver_tid, opt.durability_tid, pids["fixture_pid"])
                   for r in RANGES_US]
    first = json.loads((arm / "live-p99-misses.jsonl").read_text().splitlines()[0])
    writes = first["slow_writes"]
    flush_adjacent = []
    for call in results[1]["fixture_fullsync_calls"]:
        if call["elapsed_ns"] < 20_000_000:
            continue
        followers = [{"request": row["request"], "followed_sync_return_by_ns":
                       row["done_us"] * 1_000 - call["end_ns"]}
                      for row in writes if 0 <= row["done_us"] * 1_000 - call["end_ns"] <= 500_000]
        if followers:
            flush_adjacent.append({"sync": call, "certified_slow_completions_within_500us": followers})
    print(json.dumps({
        "arm_dir": str(arm), "source": "uncompressed-atrc-mmap",
        "benchmark_start_active_ns": start, "timebase_numer": 125, "timebase_denom": 3,
        "driver_tid": opt.driver_tid, "driver_pid": pids["driver_pid"],
        "durability_tid": opt.durability_tid, "fixture_pid": pids["fixture_pid"],
        "first_failure_certificate": first, "bounded_slices": results,
        "later_flush_adjacent_slow_completions": flush_adjacent,
        "scope": "Successful flush joins use kernel TID and base debug ID; times alone do not join requests to barriers.",
    }, indent=2))


if __name__ == "__main__":
    main()
