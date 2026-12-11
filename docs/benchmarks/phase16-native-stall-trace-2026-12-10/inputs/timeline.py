"""Extract the first trigger and its observed call boundaries on CLOCK_UPTIME_RAW."""
import argparse
from collections import Counter, defaultdict
import csv
import gzip
import json
import mmap
from pathlib import Path
import re
import struct

from client_calls import OPS, ROW
from decode_syscalls import inspect

MS = 1_000_000
SEC = 1_000_000_000
TIMING = re.compile(r'(?:^|, )([\w_]+);(desc="([^"]*)"|dur=([0-9.]+))')
CLIENT_HEADER = struct.Struct("=8sQQ")


def client_boundaries(path, left, right):
    with path.open("rb") as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as buf:
        magic, total, capacity = CLIENT_HEADER.unpack_from(buf)
        assert magic == b"RLYPYKQ1"
        assert (len(buf) - CLIENT_HEADER.size) // ROW.size == min(total, capacity)
        for i in range(min(total, capacity)):
            offset = CLIENT_HEADER.size + i*ROW.size
            entered, exited, cpu, fd, timeout, result, kind, err = ROW.unpack_from(buf, offset)
            if entered < right and exited > left:
                yield {"op": OPS[kind], "start_ns":entered, "end_ns":exited,
                       "duration_ns":exited-entered, "cpu_ns":cpu, "fd":fd,
                       "timeout_ns":timeout if kind == 1 else None, "result":result, "error":err}


def host_samples(path, left, right):
    ticks = []
    rows = defaultdict(list)
    domains = {}
    with path.open() as stream:
        for raw in stream:
            values = raw.rstrip("\n").split("\t")
            if values[0] == "tick":
                i, at, done, c, s = map(int, values[1:])
                if left < at < right:
                    ticks.append((at,done,c,s))
                continue
            _,_,lane,tid,at,cpu_user,cpu_system,state,name = values
            tid, at = int(tid), int(at)
            if left < at < right:
                rows[tid if lane == "server" else -tid].append(
                    (at, int(cpu_user), int(cpu_system), int(state)))
                domains[(lane,tid)] = name
    return ticks, rows, domains


def counts(calls, left, right):
    out = Counter()
    for row in calls:
        if row["end_ns"] and left < row["end_ns"] < right and (row["result"] or 0) > 0:
            out[row["op"]] += 1
    return dict(out)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("prefix", type=Path)
    parser.add_argument("--pivot-ns", type=int)
    parser.add_argument("--pthread-offset", type=int, default=0)
    args = parser.parse_args()
    p = args.prefix
    fixture = json.loads(p.with_suffix(".json").read_bytes())
    progress = json.loads(p.with_suffix(".progress.json").read_bytes())
    participants = json.loads(p.with_suffix(".processes.json").read_bytes())
    orig = fixture["start_active_ns"]
    http_orig = fixture["http_origin_active_ns"]
    t = progress["trigger"]
    pivot = args.pivot_ns or (t and t["noticed_active_ns"]) or json.loads(
        p.with_suffix(".freeze.json").read_bytes())["freeze_active_ns"]
    left, right = pivot-200*MS, pivot+150*MS
    lows = [t[k] for k in ("prior_completion_active_ns","prior_heartbeat_active_ns") if t and k in t]
    begin = min(lows, default=pivot-50*MS)
    assert fixture["rate"] == 1300 and fixture["tenant_policy"] == 0
    with p.with_suffix(".server-syscalls.bin").open("rb") as stream, mmap.mmap(
        stream.fileno(), 0, access=mmap.ACCESS_READ
    ) as buf:
        meta, rows = inspect(buf, left, right, 0, None, None)
        native_calls = list(rows)
    driver_calls = list(client_boundaries(p.with_suffix(".client-calls.bin"), left, right))
    ticks, sampled, names = host_samples(p.with_suffix(".observer.tsv"), left, right)
    threadrows = sampled.get(-(participants["driver_tid"]["pthread"] + args.pthread_offset), [])
    for row in native_calls:
        thread = row["pthread"] + args.pthread_offset
        row["thread_name"] = names.get(("server",thread), "")
    driver_near = [r for r in driver_calls if r["end_ns"] >= begin-5*MS and r["start_ns"] <= pivot+5*MS]
    native_near = [r for r in native_calls if (r["end_ns"] or right) >= begin-5*MS and r["start_ns"] <= pivot+5*MS]
    offers, dispatches, completes = [], [], []
    with gzip.open(p.with_suffix(".csv.gz"), "rt") as stream:
        for row in csv.DictReader(stream):
            for field, target in (("issued_us",offers),("sent_us",dispatches),("done_us",completes)):
                if row[field]:
                    ns = orig + int(row[field])*1000
                    if left <= ns <= right:
                        target.append(ns)
            if orig + int(row["due_us"])*1000 > right:
                break
    http = []
    for row in (*progress["slow_point_reads"], *progress["slow_writes"]):
        sent, got = (row[k] for k in ("wire_sent_active_ns","wire_received_active_ns"))
        if left < got and sent < right:
            phases = {m[1]:m[3] if m[3] is not None else float(m[4])
                      for m in TIMING.finditer(row["server_timing"])}
            arrival = http_orig+int(phases["arrival_elapsed_ns"]) if "arrival_elapsed_ns" in phases else None
            http.append({"request":row["request"], "write":row["write"], "shard":row["shard"],
                         "status":row["status"], "sent_ns":sent,"got_ns":got,"arrive_ns":arrival,
                         "to_handler_ns":None if arrival is None else arrival-sent,
                         "wire_ns":got-sent,"timing":phases})
    wal = []
    for raw in p.with_suffix(".native-trace.jsonl").open():
        event = json.loads(raw)
        k = event["kind"]
        a = event.get("sync_started_ns", event.get("started_ns",0))
        b = event.get("sync_finished_ns", event.get("finished_ns",0))
        if a < right and b > left:
            wal.append(event)
    offset = lambda t: round((t-orig)/SEC,9)
    for rows in (native_calls, driver_calls):
        for row in rows:
            row["from_s"] = offset(row["start_ns"])
            row["to_s"] = offset(row["end_ns"]) if row["end_ns"] else None

    thresholds = {"fsync": 0, "fcntl_fullfsync": 0, "pread": 300_000, "pwrite": 300_000}
    withheld = lambda rows: sorted(
        [r for r in rows if r["duration_ns"] is not None and r["duration_ns"] >= thresholds.get(r["op"], MS)],
        key=lambda r:r["start_ns"])
    sampler_gaps = sorted(((b[0]-a[0],offset(a[0]),offset(b[0])) for a,b in zip(ticks,ticks[1:])), reverse=True)[:10]
    result = {"origin_ns":orig, "trigger":t, "pivot_s":offset(pivot), "begin_s":offset(begin),
              "capture_range":[offset(left),offset(right)],"server_trace":meta,
              "clock_qualified":fixture.get("clock_qualified"),"outcomes":fixture.get("outcomes"),
              "reopened_receipts":fixture.get("reopened_receipts"),
              "driver_positive_completed_in_trigger":counts(driver_near,begin,pivot),
              "native_positive_completed_in_trigger":counts(native_near,begin,pivot),
              "driver_slow_calls":withheld(driver_near), "server_slow_calls":withheld(native_near),
              "client_outside_progress":{k: [offset(n) for n in sorted(arr)]
                                         for k,arr in zip(("issued","worker_start","done"),(offers,dispatches,completes))},
              "response_timing":sorted(http,key=lambda x:x["sent_ns"]),
              "max_sampler_tick_gaps":sampler_gaps,
              "driver_thread_samples":[[offset(n),u,s,state] for n,u,s,state in threadrows],
              "server_thread_samples":{
                  str(tid):[[offset(n),u,s,state] for n,u,s,state in sampled[tid]]
                  for (lane,tid),name in names.items()
                  if lane == "server" and any(part in name for part in ("wal","tokio","reader","checkpoint"))
              },
              "server_thread_names":{str(tid):name for (lane,tid),name in names.items() if lane=="server"},
              "native_app_trace":wal}
    print(json.dumps(result,indent=2))


if __name__ == "__main__":
    main()
