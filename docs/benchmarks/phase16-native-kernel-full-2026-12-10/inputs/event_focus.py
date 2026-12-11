"""Decode selected plaintext ktrace rows and join syscalls to thread wakeups."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re

PROC = re.compile(r"\((\d+)\)(?:\s+(.*))?$")
MS = 1_000_000


def event(line):
    parts = line.split(maxsplit=9)
    if len(parts) != 10 or not parts[0].isdigit():
        return
    m = PROC.search(parts[9])
    try:
        values = tuple(int(x, 16) for x in parts[3:8])
    except ValueError:
        return
    return (int(parts[0])*125//3, parts[2], values[:4], values[4],
            int(m[1]) if m else None, m[2] if m else None, parts[1])


def report(file, start, targets):
    wake, outgoing, waiting, call = {}, {}, {}, {}
    intervals, run_latency, waits = defaultdict(list), defaultdict(list), defaultdict(list)
    threads = {}
    counts = Counter()
    sched_switch = {"MACH_SCHED", "MACH_STKHANDOFF", "MACH_STKATTACH"}
    for line in file:
        row = event(line)
        if not row:
            continue
        when, op, args, tid, pid, name, delta = row
        if pid in targets:
            counts[(pid,op)] += 1
            if tid not in threads or name:
                threads[tid] = (pid, name)
        if op == "MACH_WAIT":
            waiting[tid] = when
        elif op == "MACH_MKRUNNABLE":
            who = args[0]
            if who not in wake:
                wake[who] = when
            if who in outgoing and who in waiting:
                o = outgoing.pop(who)
                w = waiting.pop(who)
                if 0 <= w <= o <= when:
                    waits[who].append((o,when,when-o,w))
        elif op in sched_switch:
            outgoing[tid] = when
            who = args[1]
            if who in wake:
                entered = wake.pop(who)
                if entered <= when:
                    run_latency[who].append((entered,when,when-entered))
        elif op.startswith(("BSC_","MSC_")) and pid in targets:
            key = (tid,op)
            returning = (op.startswith("BSC_") and args[3] == pid) or "(" in delta
            if returning:
                lhs = call.pop(key,None)
                if lhs and when >= lhs[0]:
                    intervals[tid].append((lhs[0],when,when-lhs[0],op,lhs[1],args))
            else:
                call[key] = (when,args)
    out = []
    focus_offset = lambda x: round((x-start)/1e9,9)
    for tid,(pid,name) in threads.items():
        long = []
        for left,right,duration,op,entry,result in intervals[tid]:
            if duration < 2*MS:
                continue
            sub_wake = [r for r in run_latency[tid] if left <= r[0] <= r[1] <= right]
            sub_wait = [r for r in waits[tid] if left <= r[0] <= r[1] <= right]
            long.append({"op":op, "entry":list(entry), "return":list(result),
                         "from_s":focus_offset(left), "to_s":focus_offset(right),"ms":duration/MS,
                         "blocked_ms":sum(r[2] for r in sub_wait)/MS,
                         "runnable_ms":sum(r[2] for r in sub_wake)/MS,
                         "worst_runnable_ms":max((r[2] for r in sub_wake), default=0)/MS})
        top_runnable = sorted(run_latency[tid], key=lambda r:r[2], reverse=True)[:15]
        out.append({"pid":pid,"tid":tid,"name":name,"calls_paired":len(intervals[tid]),
                    "long_syscalls":sorted(long,key=lambda r:r["from_s"]),
                    "top_runnable":[{"from_s":focus_offset(a),"to_s":focus_offset(b),"ms":n/MS}
                                    for a,b,n in top_runnable]})
    return {"threads":sorted(out,key=lambda t:(t["pid"],-t["calls_paired"])),
            "pid_event_counts":{str(k):{event:count for (pid,event),count in counts.items() if pid==k}
                                for k in sorted(targets)}}


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("focus",type=Path)
    parser.add_argument("--origin-ns",type=int,required=True)
    parser.add_argument("--pid",action="append",type=int,required=True)
    args=parser.parse_args()
    with args.focus.open() as file:
        print(json.dumps(report(file,args.origin_ns,set(args.pid)),indent=2))
