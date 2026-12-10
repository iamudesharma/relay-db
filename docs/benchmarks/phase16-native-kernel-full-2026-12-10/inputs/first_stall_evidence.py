"""Pin the first certified p99 failure to the observed kernel and Native boundaries."""
import csv
import json
from collections import Counter
from pathlib import Path
import sys

from event_focus import event

run = Path(sys.argv[1])
audit = json.loads((run / "p99-audit.json").read_bytes())
first = json.loads((run / "first-miss-requests.json").read_bytes())
coverage = json.loads((run / "kernel-coverage.json").read_bytes())
fixture = json.loads((run / "arm.json").read_bytes())
read = json.loads((run / "arm.read-overloads.json").read_bytes())
origin = first["benchmark_start_active_ns"]
driver = json.loads((run / "trace-targets.json").read_bytes())["driver_pid"]


def offset(ns):
    return round((ns - origin) / 1e9, 9)


def ns_at(seconds):
    return origin + round(seconds * 1e9)


main_tid = 13527024
switches = []
raw_switches = []
with (run / "focus-kernel.txt").open() as stream:
    for line in stream:
        item = event(line)
        if item is None:
            continue
        t, kind, args, tid, pid, _, _ = item
        if t < ns_at(41.9676):
            continue
        if t > ns_at(41.9849):
            break
        if tid == main_tid and pid == driver and kind in ("MACH_DISPATCH","MACH_STKHANDOFF"):
            switches.append({"kind":kind,"offset_s":offset(t),"active_ns":t,
                             "tid":tid,"args":list(args)})
            raw_switches.append(line.rstrip())

preempt = next(x for x in switches if x["kind"] == "MACH_STKHANDOFF"
               and x["args"][0] == 5 and x["offset_s"] > 41.972)
resume = next(x for x in switches if x["kind"] == "MACH_DISPATCH"
              and x["active_ns"] > preempt["active_ns"])
assert preempt["active_ns"] < first["earliest_slow_offer"]["scheduled_offer_active_ns"] < resume["active_ns"]

recent_checkpoints, checkpoint = [], None
slow_group = None
for line in (run / "arm.native-trace.jsonl").open():
    item = json.loads(line)
    if item["kind"] == "maintenance" and item.get("operation") == "background_checkpoint":
        if item["started_ns"] < ns_at(45.79):
            recent_checkpoints.append(item)
        if ns_at(45.79) <= item["started_ns"] < ns_at(45.80) and item["shard"] == 4:
            checkpoint = item
    if item["kind"] == "commit" and ns_at(45.803) <= item["started_ns"] < ns_at(45.811):
        if item["shard"] == 3:
            slow_group = item
assert checkpoint is not None and slow_group is not None
q = checkpoint["checkpoint_detail"]
tail = first["tail_writes_by_offer"]
cohorts = [
    [x for x in tail if ns_at(a) <= x["scheduled_offer_active_ns"] < ns_at(b)]
    for a,b in ((41.97,42.01),(45.8,46.38),(47.55,47.58))
]
assert [len(x) for x in cohorts] == [7,117,1]

headers = ("start_s","end_s","write_p99_us","write_p99_pass","successful_writes_in_load",
           "successful_writes_tail_count_ge_50ms","write_p99_from_worker_start_us")
with (run / "window-check.csv").open("w", newline="") as stream:
    rows = csv.writer(stream, lineterminator="\n")
    rows.writerow(headers)
    rows.writerows([w[k] for k in headers] for w in audit["windows"])

result = {
    "first_window":first["window"],
    "earliest_slow_offer":first["earliest_slow_offer"],
    "largest_slow_offer":max(tail,key=lambda x:x["offer_to_response_us"]),
    "early_cohort":{"slow_writes":len(cohorts[0]),"driver_kernel_switches":switches,
                    "off_cpu": [preempt, resume],
                    "off_cpu_ns":resume["active_ns"]-preempt["active_ns"],
                    "kernel_rows":raw_switches},
    "dominant_cohort":{"slow_writes":len(cohorts[1]),
        "checkpoint_start_s":offset(checkpoint["started_ns"]),
        "checkpoint_data_sync_started_s":offset(q["data_sync_started_ns"]),
        "checkpoint_data_sync_ns":checkpoint["data_sync_ns"],
        "checkpoint_metadata_sync_ns":checkpoint["metadata_sync_ns"],
        "first_retained_slow_shard3_commit_s":offset(slow_group["started_ns"]),
        "first_retained_slow_shard3_wal_wait_ns":slow_group["wal_finished_ns"]-slow_group["wal_started_ns"],
        "guaranteed_miss_at_s":offset(audit["live_certificates"]["records"][0]["noticed_active_ns"])},
    "kernel_coverage":coverage, "overall_write_p99_us":fixture["timings"]["write_us"]["p99"],
    "read_503s_with_timing":len(read["overloads"]),
    "all_read_503s_waiting_for_reader":all(x["counters"].get("reader_refused")==1
                                          and x["counters"].get("reader_calls")==0
                                          for x in read["overloads"]),
    "receipt_replay":fixture["reopened_receipts"],
}
print(json.dumps(result,indent=2))
