#!/usr/bin/env python3
"""Reconcile a completed three-profile semantic series and summarize measurements."""
import argparse
from collections import Counter
from datetime import datetime
from functools import lru_cache
import json
from pathlib import Path
from statistics import median


def rows(path):
    with path.open() as file:
        yield from (json.loads(line) for line in file if line.strip())


def distribution(values):
    values = [v for v in values if v is not None]
    return {"samples": len(values), "median": median(values) if values else None,
            "peak": max(values, default=None), "final": values[-1] if values else None}


def counters(stem, window):
    snapshots = [window["native_runtime_sample_start"]]
    for line in stem.with_suffix(".stderr").read_text().splitlines():
        if line.startswith("phase83_sample "):
            snapshots.append(json.loads(line.split(" ", 1)[1]))
    snapshots.append(window["native_runtime_sample_end"])
    valid = [s for s in snapshots if s.get("domains")]
    stats = {
        "samples": len(snapshots),
        "successful_native_snapshots": len(valid),
        "sampler_errors": sum("observation_error" in s for s in snapshots),
        "allocator_live_bytes": distribution((s.get("allocator") or {}).get("size_in_use") for s in snapshots),
        "allocator_reserved_bytes": distribution((s.get("allocator") or {}).get("size_allocated") for s in snapshots),
    }
    if valid:
        usage = [s["native_budget_capacity_reserved_peak"] for s in valid]
        stats.update({
            "retained_wal_bytes": distribution(s["domains"][0]["stats"]["retained_bytes"] for s in valid),
            "reservations_bytes": distribution(u[1] for u in usage),
            "lifetime_peak_reserved_bytes": max(u[2] for u in usage),
        })
    return stats


def process_memory(stem, window):
    workload = window["result"]
    monotonic_start = workload["read_diagnostics"]["queue_window_start_ns"] / 1e9
    wall_start = window["observation_origin_unix_ms"] / 1000 + monotonic_start
    seconds = workload["seconds"]
    samples = list(rows(stem.with_suffix(".memory.jsonl")))
    in_window = []
    quarters = [[], [], [], []]
    for obs in samples:
        elapsed = datetime.fromisoformat(obs["utc"]).timestamp() - wall_start
        if 0 <= elapsed < seconds:
            quarters[min(3, int(elapsed * 4 / seconds))].append(obs)
            in_window.append(obs)

    def series(group, field):
        return distribution(x.get(field) for x in group)
    return {
        "samples": len(samples),
        "timed_window_samples": len(in_window),
        "sampled_process_rss_bytes": series(samples, "resident_bytes"),
        "timed_rss_bytes": series(in_window, "resident_bytes"),
        "timed_physical_footprint_bytes": series(in_window, "physical_footprint_bytes"),
        "timed_rss_quarters": [series(q, "resident_bytes") for q in quarters],
        "timed_footprint_quarters": [series(q, "physical_footprint_bytes") for q in quarters],
    }


READ_FAMILIES = ("document", "outgoing", "property", "replay")
U64_MASK = 2**64 - 1


def read_family(arrival_key, seed):
    # Uniform schedule from storage_lab/queue.rs and the family selection in
    # phase9_semantic_runtime.rs. The benchmark uses ROWS = 1024.
    x = (arrival_key + seed * 0x9e3779b97f4a7c15) & U64_MASK
    x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9) & U64_MASK
    x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & U64_MASK
    x ^= x >> 31
    return READ_FAMILIES[((x >> 20) % 1024) % 4]


@lru_cache(maxsize=16)
def planned_families(total, read_percent, seed):
    counts = Counter()
    for key in range(1, total + 1):
        if key * read_percent // 100 != (key - 1) * read_percent // 100:
            counts[read_family(key, seed)] += 1
    return counts


def read_outcomes(window, config):
    result = window["result"]
    totals = result["read"]
    planned = planned_families(sum(result[l]["offered"] for l in ("read", "write")),
                               config["read_percent"], config["seed"])
    families = {}
    for family in READ_FAMILIES:
        completed = window["service_by_read_operation"][family]["completed"]
        families[family] = {"offered": planned[family], "completed": completed,
                            "unsuccessful": planned[family] - completed}
    traces = result["read_diagnostics"]["shards"]
    columns = {"harness_queue_full": "queue_refused", "generator_expired": "scheduler_expired",
               "worker_failure": "worker_errors"}
    incomplete = set()
    sampled_service = {f: [] for f in READ_FAMILIES}
    for trace, column in columns.items():
        records = [shard[trace] for shard in traces]
        sample = [event for record in records for event in record["samples"]]
        if sum(record["count"] for record in records) != totals[column]:
            raise ValueError(f"trace/lane count mismatch for {column}")
        if len({event["arrival_key"] for event in sample}) != len(sample):
            raise ValueError(f"duplicate arrival in {column} trace")
        counts = Counter()
        for event in sample:
            key = event["arrival_key"]
            family = read_family(key, config["seed"])
            counts[family] += 1
            if trace == "worker_failure":
                sampled_service[family].append((event["finished_ns"] - event["dequeued_ns"]) / 1000)
        if len(sample) != totals[column]:
            incomplete.add(column)
        for family, stats in families.items():
            stats[column] = counts[family] if column not in incomplete else None
            stats[column + "_sampled"] = counts[family]
    for family, stats in families.items():
        # A complete trace for the other two terminal outcomes determines
        # the missing counts exactly. A sampled trace is otherwise a lower bound.
        if len(incomplete) == 1:
            missing = next(iter(incomplete))
            stats[missing] = stats["unsuccessful"] - sum(
                stats[col] for col in columns.values() if col != missing)
            if stats[missing] < stats[missing + "_sampled"]:
                raise ValueError(f"unreconciled {family} {missing} trace")
        if len(incomplete) <= 1 and sum(stats[col] for col in columns.values()) != stats["unsuccessful"]:
            raise ValueError(f"unreconciled {family} failures")
        sample = sampled_service[family]
        stats["earliest_worker_error_samples_service_us"] = {
            "count": len(sample), "median": median(sample) if sample else None,
            "maximum": max(sample, default=None)}
    if sum(planned.values()) != totals["offered"] or any(
            stats["unsuccessful"] < 0 for stats in families.values()):
        raise ValueError("read family schedule did not reconcile")
    return families


def summarize(directory):
    env = json.loads((directory / "environment.json").read_text())
    seen = set()
    for summary in rows(directory / "summary.jsonl"):
        profile = summary["profile"]
        stamp = (summary["trial"], profile)
        if stamp in seen:
            raise ValueError(f"duplicate trial/profile {stamp}")
        seen.add(stamp)
        stem = directory / f"trial-{stamp[0]}-{profile}"
        records = {row["type"]: row for row in rows(stem.with_suffix(".jsonl"))}
        config = records.get("phase9_semantic_configuration", {})
        if "phase9_semantic_window" not in records:
            yield {"trial":stamp[0],"profile":profile,"verified":False,"exit_code":summary["exit_code"],
                   "all_offered_succeeded":summary.get("all_offered_succeeded"),"timed_window_recorded":False}
            continue
        if config["binary_sha256"] != env["binary_sha256"]:
            raise ValueError(f"executable mismatch {stamp}")
        w, checks = records["phase9_semantic_window"], records.get("phase9_semantic_checks", {})
        lanes = {}
        for lane in ("read", "write"):
            d = w["result"][lane]
            failed = d["queue_refused"] + d["scheduler_expired"] + d["worker_errors"]
            if d["completed"] + failed != d["offered"] or d["completed_in_window"] + d["completed_during_drain"] != d["completed"]:
                raise ValueError(f"request accounting mismatch in {stamp}/{lane}")
            lanes[lane] = {k:d[k] for k in ("offered","completed","completed_in_window","completed_during_drain",
                                              "queue_refused","scheduler_expired","worker_errors","first_error","records_per_second")}
            lanes[lane].update({field+"_p99_us":d[field]["p99_us"] for field in
                                ("scheduled_to_completion","service","queue_wait","generator_lag")})
        scopes = checks.get("operations_by_scope", [])
        delivered = sum(r["live_replayed_events"] for r in scopes)
        recovered = sum(r["replayed_after_reopen"] for r in scopes)
        commits = sum(r["commits"] for r in scopes)
        errors = [r for r in scopes if r["replay_error"] is not None]
        batch_size = sum(config["mutations_per_commit"])
        counts_match = bool(scopes) and all(
            r["live_replayed_events"] + r["replayed_after_reopen"] == r["commits"] * batch_size
            for r in scopes)
        reconciled = counts_match and not errors
        if bool(checks.get("all_acknowledged_events_accounted")) != reconciled:
            raise ValueError(f"event reconciliation flag mismatch in {stamp}")
        outstanding = w["result"]["outstanding_reads_writes_at_each_second_end"]
        report = {
            "trial":stamp[0],"profile":profile,"verified":summary["verified_capture"],"exit_code":summary["exit_code"],
            "timed_window_recorded":True,"acknowledged_event_counts_match_each_scope":counts_match,
            "replay_and_recovered_state_verified":reconciled,
            "scope_replay_errors":{r["tenant"]+"/"+r["partition"]:r["replay_error"] for r in errors},"binary_sha256":env["binary_sha256"],
            "seconds":config["requested_seconds"],"rate":config["offered_requests_s"],"seed":config["seed"],
            "read":lanes["read"],"write":lanes["write"],"all_offered_succeeded":checks.get("all_offered_succeeded"),
            "write_fraction_below_50ms":checks.get("write_fraction_below_50ms"),
            "read_p99_below_3ms":checks.get("read_p99_below_3ms"),"write_p99_below_50ms":checks.get("write_p99_below_50ms"),
            "read_class_service":w["service_by_read_operation"],"read_family_outcomes":read_outcomes(w,config),"commits":commits,
            "idempotent_retries":sum(r["retries"] for r in scopes),
            "replayed_live":delivered,"replayed_after_reopen":recovered,
            "runtime_overloads_read_write":[sum(r["runtime_overload_read_write"][i] for r in scopes) for i in (0,1)],
            "outstanding_at_second_end":[distribution(r[i] for r in outstanding) for i in (0,1)],
            "memory":process_memory(stem,w),"runtime_memory_wal":counters(stem,w),
            "coordinator":w["coordinator"],"rolling_coordinator":summary.get("rolling_coordinator"),
            "sqlite_io":w["sqlite_vfs"],
        }
        yield report
    if len(seen) != env["repeats"] * 3:
        raise ValueError("incomplete series")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--families-only", action="store_true",
                        help="emit only exact offered, successful and attributed read failures")
    args = parser.parse_args()
    for row in summarize(args.directory):
        if args.families_only:
            row = {k:row.get(k) for k in ("trial", "profile", "binary_sha256", "read_family_outcomes")}
        print(json.dumps(row,sort_keys=True))
