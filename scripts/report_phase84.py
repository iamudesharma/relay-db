#!/usr/bin/env python3
"""Check Phase 8.4 capture completeness and derive runtime comparisons."""

import argparse
import json
from pathlib import Path
from statistics import median

from report_phase82 import fmt, percentile, replace_output, table
from report_phase83 import validate_window


MIB = 1 << 20


def capture(path):
    with path.open() as handle:
        line = handle.readline()
        if not line:
            return None
        header = json.loads(line)
        if header.get("type") != "environment" or "expected_cases" not in header:
            return None
        rows, seen, failures = [], set(), []
        for line in handle:
            if not line.endswith("\n"):
                break
            row = json.loads(line)
            if row["type"] == "resume":
                for k in ("binary_sha256", "source_files_sha256", "expected_cases"):
                    if row[k] != header[k]:
                        raise ValueError(f"{path}: mixed {k} in resumed runs")
            elif row["type"] == "failure":
                failures.append(row)
            elif row["type"] == "mixed":
                key = (row["trial"], row["case_index"])
                if key in seen or row["trial"] not in range(1, header["repeats"] + 1):
                    raise ValueError(f"{path}: duplicate or invalid case {key}")
                seen.add(key)
                declared = header.get("configuration")
                if declared is not None and declared[row["case_index"]] != row["configuration"]:
                    raise ValueError(f"{path}: configuration differs from matrix for {key}")
                validate_window(row)
                rows.append(row)
            else:
                raise ValueError(f"{path}: unrecognized runtime record")
    if len(rows) > header["expected_cases"]:
        raise ValueError(f"{path}: too many completed cases")
    return header, rows, failures


def outcomes(value, field):
    return "/".join(fmt(value[lane][field]) for lane in ("read", "write"))


def p99(value, field="scheduled_to_completion"):
    return "/".join(fmt(percentile(value[lane], field), 2) for lane in ("read", "write"))


def divide(numerator, denominator, multiplier=1):
    return (numerator * multiplier / denominator) if denominator else None


def metric_delta(value, family, section, fields):
    start = next(row for row in value["phase83_observations"] if row["phase"] == "window_start")
    end = next(row for row in value["phase83_observations"] if row["phase"] == "drained")
    total = {name: 0 for name in fields}
    for before, after in zip(start[family], end[family], strict=True):
        left, right = before.get(section, {}), after.get(section, {})
        for name in fields:
            total[name] += right.get(name, 0) - left.get(name, 0)
    return total


def case_label(path, row):
    return f"{path.stem} t{row['trial']}c{row['case_index'] + 1}"


def memory_bounds(label, config, value, outstanding):
    observations = [s for s in value["phase83_observations"] if s["phase"] in ("window_start", "measuring", "drained")]
    start, end = observations[0], observations[-1]
    allocator = [s["allocator"] for s in observations if s["allocator"]]
    live_peak = max((s["size_in_use"] for s in allocator), default=None)
    zone_capacity = max((s["size_allocated"] for s in allocator), default=None)
    zone_slack = max((s["size_allocated"] - s["size_in_use"] for s in allocator), default=None)

    def sum_shards(sample, key):
        values = [r["working_set"].get(key) for r in sample["shards"]]
        return sum(values) if values and all(v is not None for v in values) else None

    page_counts = [sum_shards(sample, "page_id_high_water") for sample in (start, end)]
    page_ids = "/".join(fmt(v) if v is not None else "—" for v in page_counts)
    retirement = max(sum_shards(sample, "retired_pages") for sample in observations)
    max_wal = sum(r["stats"]["peak_retained_bytes"] for r in end["domains"])
    final_wal = sum(r["stats"]["retained_bytes"] for r in end["domains"])
    width = max(1, len(outstanding) // 4)
    queue_shape = "/".join(fmt(median(values[1] for values in part), 1)
                           for part in (outstanding[:width], outstanding[-width:]))
    bytes_fields = (live_peak, zone_capacity, zone_slack, max_wal, final_wal)
    return (label, config["name"], queue_shape, page_ids, fmt(retirement),
            *(fmt(v / MIB, 2) if v is not None else "—" for v in bytes_fields))


def report(folder):
    artifacts, performance, storage, metrics, memory, tree = [], [], [], [], [], []
    bounds, sync, gates, readiness = [], [], [], []
    for path in sorted(folder.glob("*.jsonl")):
        saved = capture(path)
        if saved is None:
            continue
        header, rows, failures = saved
        artifacts.append((f"[{path.name}]({path.name})", header["suite"],
                          header["binary_sha256"][:12], len(rows), header["expected_cases"], len(failures)))
        for row in rows:
            label, v, config = case_label(path, row), row["result"], row["configuration"]
            env = config.get("environment", {})
            write = v["write"]
            late = write.get("completed_at_or_above_50ms")
            below = divide(write["completed"] - late, write["completed"], 100) if late is not None else None
            outstanding = v["outstanding_reads_writes_at_each_second_end"]
            performance.append((
                label, config["name"], config["shards"], config["seconds"], config["rate"],
                "varied" if env.get("PHASE84_VARIED_PAYLOAD") == "1" else "repeated",
                config["command"][9], fmt(write["records_per_second"], 1),
                outcomes(v, "queue_refused"), outcomes(v, "scheduler_expired"), outcomes(v, "worker_errors"),
                outcomes(v, "completed_during_drain"), p99(v), fmt(below, 3), p99(v, "queue_wait"),
                p99(v, "service"), p99(v, "generator_lag"), max(sample[1] for sample in outstanding),
                fmt(row["load_average_start"][0], 2),
            ))
            if header["suite"] in ("qualification", "soak"):
                failures_at_admission = sum(v[lane][field] for lane in ("read", "write") for field in
                                            ("queue_refused", "scheduler_expired", "worker_errors"))
                read_p99 = percentile(v["read"], "scheduled_to_completion")
                read_pass = read_p99 is not None and read_p99 < 3
                write_pass = late is not None and write["completed"] > 0 and 100 * late <= write["completed"]
                gates.append((label, config["name"], "pass" if failures_at_admission == 0 else "miss",
                              "pass" if read_pass else "miss", "pass" if write_pass else "miss",
                              fmt(write["records_per_second"], 1)))
            start = next(s for s in v["phase83_observations"] if s["phase"] == "window_start")["elapsed_ms"]
            quarters = [[] for _ in range(4)]
            footprints = []
            for sample in row["process_samples"]:
                elapsed = sample["elapsed_ms"] - start
                if 0 <= elapsed < config["seconds"] * 1000 and "resident_bytes" in sample:
                    quarters[int(4 * elapsed // (config["seconds"] * 1000))].append(sample["resident_bytes"])
                    if "physical_footprint_bytes" in sample:
                        footprints.append(sample["physical_footprint_bytes"])
            budget = v.get("native_budget_capacity_reserved_peak")
            memory.append((label, config["name"], "/".join(fmt(median(q) / MIB, 1) if q else "—" for q in quarters),
                           fmt(row["process_peak_rss_bytes"] / MIB, 1),
                           fmt(max(footprints) / MIB, 1) if footprints else "—",
                           fmt(budget[2] / MIB, 1) if budget else "—"))
            if row["engine"] != "native":
                measured = v["sqlite_vfs_sync"]
                counts = dict(zip(measured["columns"], measured["total"], strict=True))
                sync.append((label, config["name"], fmt(counts["calls"]), fmt(counts["sync_full"]),
                             fmt(counts["sync_normal"]), fmt(counts["elapsed_ns"] / 1e9, 3), fmt(counts["errors"])))
                continue
            bounds.append(memory_bounds(label, config, v, outstanding))
            domain = metric_delta(v, "domains", "stats", (
                "barriers", "logical_transactions", "logical_payload_bytes", "appended_bytes", "sync_ns",
                "append_ns", "framing_ns", "coordinator_busy_ns", "coordinator_idle_ns", "group_wait_ns",
                "envelope_prepare_ns", "segment_rotation_ns", "manifest_persist_ns", "compact_submissions",
                "singleton_dispatches_observed",
            ))
            logical_wal = metric_delta(v, "shards", "wal_commits", ("bytes",))["bytes"]
            data = metric_delta(v, "shards", "data", ("write_bytes",))["write_bytes"]
            records = metric_delta(v, "shards", "document_record_bytes", (
                "primary", "secondary_index", "event_outbox", "idempotency", "revision"))
            total = domain["appended_bytes"] + data
            checkpoints = metric_delta(v, "shards", "checkpoints", (
                "idle_writeback_pages", "pressure_writeback_pages", "pressure_writeback_internal_pages",
                "checkpoint_dirty_pages", "checkpoint_dirty_internal_pages", "freelist_pages",
            ))
            storage.append((label, config["name"], fmt(write["logical_payload_bytes"] / MIB, 2),
                            fmt(sum(records.values()) / MIB, 2), fmt(records["event_outbox"] / MIB, 2),
                            fmt(logical_wal / MIB, 2), fmt(domain["appended_bytes"] / MIB, 2), fmt(data / MIB, 2),
                            fmt(divide(total, write["logical_payload_bytes"]), 2),
                            fmt(divide(total, sum(records.values())), 2),
                            "/".join(fmt(checkpoints[f]) for f in checkpoints)))
            seconds = config["seconds"]
            metrics.append((label, config["name"], fmt(domain["logical_transactions"]), fmt(domain["barriers"]),
                            fmt(divide(domain["logical_transactions"], domain["barriers"]), 2),
                            fmt(divide(domain["sync_ns"], seconds, 1e-7), 2),
                            fmt(divide(domain["coordinator_busy_ns"], seconds, 1e-7), 2) if domain["coordinator_busy_ns"] else "—",
                            "/".join(fmt(domain[f] / 1e9, 3) for f in (
                                "append_ns", "framing_ns", "group_wait_ns", "coordinator_idle_ns", "envelope_prepare_ns",
                                "segment_rotation_ns", "manifest_persist_ns")), fmt(domain["compact_submissions"])))
            observed = domain["singleton_dispatches_observed"]
            if observed:
                begin = next(s for s in v["phase83_observations"] if s["phase"] == "window_start")
                end = next(s for s in v["phase83_observations"] if s["phase"] == "drained")
                arrivals = [0, 0, 0]
                for first, last in zip(begin["domains"], end["domains"], strict=True):
                    for i, (a, b) in enumerate(zip(first["stats"]["singleton_arrival_histogram"],
                                                   last["stats"]["singleton_arrival_histogram"], strict=True)):
                        arrivals[i] += b - a
                readiness.append((label, config["name"], fmt(observed), *(fmt(divide(sum(arrivals[:i + 1]), observed, 100), 2)
                                                                         for i in range(len(arrivals)))))
            tree_stats = metric_delta(v, "shards", "tree_writes", (
                "root_changes", "internal_copies", "leaf_copies", "local_page_edits", "leaf_splits",
                "internal_splits", "separator_edits", "page_images", "retired_pages",
            ))
            reuse = metric_delta(v, "shards", "working_set", ("page_payload_reuses", "retired_dirty_images"))
            tree.append((label, config["name"], *(fmt(x) for x in tree_stats.values()), *(fmt(x) for x in reuse.values())))
    return "\n\n".join((
        "# Phase 8.4 runtime captures",
        "Throughput counts completions inside the offered window. Latency and byte totals include accepted final drain. "
        "R/W counts separate reads and writes. The exact 50 ms success fraction disambiguates histogram buckets. "
        "Each JSONL header contains complete source input hashes and per-case configuration.",
        "## Coverage", table(("Capture", "Suite", "Executable SHA-256 prefix", "Completed", "Expected", "Execution failures"), artifacts),
        "## Qualification latency and admission", "A read pass uses the upper p99 histogram bound. A write pass uses the exact threshold counter. Rate, queue, WAL and memory are evaluated alongside these checks.",
        table(("Case", "Profile", "Zero refusal, expiry and errors", "Read p99 <3 ms", "Write p99 <50 ms", "In-window written rows/s"), gates),
        "## Runtime performance", table(("Case", "Profile", "Shards", "Seconds", "Offered/s", "Payload", "Batch",
            "Written rows/s", "Refused R/W", "Expired R/W", "Errors R/W", "Drain R/W", "p99 R/W ms", "Writes <50 ms %",
            "Queue p99 R/W ms", "Service p99 R/W ms", "Generator p99 R/W ms", "Peak outstanding writes", "Launch load"), performance),
        "## Persistence traffic", "These are backend file writes. Encoded authoritative bytes include instrumented record keys and values. "
        "The page-count column gives idle / pressure / pressure internal / checkpoint / checkpoint internal / freelist.",
        table(("Case", "Profile", "Caller MiB", "Authoritative MiB", "Outbox MiB", "Decoded shard WAL MiB", "Physical WAL MiB",
            "Data-file MiB", "Writes / caller", "Writes / authoritative", "Writeback page counts"), storage),
        "## Coordinator", "Busy covers serialized execution. Sync, append and manifest can be subsets of busy. Producer preparation sums "
        "time across shard threads. Stage seconds give append / framing / collection wait / first-request idle / producer / rotation / manifest.",
        table(("Case", "Profile", "Logical transactions", "Barriers", "Transactions / barrier", "Commit sync % of window",
            "Coordinator busy % of window", "Stage seconds", "Compact envelopes"), metrics),
        "## Singleton readiness", "Among measured non-voice singleton dispatches, share with an eligible next-group submission within each cumulative window. This is an observational count and gives no counterfactual latency or throughput guarantee.",
        table(("Case", "Profile", "Prior singletons scored", "Within 250 µs %", "Within 500 µs %", "Within 1,000 µs %"), readiness),
        "## Memory", table(("Case", "Profile", "Quarter-median RSS MiB", "Whole-process RSS peak MiB", "Sampled physical footprint MiB",
            "Peak native reservations MiB"), memory),
        "## Working-set and retention bounds", "Queue shape gives the first and final quarter medians of outstanding writes. High-water IDs are summed across shards at window start and after drain. Allocator values are sampled process malloc-zone peaks. WAL peak is the global domain high-water counter, which can include fixture open.",
        table(("Case", "Profile", "Queue first/final", "Page ID high water start/end", "Peak sampled retired pages",
            "Allocator live MiB", "Allocator zone capacity MiB", "Allocator zone slack MiB", "Peak WAL MiB", "Final WAL MiB"), bounds),
        "## SQLite synchronization", "VFS xSync includes WAL and database files. Elapsed time is cumulative across threads, and can exceed the offered window.",
        table(("Case", "Profile", "xSync calls", "Full flags", "Normal flags", "Cumulative seconds", "Errors"), sync),
        "## B+tree work", "These counts cover published transactions. A local edit reuses an already mutable page image within "
        "that transaction. The serializer preserves every independent logical commit.",
        table(("Case", "Profile", "Root changes", "Internal COW copies", "Leaf COW copies", "Local edits", "Leaf splits", "Internal splits",
            "Separator edits", "WAL page images", "Retired pages", "Reused payloads", "Retired dirty images"), tree),
    )) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path)
    args = parser.parse_args()
    replace_output(args.captures / "report.md", report(args.captures).encode())


if __name__ == "__main__":
    main()
