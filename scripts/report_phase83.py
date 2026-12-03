#!/usr/bin/env python3
"""Validate Phase 8.3 captures and rebuild their report without running benchmarks."""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
from statistics import median
from urllib.parse import quote
from xml.sax.saxutils import escape

from benchmark_phase83 import ARMS, matrix
from report_phase82 import fmt, percentile, queue_histogram, replace_output, table


LANES = ("read", "write")
ARMS_NAMES = tuple(arm[0] for arm in ARMS)
SUITES = (
    "smoke", "headline", "qualification", "rates", "refine", "dwell", "shards",
    "fixed-per-shard", "fixed-total", "checkpoint", "soak", "component-profile", "long-soak",
)
FOLLOWUP_SUITES = ("p99-tuning", "p99-screen", "p99-checkpoints", "p99-background", "p99-qualification", "p99-sustained",
                   "p99-controls", "p99-dwell", "p99-rotation", "p99-reuse", "p99-long")
MIB = 2**20
COUNTS = (
    "offered", "completed", "completed_in_window", "completed_during_drain",
    "queue_refused", "scheduler_expired", "worker_errors",
)


@dataclass
class Capture:
    path: Path
    header: dict
    rows: list
    issues: list
    baseline: bool

    @property
    def binary(self):
        return self.header["binary_sha256"]

    @property
    def suite(self):
        return "Phase 8.2 replay" if self.baseline else self.header["suite"]

    @property
    def expected(self):
        return self.header["repeats"] * 2 if self.baseline else self.header["expected_cases"]


def validate_window(row):
    value = row["result"]
    if sum(value[lane]["offered"] for lane in LANES) != math.floor(value["rate"] * value["seconds"]):
        raise ValueError("offered arrivals disagree with the configured window")
    backlog = value["outstanding_reads_writes_at_each_second_end"]
    if len(backlog) != math.ceil(value["seconds"]) or any(len(b) != 2 or min(b) < 0 for b in backlog):
        raise ValueError("invalid outstanding-arrival samples")
    for index, lane in enumerate(LANES):
        entry = value[lane]
        for counter in COUNTS:
            if entry[counter] != sum(shard[lane][counter] for shard in value["shard_results"]):
                raise ValueError(f"{lane} {counter} disagrees with per-shard totals")
        if entry["completed"] != entry["completed_in_window"] + entry["completed_during_drain"]:
            raise ValueError(f"{lane} completions do not reconcile with drain")
        if entry["offered"] != entry["completed"] + sum(entry[key] for key in COUNTS[-3:]):
            raise ValueError(f"unaccounted {lane} arrivals")
        if sum(entry["completions_by_second"].values()) != entry["completed_in_window"]:
            raise ValueError(f"in-window {lane} completions disagree with second samples")
        if not entry["worker_errors"] and backlog[-1][index] != entry["completed_during_drain"]:
            raise ValueError(f"outstanding {lane} requests disagree with the final drain")
        if not 0 <= entry.get("completed_at_or_above_50ms", 0) <= entry["completed"]:
            raise ValueError(f"invalid {lane} 50 ms threshold count")
        for field in ("scheduled_to_completion", "generator_lag", "queue_wait", "service"):
            if field not in entry:
                continue
            bins = entry[field].get("bins_upper_ns_count")
            if bins is not None:
                if any(upper < 0 or count <= 0 for upper, count in bins):
                    raise ValueError(f"invalid {lane} {field} histogram bins")
                if sum(count for _, count in bins) != entry["completed"]:
                    raise ValueError(f"{lane} {field} histogram disagrees with completions")
        for sample in entry.get("slowest_sampled_reads_ns", []):
            stages = sum(sample[n] for n in ("generator_lag", "harness_queue", "service"))
            if abs(stages - sample["end_to_end"]) > 2:
                raise ValueError("a correlated reader sample has inconsistent timing")

    sync = value.get("sqlite_vfs_sync")
    if sync is not None:
        columns = len(sync["columns"])
        rows = sync["deltas"]
        if len(sync["classes"]) != len(rows) or any(len(r) != columns for r in rows):
            raise ValueError("invalid per-class SQLite xSync counters")
        if [sum(r[i] for r in rows) for i in range(columns)] != sync["total"]:
            raise ValueError("SQLite xSync counters disagree with per-file classes")

    observations = value.get("phase83_observations", [])
    for sample in observations:
        for shard in sample.get("shards", []):
            wal = shard["wal_commits"]
            if sum(wal["frames"].values()) != wal["bytes"]:
                raise ValueError("WAL frame decomposition does not reconcile with payload bytes")


def load(path):
    lines = path.read_bytes().splitlines(keepends=True)
    if not lines or not lines[0].endswith(b"\n"):
        return None
    header = json.loads(lines[0])
    if header.get("type") != "environment" or "suite" not in header:
        return None
    baseline = path.stem == "phase82-qualification-replay"
    if not baseline and ("expected_cases" not in header or header["suite"] not in (*SUITES, *FOLLOWUP_SUITES, "memory")):
        return None

    capture = Capture(path, header, [], [], baseline)
    keys = matrix(header["suite"], header.get("candidate"), header.get("background_checkpoint", False)) if not baseline else None
    if keys is not None and len(keys) * header["repeats"] != capture.expected:
        raise ValueError(f"{path}: matrix disagrees with expected case count")
    completed = set()
    for n, line in enumerate(lines[1:], 2):
        if not line.strip():
            continue
        if not line.endswith(b"\n"):
            capture.issues.append(f"Line {n} is still being written.")
            break
        row = json.loads(line)
        try:
            kind = row["type"]
            if kind == "resume":
                for field in ("suite", "repeats", "source_files_sha256", "binary_sha256"):
                    if row[field] != header[field]:
                        raise ValueError(f"resume changes the {field}")
                if any(row.get(key) != header.get(key) for key in ("candidate", "background_checkpoint")):
                    raise ValueError("resume changes the candidate or checkpoint mode")
                continue
            if kind == "failure":
                capture.issues.append(
                    f"Trial {row['trial']} case {row['case_index']} exited {row['exit_code']}."
                )
                continue
            if kind != "mixed":
                raise ValueError(f"unexpected record type {kind}")
            if not 1 <= row["trial"] <= header["repeats"]:
                raise ValueError("out-of-range repeat")
            if baseline:
                identity = (row["trial"], row["engine"])
                if row["engine"] not in ("native", "sqlite"):
                    raise ValueError("unexpected engine in Phase 8.2 replay")
            else:
                index = row["case_index"]
                if not 0 <= index < len(keys) or row["configuration"] != keys[index]:
                    raise ValueError("record configuration does not match the indexed matrix case")
                identity = (row["trial"], index)
                config = keys[index]
                value = row["result"]
                if any(value[k] != config[k] for k in ("shards", "seconds", "rate")):
                    raise ValueError("result shape differs from the configured case")
                if row["engine"] != config["command"][2] or row["path"] != config["command"][1]:
                    raise ValueError("result engine or path differs from its command")
            if identity in completed:
                raise ValueError("duplicate completed case")
            validate_window(row)
            completed.add(identity)
            capture.rows.append(row)
        except (IndexError, KeyError, TypeError, ValueError) as error:
            raise ValueError(f"{path}:{n}: {error}") from error
    return capture


def partial_record(row, phase):
    return next((s for s in row["result"].get("phase83_observations", []) if s["phase"] == phase), None)


def numeric_deltas(before, after, counters):
    totals = {}
    for key in counters:
        deltas = [value[key] - before[identity][key] for identity, value in after.items()]
        if any(delta < 0 for delta in deltas):
            raise ValueError(f"cumulative counter {key} went backward within a trial")
        totals[key] = sum(deltas)
    return totals


def observations(row):
    before = partial_record(row, "window_start")
    after = partial_record(row, "drained")
    if before is None or after is None:
        return None

    def by_id(sample, collection, key, field):
        return {record[key]: record[field] for record in sample[collection] if field in record}

    def span(collection, key, field, counters=None):
        start = by_id(before, collection, key, field)
        end = by_id(after, collection, key, field)
        if start.keys() != end.keys():
            raise ValueError("observer inventory changed during a trial")
        if not end:
            return {}
        return numeric_deltas(start, end, counters or next(iter(end.values())).keys())

    native_data = span("shards", "shard", "data")
    native_wal = span("shards", "shard", "wal")
    local_commit = span("shards", "shard", "wal_commits", ("transactions", "groups", "bytes", "append_ns", "sync_ns"))
    native_frames = numeric_deltas(
        {s["shard"]: s["wal_commits"]["frames"] for s in before["shards"]},
        {s["shard"]: s["wal_commits"]["frames"] for s in after["shards"]},
        ("leaf_image_bytes", "internal_image_bytes", "overflow_image_bytes", "frame_header_bytes",
         "checksum_bytes", "page_id_bytes", "commit_body_bytes", "retirement_bytes"),
    ) if after["shards"] else {}
    checkpoints = span("shards", "shard", "checkpoints")
    document_records = span("shards", "shard", "document_record_bytes")
    domain_fields = (
        "barriers", "shard_submissions", "logical_transactions", "dwell_ns", "queue_wait_ns",
        "framing_ns", "append_ns", "sync_ns", "append_calls", "appended_bytes", "envelope_overhead_bytes",
        "rejected_groups", "failed_groups", "checkpoint_notices", "checkpoint_ns", "segment_file_syncs",
        "manifest_file_syncs", "directory_syncs", "segment_rotations", "reclaimed_segments",
    )
    domains = span("domains", "group", "stats", domain_fields)
    widths = [0] * 32
    dwell = [0] * 9
    initial = {d["group"]: d["stats"] for d in before["domains"]}
    for end in after["domains"]:
        for key, counters in (("shards_per_barrier", widths), ("dwell_histogram", dwell)):
            for i, (base, final) in enumerate(zip(initial[end["group"]][key], end["stats"][key], strict=True)):
                counters[i] += final - base

    shared_ids = {shard for domain in after["domains"] for shard in domain["shards"]}
    start_wal = by_id(before, "shards", "shard", "wal")
    independent_syncs = sum(
        record["wal"]["syncs"] - start_wal[record["shard"]]["syncs"]
        for record in after["shards"] if record["shard"] not in shared_ids
    )
    return {
        "start": before, "end": after, "data": native_data, "local_wal": native_wal,
        "local_commit": local_commit, "frames": native_frames, "records": document_records,
        "checkpoints": checkpoints, "domains": domains, "widths": widths, "dwell": dwell,
        "physical_wal_syncs": independent_syncs + domains.get("segment_file_syncs", 0),
        "virtual_wal_syncs": native_wal.get("syncs", 0) - independent_syncs,
    }


def duration(row):
    return int(row["result"]["seconds"])


def outcome_pairs(value, key):
    return "/".join(fmt(value[lane][key]) for lane in LANES)


def latency_pair(value, key="scheduled_to_completion", pct="p99_us"):
    return "/".join(fmt(percentile(value[lane], key, pct), 2) for lane in LANES)


def misses(value):
    return sum(value[lane][k] for lane in LANES for k in COUNTS[-3:])


def offer_thresholds(row):
    v = row["result"]
    return (
        v["write"]["records_per_second"] >= 8320
        and v["write"]["queue_refused"] == 0
        and all(v[lane][key] == 0 for lane in LANES for key in ("scheduler_expired", "worker_errors"))
        and (percentile(v["read"]) or math.inf) < 3
        and (percentile(v["write"]) or math.inf) < 50
    )


def gate_a_fixture(row):
    v = row["result"]
    return (v["shards"], v["rate"], v["read_pct"], v["batch"]) == (4, 1300, 80, 32)


def capture_name(capture, row):
    return f"{capture.path.stem} t{row['trial']} c{row['case_index'] + 1}"


def name(row):
    return row.get("configuration", {}).get("name", row["engine"])


def med(numbers):
    values = [value for value in numbers if value is not None]
    return median(values) if values else None


def ratio(numerator, denominator):
    return numerator / denominator if numerator is not None and denominator else None


def mib(value, digits=1):
    return fmt(value / MIB if value is not None else None, digits)


def millis(value, digits=2):
    return fmt(value / 1e6 if value is not None else None, digits)


def main_rows(current):
    for capture, row in current:
        v = row["result"]
        cfg = row["configuration"]
        accepted = "/".join(fmt(v[k]["offered"] - v[k]["queue_refused"] - v[k]["scheduler_expired"]) for k in LANES)
        load = row["load_average_start"][0]
        cpus = capture.header.get("host", {}).get("logical_cpus")
        load_label = fmt(load, 2) + (" †" if cpus and load >= cpus else "")
        yield (
            capture_name(capture, row), name(row), v["shards"], v["rate"], duration(row),
            f"{cfg['group_width'] or 'auto'}/{cfg['dwell_us']}", cfg["writers_per_shard"],
            cfg["checkpoint_schedule"], f"{cfg['clean_cache_pages']}/{cfg['dirty_cache_pages']}",
            outcome_pairs(v, "offered"), accepted, outcome_pairs(v, "completed_in_window"),
            outcome_pairs(v, "completed_during_drain"), outcome_pairs(v, "queue_refused"),
            outcome_pairs(v, "scheduler_expired"), outcome_pairs(v, "worker_errors"),
            fmt(v["write"]["records_per_second"], 1), latency_pair(v),
            "/".join(fmt(v[f"{lane}_fairness_jain_completion_fraction"], 3) for lane in LANES),
            fmt(row["process_user_seconds"] + row["process_system_seconds"], 2),
            mib(row["process_peak_rss_bytes"]), load_label,
        )


def baseline_rows(baselines):
    for capture in baselines:
        arms = defaultdict(list)
        for row in capture.rows:
            arms[row["engine"]].append(row)
        for engine, rows in sorted(arms.items()):
            values = [row["result"] for row in rows]
            yield (
                capture.path.name, capture.binary[:12], engine, len(rows), duration(rows[0]),
                fmt(med(v["write"]["records_per_second"] for v in values), 1),
                fmt(med(percentile(v["read"]) for v in values), 2),
                fmt(med(percentile(v["write"]) for v in values), 2),
                fmt(sum(v["write"]["queue_refused"] for v in values)),
                mib(med(r["process_peak_rss_bytes"] for r in rows)),
            )


def sync_count(value):
    sqlite = value.get("sqlite_vfs_sync")
    return dict(zip(sqlite["columns"], sqlite["total"])) if sqlite else {}


def synchronization_rows(current):
    for capture, row, obs in current:
        if obs is None:
            continue
        sqlite = sync_count(row["result"])
        ds = obs["domains"]
        data = obs["data"].get("syncs", 0)
        segment = obs["physical_wal_syncs"]
        metadata = ds.get("manifest_file_syncs", 0)
        directories = ds.get("directory_syncs", 0)
        physical = data + segment + metadata + directories
        commits = obs["local_commit"].get("transactions", 0)
        barriers = ds["barriers"] if ds else obs["local_commit"].get("groups", 0)
        syncs_per_commit = ratio(physical, commits)
        yield (
            capture_name(capture, row), name(row), fmt(commits) if row["engine"] == "native" else "—",
            fmt(barriers) if row["engine"] == "native" else "—",
            fmt(ratio(commits, barriers), 2),
            fmt(ratio(sum((i + 1) * n for i, n in enumerate(obs["widths"])), sum(obs["widths"])), 2),
            "/".join(fmt(n) for n in (data, segment, metadata, directories)) if physical else "—",
            fmt(obs["virtual_wal_syncs"]) if ds else "—",
            fmt(physical) if row["engine"] == "native" else "—", fmt(syncs_per_commit, 3),
            fmt(sqlite.get("calls")), "/".join(fmt(sqlite.get(k)) for k in ("sync_full", "sync_normal", "data_only")),
            millis(sqlite.get("elapsed_ns")), fmt(sqlite.get("errors")),
        )


def io_rows(current):
    for capture, row, obs in current:
        if obs is None or not obs["local_commit"]:
            continue
        d, w, f, local, domains = (obs[k] for k in ("data", "local_wal", "frames", "local_commit", "domains"))
        wal_bytes = domains.get("appended_bytes", w["write_bytes"])
        payload = row["result"]["write"]["logical_payload_bytes"]
        frame_meta = local["bytes"] - f["leaf_image_bytes"] - f["internal_image_bytes"] - f["overflow_image_bytes"]
        records = obs["records"]
        yield (
            capture_name(capture, row), name(row), mib(payload), mib(d["write_bytes"]), mib(wal_bytes),
            fmt(ratio(d["write_bytes"] + wal_bytes, payload), 2),
            "/".join(mib(f[k]) for k in ("leaf_image_bytes", "internal_image_bytes", "overflow_image_bytes")),
            mib(frame_meta), mib(f["checksum_bytes"]), mib(domains.get("envelope_overhead_bytes")),
            "/".join(fmt(d[k]) for k in ("reads", "writes", "resizes")),
            fmt(domains.get("append_calls", w["writes"])),
            millis(domains.get("append_ns", local["append_ns"])),
            " / ".join(f"{key}={mib(val)}" for key, val in sorted(records.items())) or "—",
        )


def dwell_rows(current):
    for capture, row, obs in current:
        if obs is None or not obs["domains"]:
            continue
        d = obs["domains"]
        units = row["configuration"]["dwell_us"]
        yield (
            capture_name(capture, row), name(row), row["result"]["rate"], units,
            fmt(d["barriers"]), "/".join(f"{i + 1}:{n}" for i, n in enumerate(obs["widths"]) if n) or "—",
            fmt(ratio(d["dwell_ns"], sum(obs["dwell"])) / 1e3, 1) if sum(obs["dwell"]) else "—",
            "/".join(str(n) for n in obs["dwell"]),
            millis(d["queue_wait_ns"]), millis(d["framing_ns"]), millis(d["sync_ns"]),
            fmt(d["rejected_groups"]), fmt(d["failed_groups"]),
        )


def dwell_summary(current):
    candidates = []
    for capture, row, obs in current:
        if capture.suite != "dwell" or obs is None or not obs["domains"]:
            continue
        v = row["result"]
        if (v["shards"], v["rate"]) == (8, 1300):
            grouping = ratio(obs["local_commit"]["transactions"], obs["domains"]["barriers"])
            if grouping is not None:
                candidates.append((grouping, row))
    if not candidates:
        return None
    grouping, candidate = max(candidates, key=lambda entry: entry[0])
    value = candidate["result"]
    dwell = candidate["configuration"]["dwell_us"]
    qualifier = (
        "The same five-second result also met both latency targets."
        if (percentile(value["read"]) or math.inf) < 3 and (percentile(value["write"]) or math.inf) < 50
        else "The five-second result missed at least one latency target."
    )
    return (
        f"At eight shards and 1,300 requests/s, the largest observed group average was {grouping:.2f} "
        f"transactions per barrier with {name(candidate)} at {dwell} µs configured dwell. R/W p99 was "
        f"{latency_pair(value)} ms. {qualifier}"
    )


def checkpoint_rows(current):
    for capture, row, obs in current:
        if obs is None or not obs["checkpoints"]:
            continue
        c, d = obs["checkpoints"], obs["domains"]
        samples = row["result"]["phase83_observations"]
        max_retained = max(sum(g["stats"]["retained_bytes"] for g in s.get("domains", [])) for s in samples)
        latest = partial_record(row, "after_explicit_checkpoint")
        end_wal = sum(s["working_set"]["local_wal_bytes"] for s in obs["end"]["shards"])
        post_wal = (sum(s["working_set"]["local_wal_bytes"] for s in latest["shards"])
                    if latest is not None else None)
        count = c["completed"] + c["failed"]
        yield (
            capture_name(capture, row), name(row), row["configuration"]["checkpoint_schedule"],
            fmt(c["completed"]), fmt(c["failed"]), fmt(c["forced"]), fmt(c["write_refusals"]),
            fmt(c["idle_writeback_pages"]), fmt(c["pressure_writeback_pages"]),
            fmt(c["checkpoint_dirty_pages"]), fmt(c["checkpoint_pinned_pages"]), fmt(c["freelist_pages"]),
            millis(ratio(c["total_ns"], count)), millis(c["deferred_ns"]), millis(c["allocator_lock_ns"]),
            "/".join(millis(c[k]) for k in ("data_sync_ns", "metadata_sync_ns", "wal_reset_ns")),
            mib(c["wal_reclaimed_bytes"]), f"{mib(end_wal)}/{mib(post_wal)}",
            mib(max_retained) if d else "—", f"{fmt(d.get('segment_rotations'))}/{fmt(d.get('reclaimed_segments'))}",
        )


def checkpoint_control_rows(current):
    for capture, row, obs in current:
        if capture.suite != "checkpoint" or obs is None:
            continue
        v = row["result"]
        c = obs["checkpoints"]
        yield (
            capture_name(capture, row), name(row), row["configuration"]["checkpoint_schedule"],
            v["read_pct"], v["batch"], fmt(v["write"]["records_per_second"], 1),
            outcome_pairs(v, "queue_refused"), outcome_pairs(v, "worker_errors"), latency_pair(v),
            fmt(c.get("completed")), millis(ratio(c.get("total_ns"), c.get("completed"))),
            mib(obs["data"].get("write_bytes")),
        )


def memory_rows(current):
    for capture, row, obs in current:
        if obs is None:
            continue
        samples = [s for s in row["result"]["phase83_observations"] if "allocator" in s]
        phase = {s["phase"]: s for s in samples}
        measuring = [s for s in samples if s["phase"] == "measuring"]
        rss = [s["resident_bytes"] for s in row["process_samples"] if "resident_bytes" in s]
        if measuring:
            early = measuring[:max(1, len(measuring) // 4)]
            late = measuring[-max(1, len(measuring) // 4):]
        else:
            early, late = [], []

        def alloc(record, key):
            return (record.get("allocator") or {}).get(key)

        def resident(records):
            return mib(med(alloc(s, "size_in_use") for s in records))

        observed = lambda field: max(sum(s["working_set"][field] for s in p.get("shards", [])) for p in samples)
        budget = max((s["native_budget_capacity_reserved_peak"][2]
                      for s in samples if s.get("native_budget_capacity_reserved_peak")), default=None)
        yield (
            capture_name(capture, row), name(row), len(rss), mib(max(rss, default=None)),
            mib(row["process_peak_rss_bytes"]), len(measuring),
            "/".join(mib(alloc(phase.get(point, {}), "size_in_use"))
                     for point in ("before_open", "window_start", "drained", "after_explicit_checkpoint")),
            f"{resident(early)}/{resident(late)}",
            mib(max((alloc(s, "size_allocated") or 0 for s in samples), default=0)) if
            any(alloc(s, "size_allocated") is not None for s in samples) else "—",
            mib(budget),
            "/".join(fmt(observed(f)) for f in ("internal_cache_pages", "leaf_cache_pages", "overflow_cache_pages",
                                              "dirty_cache_pages", "retired_pages", "staged_pages")),
            mib(observed("staged_wal_bytes")), mib(observed("checkpoint_scratch_bytes")),
            mib(observed("local_wal_bytes")),
        )


def queue_rows(current):
    for capture, row in current:
        v = row["result"]
        backlog = v["outstanding_reads_writes_at_each_second_end"]
        quarter = max(1, len(backlog) // 4)
        pairs = ["/".join(fmt(reduce(a[i] for a in s), 1) for i in (0, 1))
                 for reduce, s in ((median, backlog[:quarter]), (median, backlog[-quarter:]), (max, backlog))]
        yield (
            capture_name(capture, row), name(row), *pairs, "/".join(map(str, backlog[-1])),
            queue_histogram(v, "wait") or "—", queue_histogram(v, "acknowledgement") or "—",
            latency_pair(v, "queue_wait"), latency_pair(v, "service"),
            fmt(v["generator_lag"].get("p99_us", 0) / 1000, 2),
            fmt(row["voluntary_context_switches"]), fmt(row["involuntary_context_switches"]),
        )


def writer_stage_rows(current):
    for capture, row, _ in current:
        if row["engine"] != "native":
            continue
        groups = Counter()
        for shard in row["result"]["scheduler_document_groups"]:
            groups.update(shard["metrics"])
        count = groups["scheduler_groups"]
        per_group = lambda stage: millis(ratio(groups[stage], count), 3)
        yield (
            capture_name(capture, row), name(row), fmt(count),
            fmt(ratio(groups["scheduler_requests"], count), 2),
            *(per_group(k) for k in ("wall_ns", "native_prepare_ns", "native_wal_append_ns",
                                      "native_wal_sync_ns", "native_data_sync_ns", "native_publish_ns")),
            fmt(groups["native_preparation_rejections"]), fmt(groups["native_ambiguous_groups"]),
        )


def matched(current, names, suites):
    by_trial = defaultdict(dict)
    for capture, row, obs in current:
        if capture.suite not in suites or name(row) not in names:
            continue
        c = row["configuration"]
        key = (
            capture.path, row["trial"], c["shards"], c["seconds"], c["rate"],
            c["writers_per_shard"], c["checkpoint_schedule"], c["clean_cache_pages"],
            c["dirty_cache_pages"], c["dwell_us"],
        )
        by_trial[key][name(row)] = (capture, row, obs)
    return [trials for trials in by_trial.values() if all(arm in trials for arm in names)]


def gate_rows(current):
    trials = defaultdict(list)
    for capture, row, _ in current:
        if capture.suite in {"headline", "qualification", "soak", "long-soak"}:
            trials[(capture.suite, capture.binary, name(row))].append(row)
    for (suite, binary, arm), rows in sorted(trials.items()):
        values = [r["result"] for r in rows]
        yield (
            suite, binary[:12], arm, len(rows), fmt(med(r["write"]["records_per_second"] for r in values), 1),
            "/".join(fmt(med(percentile(r[lane]) for r in values), 2) for lane in LANES),
            fmt(sum(r["write"]["queue_refused"] for r in values)),
            fmt(sum(misses(r) for r in values)),
            (f"{sum(offer_thresholds(row) for row in rows)}/{len(rows)}"
             if all(gate_a_fixture(row) for row in rows) else "—"),
        )


def gate_pair_rows(current):
    for baseline in ("sqlite-production", "sqlite-device", "native-independent"):
        for candidate in ("native-grouped", "native-global"):
            for pair in matched(current, (baseline, candidate), {"headline", "qualification", "soak", "rates"}):
                capture, rbase, base_obs = pair[baseline]
                _, rcandidate, candidate_obs = pair[candidate]
                base, v = rbase["result"], rcandidate["result"]
                p99_ratio = ratio(percentile(v["write"]), percentile(base["write"]))
                base_w = base["write"]["records_per_second"]
                candidate_w = v["write"]["records_per_second"]

                def per_commit(obs):
                    if not obs or not obs["local_commit"]:
                        return None
                    domain = obs["domains"]
                    calls = obs["data"]["syncs"] + obs["physical_wal_syncs"] + domain.get(
                        "manifest_file_syncs", 0) + domain.get("directory_syncs", 0)
                    return ratio(calls, obs["local_commit"]["transactions"])

                yield (
                    capture_name(capture, rbase), base["rate"], duration(rbase), baseline, candidate,
                    fmt(base_w, 1), fmt(candidate_w, 1), fmt(misses(base)), fmt(misses(v)),
                    fmt(percentile(base["write"]), 2), fmt(percentile(v["write"]), 2),
                    fmt((1 - p99_ratio) * 100 if p99_ratio is not None else None, 1),
                    fmt(per_commit(base_obs), 3), fmt(per_commit(candidate_obs), 3),
                )


def reader_rows(current):
    for capture, row in current:
        if capture.suite not in {"headline", "qualification", "checkpoint", "soak", "long-soak"}:
            continue
        samples = row["result"]["read"].get("slowest_sampled_reads_ns", [])
        if not samples:
            continue
        sample = max(samples, key=lambda s: s["end_to_end"])
        yield (
            capture_name(capture, row), name(row), sample["arrival_key"],
            *(millis(sample.get(k), 3) for k in (
                "end_to_end", "generator_lag", "harness_queue", "service", "dispatch",
                "kernel_total", "cache_lock", "io", "decode", "reply")),
            sample.get("file_reads", "—"), sample.get("checkpoint_overlap", "—"),
            sample.get("publication_overlap", "—"),
        )


def chart_points(current):
    captures = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    for capture, row in current:
        value = row["result"]
        if capture.suite == "rates" and value["shards"] == 4 and duration(row) == 60:
            captures[capture.binary][value["rate"]][name(row)].append(value)
    points = max(captures.values(), key=lambda p: sum(map(len, p.values())), default={})
    # Plot only rates where every mode has a completed observation.
    return {rate: arms for rate, arms in points.items() if all(a in arms for a in ARMS_NAMES)}


def rate_rows(points):
    for arm in ARMS_NAMES:
        zero_loss = []
        latency_qualified = []
        for rate, profiles in sorted(points.items()):
            trials = profiles[arm]
            if all(misses(trial) == 0 for trial in trials):
                zero_loss.append(rate)
                if all((percentile(trial["read"]) or math.inf) < 3
                       and (percentile(trial["write"]) or math.inf) < 50 for trial in trials):
                    latency_qualified.append((rate, med(trial["write"]["records_per_second"] for trial in trials)))
        best_rate, best_throughput = latency_qualified[-1] if latency_qualified else (None, None)
        yield arm, fmt(max(zero_loss, default=None)), fmt(best_rate), fmt(best_throughput, 1)


def refinement_rows(current):
    for capture, row in current:
        if capture.suite != "refine":
            continue
        value = row["result"]
        yield (
            value["rate"], name(row), fmt(value["write"]["records_per_second"], 1),
            latency_pair(value), outcome_pairs(value, "queue_refused"),
            outcome_pairs(value, "scheduler_expired"), outcome_pairs(value, "worker_errors"),
            outcome_pairs(value, "completed_during_drain"),
        )


def followup_rows(current):
    for capture, row in current:
        if capture.suite not in FOLLOWUP_SUITES:
            continue
        value = row["result"]
        config = row["configuration"]
        write = value["write"]
        start = partial_record(row, "window_start") or {}
        drained = partial_record(row, "drained") or {}
        slow_syncs = None
        syncs = None
        if drained.get("domains") and "commit_sync_histogram" in drained["domains"][0]["stats"]:
            before = {domain["group"]: domain["stats"] for domain in start["domains"]}
            slow_syncs = syncs = 0
            for domain in drained["domains"]:
                initial = before[domain["group"]]["commit_sync_histogram"]
                final = domain["stats"]["commit_sync_histogram"]
                cutoff = domain["commit_sync_bucket_upper_us"].index(50_000) + 1
                counts = [end - begin for begin, end in zip(initial, final, strict=True)]
                slow_syncs += sum(counts[cutoff:])
                syncs += sum(counts)
        late = write.get("completed_at_or_above_50ms")
        below_50 = write["completed"] - late if late is not None else None
        percent_below_50 = ratio(below_50, write["completed"])
        yield (
            capture_name(capture, row), name(row), config["shards"], config["seconds"],
            f"{config.get('segment_mib', 16)}/{config.get('checkpoint_mib', 16)}" if row["engine"] == "native" else "—",
            config["dwell_us"], config["dirty_cache_pages"], "yes" if config.get("background_sync") else "—",
            fmt(write["records_per_second"], 1), fmt(misses(value)),
            latency_pair(value), fmt(late), fmt(percent_below_50 * 100 if percent_below_50 is not None else None, 3),
            fmt(percentile(write, "queue_wait"), 2),
            fmt(percentile(write, "service"), 2), fmt(percentile(write, "generator_lag"), 2)
            if "generator_lag" in write else "—", f"{fmt(slow_syncs)}/{fmt(syncs)}" if syncs else "—",
            mib(row["process_peak_rss_bytes"]),
        )


def followup_memory_rows(current):
    for capture, row in current:
        if capture.suite not in FOLLOWUP_SUITES or row["engine"] != "native" or duration(row) < 300:
            continue
        start = partial_record(row, "window_start")
        if start is None:
            continue
        beginning = start["elapsed_ms"]
        span = duration(row) * 1000
        quarters = [[] for _ in range(4)]
        footprints = []
        for sample in row["process_samples"]:
            elapsed = sample["elapsed_ms"] - beginning
            if "resident_bytes" in sample and 0 <= elapsed < span:
                quarters[int(elapsed * 4 // span)].append(sample["resident_bytes"])
                if "physical_footprint_bytes" in sample:
                    footprints.append(sample["physical_footprint_bytes"])
        drained = partial_record(row, "drained") or {}
        budget = row["result"].get("native_budget_capacity_reserved_peak")
        yield (
            capture_name(capture, row), name(row), duration(row),
            "/".join(mib(med(samples)) for samples in quarters),
            mib(max((resident for samples in quarters for resident in samples), default=None)),
            mib(row["process_peak_rss_bytes"]), mib(max(footprints, default=None)), mib(budget[2]) if budget else "—",
            mib(sum(s["working_set"]["allocator_reserved_bytes"] for s in drained.get("shards", []))),
            mib(sum(d["stats"]["peak_retained_bytes"] for d in drained.get("domains", [])))
            if drained.get("domains") else "—",
        )


def capacity_chart(points):
    width, height, margin = 900, 508, 82
    colors = ("#31517a", "#62852b", "#a75700", "#974b81", "#00746b")
    rates = sorted(points)
    lower, upper = rates[0], rates[-1]
    baseline, plot = 185, 118
    top_w = max(v["write"]["records_per_second"] for a in points.values() for rows in a.values() for v in rows)
    max_write = max(1000, math.ceil(top_w / 1000) * 1000)
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="900" height="508" fill="#fbfcfe"/>',
        '<g font-family="system-ui, sans-serif" fill="#18283b">',
        '<text x="24" y="35" font-size="23" font-weight="700">Four-shard durable throughput and admission</text>',
        '<text x="24" y="58" font-size="13">60 s at each offered rate, 80% reads, 32 mutations per write</text>',
    ]

    def x(rate):
        return margin + (rate - lower) * (width - margin - 43) / max(1, upper - lower)

    def y(value, scale, panel):
        return baseline + panel * 171 - value * plot / scale

    for panel, scale, caption in ((0, max_write, "Written rows/s"), (1, 100, "Write completion %")):
        for shift in (0.0, 0.25, 0.5, 0.75, 1.0):
            tick = scale * shift
            position = y(tick, scale, panel)
            out.extend([
                f'<path d="M{margin} {position:.1f} H{width-43}" stroke="#dce3eb"/>',
                f'<text x="{margin-9}" y="{position+4:.1f}" text-anchor="end" font-size="11">{fmt(tick)}</text>',
            ])
        out.append(f'<text x="24" y="{baseline+panel*171+22}" font-size="12">{caption}</text>')
        for label, color in zip(ARMS_NAMES, colors, strict=True):
            rendered = []
            for rate in rates:
                rows = points[rate][label]
                vals = [v["write"]["records_per_second"] if panel == 0 else
                        (100.0 * v["write"]["completed_in_window"] / v["write"]["offered"]) for v in rows]
                rendered.append((x(rate), y(median(vals), scale, panel)))
            coords = " ".join(f"{a:.2f},{b:.2f}" for a, b in rendered)
            out.append(f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{coords}"/>')
            for cx, cy in rendered:
                out.append(f'<circle fill="{color}" cx="{cx:.2f}" cy="{cy:.2f}" r="3"/>')
    for rate in rates:
        out.append(f'<text x="{x(rate):.1f}" y="399" text-anchor="middle" font-size="11">{rate}</text>')
    out.append('<text x="450" y="424" text-anchor="middle" font-size="13">Offered requests/s</text>')
    for i, (label, color) in enumerate(zip(ARMS_NAMES, colors, strict=True)):
        left = 24 + i * 174
        out.extend([
            f'<circle cx="{left}" cy="457" r="4" fill="{color}"/>',
            f'<text x="{left+10}" y="461" font-size="12">{escape(label)}</text>',
        ])
    return ("\n".join(out + ["</g>", "</svg>"]) + "\n").encode()


def report(input_dir, output):
    captures = [c for path in sorted(input_dir.glob("*.jsonl")) if (c := load(path))]
    baselines = [c for c in captures if c.baseline]
    current = [(c, row) for c in captures if not c.baseline for row in c.rows]
    metrics = [(c, row, observations(row)) for c, row in current]

    def link(path, label=None):
        return f"[{label or path.name}]({quote(os.path.relpath(path, output))})"

    def coverage(c):
        status = "Complete" if len(c.rows) == c.expected else "Partial" if c.rows else "Pending"
        start = c.header.get("host", {}).get("host_load_1_5_15") or c.header.get("load_average_at_start")
        return (link(c.path), c.suite, c.binary[:12], f"{len(c.rows)} / {c.expected}", status,
                fmt(start[0] if start else None, 2), " ".join(c.issues) or "—")

    def section(title, prose, columns, rows, folded=False):
        rows = list(rows)
        if not rows:
            return []
        if folded:
            return [f"<details>\n<summary>{title}</summary>", prose, table(columns, rows), "</details>"]
        return [f"## {title}", prose, table(columns, rows)]

    doc = [
        "# Phase 8.3 runtime benchmark report",
        "This report uses completed captures. R/W denotes reads/writes. In-window throughput excludes drain. "
        "Accepted counts include requests dequeued by a worker that later returned an error. "
        "Read and write tail latencies use successful operations during the window and drain. "
        "All durations, cache settings, mode assignments, platform information and fingerprints remain in the JSONL captures.",
        "## Capture coverage",
        table(("Raw capture", "Suite", "Binary SHA-256 prefix", "Completed / planned", "Coverage", "Start load (1 min)", "Capture notes"),
              map(coverage, captures)),
    ]
    host_path = input_dir / "host.json"
    if host_path.exists():
        host = json.loads(host_path.read_text())
        cpu = host.get("cpu") or host.get("architecture")
        if cpu:
            gib = int(host["physical_ram_bytes"]) / 2**30 if host.get("physical_ram_bytes") else None
            memory = f" and {gib:g} GiB of physical RAM" if gib is not None else ""
            doc.append(
                f"Benchmark host was {cpu} with {host['logical_cpus']} logical CPUs{memory}. "
                "Paired arms alternate order across repetitions. The harness uses isolated fixture copies with uncontrolled "
                "operating-system cache state and records load before and after each case. " + link(host_path, "Host metadata")
            )
    expected_suites = FOLLOWUP_SUITES if captures and all(c.suite in FOLLOWUP_SUITES for c in captures) else SUITES
    missing = [suite for suite in expected_suites if not any(c.suite == suite and c.rows for c in captures)]
    if missing:
        doc.append("Suites awaiting completed cases include " + ", ".join(f"`{s}`" for s in missing) + ".")
    followup = list(followup_rows(current))
    if followup:
        doc.extend(section(
            "Write tail and working-set follow-up",
            "Late writes counts successful responses at or above 50 ms, including drain. At least 99% of successful "
            "writes below 50 ms places p99 below 50 ms, even when its histogram bucket extends past the threshold. "
            "The sync column counts "
            "successful shared commit barriers above 50 ms against all successful shared commit barriers. "
            "It excludes segment initialization, manifest, directory and checkpoint syncs. Peak RSS includes setup and drain.",
            ("Case", "Mode", "Shards", "Seconds", "Segment/checkpoint MiB", "Dwell µs", "Dirty pages/shard",
             "Background sync", "Rows/s", "Unsuccessful R+W",
             "p99 R/W bucket upper ms", "Late writes", "W below 50 ms %", "W queue p99 ms", "W service p99 ms", "W generator p99 ms",
             "Physical commit syncs >50 ms / all", "Peak RSS MiB"), followup))
        doc.extend(section(
            "Sustained memory and retained WAL",
            "RSS quarter medians and sampled peak use child process samples inside the timed window. Whole-child peak "
            "RSS includes setup and result serialization. macOS physical footprint is sampled separately through libc. "
            "The allocator column estimates reserved high-water capacity. "
            "The peak retained WAL column sums individual durability domain peaks.",
            ("Case", "Mode", "Seconds", "Four RSS quarter medians MiB", "Sampled window peak RSS MiB", "Whole-child peak RSS MiB",
             "Sampled physical footprint MiB", "Peak native reservation MiB", "Allocator reservation at drain MiB", "Peak retained WAL MiB"),
            followup_memory_rows(current)))
    doc.extend(section(
        "Phase 8.2 same-host replay",
        "These trials run the archived Phase 8.2 executable. The replay uses paired 20-second runs and a different "
        "binary from Phase 8.3. Treat observed host load and the per-run captures as part of each comparison.",
        ("Capture", "Executable", "Engine", "Trials", "Seconds", "Median write rows/s", "Median read p99 ms",
         "Median write p99 ms", "Total write queue refusals", "Median peak RSS MiB"),
        baseline_rows(baselines)))
    points = chart_points(current)
    if points:
        filename = output / "capacity.svg"
        replace_output(filename, capacity_chart(points))
        doc.extend([
            "## Four-shard capacity",
            f"![Completed writes by offered rate]({filename.name})",
            "Each point is a completed 60-second observation or the median of available repeats for the same mode and executable. "
            "The figure shows rates with a completed observation for each of the five arms. "
            "The per-run table preserves received and acknowledged counts.",
            "The latency-qualified column also requires read p99 below 3 ms, write p99 below 50 ms, and zero "
            "unsuccessful requests in every captured trial at that rate. The table describes the tested 60-second "
            "points. Longer runs determine whether the observed throughput persists.",
            table(("Mode", "Highest measured zero-loss req/s", "Highest latency-qualified req/s",
                   "Latency-qualified written rows/s"), rate_rows(points)),
        ])
    refinements = list(refinement_rows(current))
    if refinements:
        doc.extend(section(
            "Native rate refinement",
            "Additional four-shard 60-second observations measure the write tail and acceptance between the main rate points.",
            ("Offered req/s", "Mode", "In-window W rows/s", "p99 R/W ms", "Queue refusals R/W",
             "Expired R/W", "Worker errors R/W", "Drain R/W"), refinements))
    doc.extend(section(
        "Local qualification indicators",
        "For the four-shard, 1,300 requests/s fixture, the last column counts windows with at least "
        "8,320 written rows/s, zero write refusals, zero expired or "
        "failed requests, read p99 below 3 ms and write p99 below 50 ms. Backlog, checkpoints, memory stability and "
        "repeatability require separate evidence before declaring Gate A. "
        "Gates B and C use matched device-sync and independent-WAL pairs below. Gate D considers the sampled working set "
        "and longer RSS observations. Gate E requires recovery, hardware and cross-platform qualification and explicit approval.",
        ("Suite", "Executable", "Mode", "Observed runs", "Median W rows/s", "Median p99 R/W ms", "W queue refusals",
         "Unsuccessful R+W", "Windows meeting strict numeric thresholds"), gate_rows(metrics)))
    native_gate_a = [
        row for capture, row in current
        if capture.suite in {"headline", "qualification", "soak"}
        and row["engine"] == "native" and gate_a_fixture(row)
    ]
    if native_gate_a:
        matching = sum(offer_thresholds(row) for row in native_gate_a)
        doc.append(
            f"{matching} of {len(native_gate_a)} completed native windows on the Gate A fixture met "
            "all listed numerical thresholds. SQLite remains the production backend."
        )
    doc.extend(section(
        "Matched controls",
        "Rows share a capture and trial. A positive write p99 reduction compares the candidate with the control. "
        "Interpret the result with throughput and unsuccessful request counts. The SQLite device arm and native both "
        "request the Apple device barrier on data or WAL when the corresponding file sync takes that branch. "
        "The dispatch probe covers the library calls on this host. Hardware cache guarantees and filesystem "
        "ordering require separate qualification. Native syncs per transaction count physical data, WAL, manifest and directory calls.",
        ("Case", "Req/s", "Seconds", "Control", "Candidate", "Control W rows/s", "Candidate W rows/s",
         "Control unsuccessful", "Candidate unsuccessful", "Control W p99 ms", "Candidate W p99 ms",
         "W p99 reduction %", "Control native sync/txn", "Candidate native sync/txn"), gate_pair_rows(metrics), True))
    doc.extend(section(
        "Per-run outcomes by lane",
        "Peak RSS and CPU time include setup and cleanup. One-minute load was sampled before starting each child. "
        "A † marks load at or above the host's logical CPU count. All completed observations are preserved. "
        "Case labels show the capture name, repeat and one-based matrix position. Writers per shard are harness "
        "submitters. Queue refusals are failed harness enqueues. Worker error counts include rejections from the embedded API.",
        ("Case", "Mode", "Shards", "Req/s", "Seconds", "Width/dwell µs", "Writers/shard", "Checkpoint schedule",
         "Clean/dirty page cap", "Offered R/W",
         "Accepted R/W", "In-window R/W", "Drain R/W", "Queue refusals R/W", "Expired R/W", "Worker errors R/W",
         "W rows/s", "p99 R/W ms", "Jain fairness R/W", "CPU s", "Peak RSS MiB", "Start load"), main_rows(current), True))
    doc.extend(section(
        "Physical synchronization",
        "Physical native calls are data files, WAL or shared segment files, manifests and directories. "
        "Shared shard-local WAL VFS syncs represent virtual submissions and can share one physical barrier. "
        "The native and SQLite call columns are disjoint. SQLite xSync measurements include any catalog work in the process. "
        "FULL, NORMAL and DATAONLY are VFS flags. The SQL synchronous PRAGMA is a separate setting.",
        ("Case", "Mode", "Native txn", "Commit barriers", "Txn/barrier", "Shards/shared barrier",
         "Physical data/WAL/manifest/dir", "Virtual shard WAL calls", "Physical native total",
         "Native physical calls/txn", "SQLite xSync", "SQLite FULL/NORMAL/DATAONLY", "SQLite sync ms", "SQLite errors"),
        synchronization_rows(metrics), True))
    doc.extend(section(
        "Native append and write amplification",
        "The numerator measures data-file write bytes and WAL record append bytes over the window and drain. "
        "Shared envelope sizes are included in physical record appends. Separate segment initialization and manifest writes "
        "fall outside this byte estimate. The denominator is the harness logical payload of completed writes. "
        "Document counters report persisted value bytes by record role on the available builds. A zero secondary-index "
        "counter in the basic fixture reflects its collection definitions. WAL byte categories describe the physical "
        "page format. WAL checksum bytes are already included in the frame metadata column.",
        ("Case", "Mode", "Harness payload MiB", "Data file MiB", "WAL append MiB", "Write amplification",
         "Leaf/internal/overflow image MiB", "Frame metadata MiB", "Checksum MiB", "Shared envelopes MiB",
         "Data reads/writes/resizes", "WAL append calls", "WAL append ms", "Document record MiB"),
        io_rows(metrics), True))
    doc.extend(section(
        "Shared grouping and dwell",
        "A domain can coalesce independent per-shard submissions into one physical WAL sync. Group widths count successful "
        "barriers. Measured dwell bucket upper bounds in µs are 0, 25, 50, 100, 250, 500, 1,000 and 2,000, then overflow. "
        "Dwell and queue metrics record attempts, including rejected groups. Time summed across domains and submissions can exceed wall time.",
        ("Case", "Mode", "Req/s", "Configured dwell µs", "Barriers", "Observed width:barriers",
         "Mean dwell µs", "Dwell buckets", "Queue ms", "Framing ms", "Sync ms", "Rejected", "Failed"),
        dwell_rows(metrics), True))
    if summary := dwell_summary(metrics):
        doc.append(summary)
    doc.extend(section(
        "Checkpoint stress and reader controls",
        "Schedule 0 uses immediate checkpoint thresholds. Schedule 1 uses staggered soft thresholds, bounded idle "
        "writeback and foreground deferral. Overflow writes use a smaller batch, and the read-only shared-WAL "
        "control changes the offered mix. The separate case labels identify each request shape.",
        ("Case", "Mode", "Schedule", "Read %", "Batch", "W rows/s", "Refusals R/W", "Errors R/W",
         "p99 R/W ms", "Completed checkpoints", "Mean checkpoint ms", "Data write MiB"),
        checkpoint_control_rows(metrics)))
    doc.extend(section(
        "Checkpoint work and segment retention",
        "The sync totals describe individual data, metadata and WAL reset stages. Idle writeback emits unsynchronized "
        "data writes and leaves WAL retention intact. For grouped and global durability, local WAL bytes can be covered "
        "by a shard checkpoint while physical segments remain retained until peer frontiers advance. "
        "The shared retained column is the maximum sampled aggregate over the process phase observations.",
        ("Case", "Mode", "Schedule", "Completed", "Failed", "Forced", "WAL pressure refusals", "Idle pages",
         "Pressure pages", "Final dirty pages", "Pinned IDs", "Freelist pages", "Checkpoint mean ms",
         "Cumulative deferral ms", "Allocator lock ms", "Sync ms data/meta/reset", "Covered local WAL MiB",
         "Local WAL at drain/after checkpoint MiB", "Sampled peak shared retained MiB", "Rotated/reclaimed segments"),
        checkpoint_rows(metrics), True))
    doc.extend(section(
        "Runtime memory",
        "RSS is reported by the operating system. Malloc zone live bytes and zone-allocated bytes measure different allocator "
        "states and can be smaller or larger than sampled resident pages. Native budget peaks are reservation bounds. "
        "Cache pages, retired page IDs, staged WAL bytes and checkpoint buffers can overlap. "
        "Process RSS samples use the parent clock. Stage samples use the child clock and report their own phase tags. "
        "The stage sheet has no OS page-cache measurement. Compare allocator growth, outstanding work and WAL retention "
        "over longer captures before attributing residual RSS to a component.",
        ("Case", "Mode", "RSS samples", "Sampled peak RSS MiB", "Process peak RSS MiB", "Measuring samples",
         "Allocator live MiB startup/window/drain/checkpoint", "Allocator live first/last quarter MiB",
         "Peak sampled allocator capacity MiB", "Native peak reservation MiB",
         "Peak sampled pages internal/leaf/overflow/dirty/retired/staged",
         "Peak staged WAL MiB", "Peak checkpoint scratch MiB", "Peak local WAL MiB"),
        memory_rows(metrics), True))
    doc.extend(section(
        "Shard writer stages",
        "Preparation, append, sync and publication report cumulative writer measurements divided by scheduler groups. "
        "Shared WAL waits observed by individual shard workers can overlap and differ from the domain's actual physical sync time. "
        "Wall time includes the remaining runtime and storage work. These stage means describe a different interval from "
        "offered-to-completion percentiles.",
        ("Case", "Mode", "Scheduler groups", "Requests/group", "Wall ms/group", "Prepare ms/group",
         "Append ms/group", "Sync ms/group", "Data sync ms/group", "Publish ms/group", "Preparation rejections",
         "Ambiguous groups"), writer_stage_rows(metrics), True))
    doc.extend(section(
        "Waiting and outstanding requests",
        "First and last quarter values are medians of end-of-second queued and executing requests. "
        "Harness queue and service p99 cover reads and writes. Writer p50/p95/p99 wait and acknowledgement use runtime "
        "histogram bounds after excluding setup. Differences between early and late backlog can coexist with temporary spikes.",
        ("Case", "Mode", "First-quarter backlog R/W", "Last-quarter R/W", "Max backlog R/W",
         "End-window R/W", "Runtime writer wait p50/95/99 ms", "Ack p50/95/99 ms", "Harness queue p99 R/W ms",
         "Service p99 R/W ms", "Generator lag p99 ms", "Voluntary switches", "Involuntary switches"),
        queue_rows(current), True))
    doc.extend(section(
        "Correlated slow-read examples",
        "Each table row is one sampled read. Generator lag, harness queue and service are sequential. "
        "Dispatch, kernel lookups, I/O and decoding are nested diagnostics. Population p99 values are in the per-run outcome table.",
        ("Case", "Mode", "Arrival #", "End-to-end ms", "Generator ms", "Queue ms", "Service ms",
         "Dispatch ms", "Kernel ms", "Cache lock ms", "File I/O ms", "Decode ms", "Reply ms",
         "File reads", "Checkpoint overlap", "Publication overlap"),
        reader_rows(current), True))
    artifacts = [p for p in (input_dir / "darwin-sync-probe.jsonl", input_dir / "checkpoint-verification.txt",
                             input_dir / "runtime-source.patch.gz", input_dir / "component-profile-source.json",
                             input_dir / "wal-delta/README.md",
                             input_dir / "VOICE_MODEL_INTERFERENCE.md", input_dir / "verification")
                 if p.exists()]
    if artifacts:
        doc.append("Separate measurements and tests are available in " + " · ".join(link(path) for path in artifacts) + ".")
    doc.append("Regenerate the report with `python3 scripts/report_phase83.py` from the repository root.")
    replace_output(output / "report.md", ("\n\n".join(line.rstrip() for line in doc) + "\n").encode())


def main():
    default = Path(__file__).resolve().parents[1] / "docs/benchmarks/phase8-3-native"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=default)
    parser.add_argument("--output", type=Path, help="Directory for the report and chart, defaulting to the input")
    args = parser.parse_args()
    output = (args.output or args.input).resolve()
    output.mkdir(parents=True, exist_ok=True)
    report(args.input.resolve(), output)


if __name__ == "__main__":
    main()
