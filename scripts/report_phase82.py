#!/usr/bin/env python3
"""Render the Phase 8.2 runtime measurements without starting any benchmark."""
import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
from statistics import median
from tempfile import NamedTemporaryFile
from urllib.parse import quote
import xml.etree.ElementTree as ET


SHARDS = (1, 2, 4, 8, 16, 32)
SUITES = {
    "exact", "rates", "sustained-rates", "refine", "sustained", "qualification",
    "soak", "barrier-control", "shards", "fixed-total", "fixed-shard", "read-only",
    "reader-phases", "followup", "audited-runtime", "audited-sustained", "best-shard",
}
BOTH = {"native", "sqlite"}


@dataclass
class Capture:
    path: Path
    meta: dict
    rows: list
    issues: list

    @property
    def suite(self):
        return self.meta["suite"]

    @property
    def binary(self):
        return self.meta["binary_sha256"]

def coverage_status(capture):
    # Use the benchmark driver's own matrix. Counting rows alone could mistake
    # a repeated arm or a missing SQLite control for a completed comparison.
    from benchmark_phase82 import cases
    trials = max((row["trial"] for row in capture.rows), default=1)
    expected_trials = max(int(capture.meta.get("repeats", 1)), trials,
                          5 if capture.suite == "qualification" else 1)
    if capture.suite in {"fixed-total","fixed-shard"}:
        expected = {(n,32 if capture.suite == "fixed-total" else 2*n) for n in SHARDS}
        actual = {(row["trial"],(row["shards"],row["clients"])) for row in capture.rows}
        fixture_ok = all(row["command"] == ["phase72", "native-concurrency", str(row["shards"]),
                                            str(row["clients"]), "3", "80", "1", "16", "4"] for row in capture.rows)
    else:
        expected = set(cases(capture.suite))
        actual = {(row["trial"],(row["path"],row["engine"],row["result"]["shards"],
                                  int(row["result"]["seconds"]),row["result"]["rate"])) for row in capture.rows}
        fixture_ok = True
        for row in capture.rows:
            v = row["result"]
            read_pct = 100 if capture.suite == "read-only" else 80
            batch = 4 if row["path"] == "runtime-overflow" else 32
            if (v["read_pct"], v["batch"], v["seed"], v["pattern"], v["partitions_per_shard"], v["tenants_per_shard"]) != (read_pct, batch, 7204, "uniform", 8, 4):
                fixture_ok = False
                break
    wanted = {(trial, arm) for trial in range(1, expected_trials+1) for arm in expected}
    status = "Complete" if actual == wanted and len(actual) == len(capture.rows) and fixture_ok and not capture.issues else "Partial"
    return f"{len(actual & wanted)} / {len(wanted)}", status


def load(path):
    # A running line-buffered writer can have a partially visible final JSON object.
    lines = path.read_bytes().splitlines(keepends=True)
    if not lines or not lines[0].endswith(b"\n"):
        return None
    meta = json.loads(lines[0])
    if meta.get("suite") not in SUITES or meta.get("type") != "environment":
        return None
    capture = Capture(path, meta, [], [])
    seen = set()
    for n, line in enumerate(lines[1:], 2):
        if not line.strip():
            continue
        if not line.endswith(b"\n"):
            capture.issues.append(f"Line {n} is still being written.")
            break
        row = json.loads(line)
        sig = (tuple(row["command"]), row["trial"])
        if sig in seen:
            raise ValueError(f"{path}:{n}: duplicate trial and command")
        seen.add(sig)
        if row["type"] == "mixed":
            for lane in ("read", "write"):
                v = row["result"][lane]
                if v["completed_in_window"] + v["completed_during_drain"] != v["completed"]:
                    raise ValueError(f"{path}:{n}: invalid completion totals for {lane}")
                if v["completed"] + v["queue_refused"] + v["scheduler_expired"] + v["worker_errors"] != v["offered"]:
                    raise ValueError(f"{path}:{n}: unaccounted offered requests for {lane}")
                per_second = v.get("completions_by_second")
                if per_second is not None and sum(per_second.values()) != v["completed_in_window"]:
                    raise ValueError(f"{path}:{n}: inconsistent in-window {lane} completions")
                backlog = row["result"].get("outstanding_reads_writes_at_each_second_end")
                if backlog and not v["worker_errors"] and backlog[-1][int(lane == "write")] != v["completed_during_drain"]:
                    raise ValueError(f"{path}:{n}: end-of-window {lane} backlog differs from drain")
                for sample in v.get("slowest_sampled_reads_ns", []):
                    sequential = sum(sample[k] for k in ("generator_lag", "harness_queue", "service"))
                    if abs(sequential - sample["end_to_end"]) > 2:
                        raise ValueError(f"{path}:{n}: inconsistent correlated read intervals")
        elif row["type"] != "phase72_concurrency":
            raise ValueError(f"{path}:{n}: unknown result type {row['type']}")
        capture.rows.append(row)
    return capture


def fmt(value, digits=0):
    if value is None or not math.isfinite(value):
        return "—"
    return f"{value:,.{digits}f}"


def pair(result, key):
    return "/".join(fmt(result[lane][key]) for lane in ("read", "write"))


def percentile(op, field="scheduled_to_completion", key="p99_us"):
    value = op.get(field, {}).get(key)
    return None if not op["completed"] or value is None else value / 1000


def system(row):
    cpu = None if row.get("cpu_user_seconds") is None else row["cpu_user_seconds"] + row["cpu_system_seconds"]
    rss = row.get("process_peak_rss_bytes")
    return fmt(cpu, 1), fmt(None if rss is None else rss / 2**20, 1)


def table(headers, rows):
    rows = list(rows)
    if not rows:
        return "No captured observations meet the requirements for this table.\n"
    return "\n".join(["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|",
                      *["| " + " | ".join(str(x) for x in row) + " |" for row in rows]]) + "\n"


def totals(row):
    groups = row.get("result", {}).get("scheduler_document_groups", [])
    counters = Counter()
    for shard in groups:
        counters.update(shard["metrics"])
    return counters


def ratio(numerator, denominator):
    return fmt(numerator / denominator, 2) if denominator else "—"


def paired(capture):
    trials = defaultdict(dict)
    for row in capture.rows:
        if row["type"] != "mixed":
            continue
        r = row["result"]
        config = (row["trial"], row["path"], r["seconds"], r["rate"], r["shards"], r["batch"],
                  r["read_pct"], r["seed"], r["pattern"], r["tenants_per_shard"], r["partitions_per_shard"],
                  r.get("runtime", {}).get("write_submitters_per_shard"))
        trials[config][row["engine"]] = row
    return {key: engines for key, engines in trials.items() if engines.keys() == BOTH}


def rate_points(captures):
    # Each point first needs both engines from one file and repetition. Compare
    # points only under a single binary, fixture definition and cache condition.
    campaigns = defaultdict(lambda: defaultdict(list))
    for capture in captures:
        if capture.suite not in {"rates", "sustained-rates", "refine", "sustained", "audited-runtime"}:
            continue
        for key, rows in paired(capture).items():
            _, path, seconds, rate, shards, batch, read_pct, seed, pattern, tenants, partitions, submitters = key
            if path != "runtime-concurrent" or shards != 4 or seconds not in {3, 60}:
                continue
            host = tuple(capture.meta.get(field) for field in ("model", "cpu", "logical_cpus", "ram_bytes", "os"))
            campaign = (seconds, capture.binary, capture.meta.get("fixture_cache"), batch, read_pct, seed, pattern,
                        tenants, partitions, submitters, host)
            campaigns[campaign][rate].append((capture.path.name, rows))
    choices = [(key, rates) for key, rates in campaigns.items() if len(rates) >= 2]
    if not choices:
        return None, {}
    return max(choices, key=lambda group: (group[0][0], len(group[1]), sorted(group[1])))


def capacity_figure(campaign, points):
    # Standalone vector chart. Report generation and viewing require no plotting
    # package, browser script, network access or third-party font.
    root = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", viewBox="0 0 900 540",
                      role="img", attrib={"aria-labelledby": "chart-title chart-desc"})
    ET.SubElement(root, "title", id="chart-title").text = "Four-shard runtime capacity"
    ET.SubElement(root, "desc", id="chart-desc").text = "Matched in-window native and SQLite write throughput and write completion fraction by offered request rate."
    ET.SubElement(root, "rect", width="900", height="540", fill="white")
    def label(x, y, content, size=14, anchor="start", weight="normal"):
        ET.SubElement(root, "text", x=str(x), y=str(y), fill="#1c2834", attrib={
            "font-size": str(size), "font-family": "system-ui,sans-serif", "text-anchor": anchor, "font-weight": weight
        }).text = str(content)
    def line(x1, y1, x2, y2, color, width=1, dashed=False):
        attrs = {"stroke-dasharray": "6 4"} if dashed else {}
        ET.SubElement(root, "line", x1=str(x1), y1=str(y1), x2=str(x2), y2=str(y2),
                      stroke=color, attrib={"stroke-width": str(width), **attrs})
    label(76, 29, "Four-shard runtime capacity", 21, weight="bold")
    colors = {"native": "#036d77", "sqlite": "#9a4125"}
    if campaign:
        seconds, binary, _, batch, share, *_ = campaign
        label(76, 52, f"{seconds:g}-second windows • {share}% reads • {batch} mutations per write • executable {binary[:10]}")
        rates = sorted(points)
        x = lambda rate: 80 + (rate - rates[0]) * 755 / (rates[-1] - rates[0])
        for index, engine in enumerate(("native", "sqlite")):
            left = 652 + 100 * index
            line(left, 22, left + 21, 22, colors[engine], 3, engine == "sqlite")
            label(left + 27, 27, "Native" if engine == "native" else "SQLite")
        for panel, (top, height, caption) in enumerate([(94, 154, "Written rows per second"), (315, 145, "Offered writes completed in-window (%)")]):
            label(76, top - 13, caption, weight="bold")
            theoretical = rates[-1] * (100 - share) * batch / 100
            step = max(1000, math.ceil(theoretical / 4 / 1000) * 1000) if panel == 0 else 25
            maximum = step * 4
            y = lambda value: top + height * (1 - value / maximum)
            for tick in range(5):
                v = tick * step
                line(80, y(v), 835, y(v), "#d6dee2")
                label(71, y(v) + 4, f"{v:,.0f}", 12, "end")
            if panel == 0:
                scale = (100 - share) * batch / 100
                line(x(rates[0]), y(rates[0] * scale), x(rates[-1]), y(rates[-1] * scale), "#77848b", 1, True)
            for engine, color in colors.items():
                values = []
                for rate in rates:
                    ops = [run[engine]["result"]["write"] for _, run in points[rate]]
                    value = median(v["records_per_second"] if panel == 0 else 100 * v["completed_in_window"] / v["offered"] for v in ops)
                    values.append((x(rate), y(value)))
                for a, b in zip(values, values[1:]):
                    line(*a, *b, color, 2.4, engine == "sqlite")
                for px, py in values:
                    if engine == "native":
                        ET.SubElement(root, "circle", cx=str(px), cy=str(py), r="4", fill=color)
                    else:
                        ET.SubElement(root, "rect", x=str(px-3), y=str(py-3), width="6", height="6", fill=color)
        last_x = -100
        for rate in rates:
            px = x(rate)
            if px - last_x >= 41 or rate == rates[-1]:
                label(px, 483, str(int(rate)), 12, "middle")
                last_x = px
        label(457, 507, "Offered read and write requests per second", 15, "middle")
        label(76, 531, "Gray dashed line shows offered writes × batch size. Lines connect measured operating points.", 12)
    else:
        label(76, 110, "A curve requires at least two matched rates on one executable.")
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def rate_summary(points):
    """Describe discrete observations without interpolating a saturation threshold."""
    for engine in ("native", "sqlite"):
        clean_rates, loss_rates, target_rates = [], [], []
        for rate, trials in sorted(points.items()):
            runs = [engines[engine]["result"] for _, engines in trials]
            loss = any(lane[k] for v in runs for lane in (v["read"], v["write"])
                       for k in ("queue_refused", "scheduler_expired", "worker_errors"))
            if loss:
                loss_rates.append(rate)
                continue
            clean_rates.append(rate)
            if all(v["read"]["completed"] and v["write"]["completed"] and
                   percentile(v["read"]) < 3 and percentile(v["write"]) < 50 for v in runs):
                target_rates.append(rate)
        yield (engine, max(clean_rates, default="—"), min(loss_rates, default="—"),
               max(target_rates, default="—"))


def outcome_row(capture, row):
    r = row["result"]
    return (capture.path.stem, row["trial"], f'{row["engine"]} · {row["path"]}', r["shards"], fmt(r["seconds"]), r["rate"],
            pair(r, "offered"), pair(r, "completed_in_window"), pair(r, "completed_during_drain"),
            pair(r, "queue_refused"), pair(r, "scheduler_expired"), pair(r, "worker_errors"),
            fmt(r["write"]["records_per_second"], 1),
            "/".join(fmt(percentile(r[l]), 2) for l in ("read", "write")), *system(row))


OUTCOMES = ("Capture", "Trial", "Engine · path", "Shards", "s", "Req/s", "Offered R/W", "Window R/W", "Drain R/W",
            "Refused R/W", "Expired R/W", "Errors R/W", "W rows/s", "E2E p99 R/W ms", "CPU s", "RSS MiB")


def concurrency_rows(captures):
    for c in captures:
        for row in c.rows:
            if row["type"] != "phase72_concurrency":
                continue
            groups = Counter()
            for shard in row["groups_and_barriers_including_drain"]:
                groups.update(shard)
            yield (c.suite, c.path.stem, row["shards"], row["clients"], fmt(row["read_qps"], 1), fmt(row["write_rows_per_second"], 1),
                   f'{row["read"]["samples"]}/{row["write"]["samples"]}', f'{row["read_refused"]}/{row["write_refused"]}',
                   sum(row["errors"].values()), "/".join(fmt(row[l]["p99_us"] / 1000, 2) if row[l]["p99_us"] is not None else "—" for l in ("read","write")),
                   ratio(groups["transactions"], groups["barriers"]), *system(row))


def grouping_row(c, row):
    result, g = row["result"], totals(row)
    if not g:
        return None
    io = result.get("native_vfs_per_shard")
    syncs = None if not io or row["engine"] != "native" else sum(d[io["columns"].index("wal_syncs")] + d[io["columns"].index("data_syncs")] for d in io["deltas"])
    write = result["write"]
    return (c.path.stem, row["trial"], row["engine"], result["shards"], result["rate"], int(result["seconds"]),
            fmt(g["scheduler_groups"]), fmt(g["scheduler_requests"]),
            ratio(g["scheduler_requests"], g["scheduler_groups"]), fmt(g["native_transactions"]) if row["engine"]=="native" else "—",
            fmt(g["native_barriers"]) if row["engine"]=="native" else "—", ratio(g["native_transactions"], g["native_barriers"]), fmt(syncs),
            "/".join(fmt(percentile(write, "queue_wait", q), 2) for q in ("p50_us", "p95_us", "p99_us")),
            "/".join(fmt(percentile(write, "service", q), 2) for q in ("p50_us", "p95_us", "p99_us")),
            "/".join(fmt(result.get(f"{lane}_fairness_jain_completion_fraction"), 4) for lane in ("read", "write")))


def shard_choice(capture):
    if capture.suite != "shards" or coverage_status(capture)[1] != "Complete":
        return []
    choices = []
    for trial in sorted({r["trial"] for r in capture.rows}):
        candidates = []
        for row in capture.rows:
            if row["trial"] != trial:
                continue
            result = row["result"]
            read, write = result["read"], result["write"]
            misses = sum(lane[key] for lane in (read, write) for key in ("queue_refused", "scheduler_expired", "worker_errors"))
            p_read, p_write = percentile(read), percentile(write)
            if p_read is None or p_write is None:
                continue
            # Weight both user-specified latency objectives. Failing writes early
            # may decrease latency, so compare unsuccessful arrivals first.
            rank = (misses, max(p_read / 3, p_write / 50), -write["records_per_second"])
            candidates.append((rank, result["shards"], row))
        if candidates:
            rank, shards, row = min(candidates, key=lambda c: (c[0], c[1]))
            result = row["result"]
            choices.append((capture.path.stem, trial, shards, result["rate"], int(result["seconds"]),
                            rank[0], fmt(percentile(result["read"]), 2), fmt(percentile(result["write"]), 2),
                            fmt(result["write"]["records_per_second"], 1), pair(result, "completed_during_drain"),
                            *system(row)))
    return choices


def stage_rows(captures):
    # Attribute elapsed counters to actual scheduler groups. Missing counters in
    # a historical binary must remain distinct from a measured zero.
    stages = ("wall_ns", "native_prepare_ns", "native_wal_append_ns", "native_wal_sync_ns",
              "native_publish_ns", "native_data_sync_ns")
    for capture in captures:
        if capture.suite not in {"exact", "shards", "barrier-control", "sustained", "soak", "audited-runtime", "audited-sustained", "best-shard"}:
            continue
        for row in capture.rows:
            if row["engine"] != "native":
                continue
            counters = totals(row)
            groups = counters["scheduler_groups"]
            if not groups:
                continue
            v = row["result"]
            mean_ms = [fmt(counters[k] / groups / 1e6, 3) if k in counters else "—" for k in stages]
            admitted = v.get("aggregate_runtime_admission_metrics_including_seed", [])
            maxima = [shard["wait"]["max_us"] / 1000 for _, shard in admitted if shard.get("wait", {}).get("samples")]
            yield (capture.path.stem, row["trial"], v["shards"], int(v["seconds"]), groups, *mean_ms,
                   fmt(max(maxima), 2) if maxima else "—")


def queue_histogram(result, field):
    before = result.get("runtime_queue_metrics_at_window_start")
    if before is None:
        return None
    before = dict(before)
    sizes = [10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 50000, 250000, 1000000]
    counts = [0] * (len(sizes) + 1)
    after = dict(result["aggregate_runtime_admission_metrics_including_seed"])
    if after.keys() != before.keys():
        raise ValueError("runtime queue counters cover different shards at window start and drain")
    for shard, metrics in after.items():
        end, start = metrics[field], before[shard][field]
        if len(end["counts"]) != len(counts) or len(start["counts"]) != len(counts):
            raise ValueError("unexpected runtime queue histogram bins")
        delta = [current - prior for current, prior in zip(end["counts"], start["counts"])]
        if min(delta) < 0 or sum(delta) != end["samples"] - start["samples"]:
            raise ValueError("runtime queue histogram samples did not reconcile")
        counts = [n + d for n, d in zip(counts, delta)]
    samples = sum(counts)
    if not samples:
        return None
    upper = []
    for pct in (50, 95, 99):
        rank = (samples * pct + 99) // 100
        running = 0
        for index, count in enumerate(counts):
            running += count
            if running >= rank:
                upper.append(fmt(sizes[index] / 1000, 3) if index < len(sizes) else ">1,000")
                break
    return "/".join(upper)


def interval_rows(captures):
    for capture in captures:
        if capture.suite not in {"exact", "qualification", "sustained-rates", "refine", "sustained", "soak", "barrier-control", "audited-runtime", "audited-sustained", "best-shard"}:
            continue
        for row in capture.rows:
            result = row["result"]
            backlog = result.get("outstanding_reads_writes_at_each_second_end")
            if not backlog:
                continue
            if len(backlog) != math.ceil(result["seconds"]) or any(len(b) != 2 or min(b) < 0 for b in backlog):
                raise ValueError(f"invalid outstanding request series in {capture.path}")
            quarter = max(1, len(backlog) // 4)
            def rw(values, summarizer):
                return "/".join(fmt(summarizer(b[lane] for b in values), 1) for lane in (0, 1))
            yield (capture.path.stem, row["trial"], row["engine"], result["rate"], int(result["seconds"]),
                   rw(backlog[:quarter], median), rw(backlog[-quarter:], median), rw(backlog, max),
                   "/".join(str(n) for n in backlog[-1]), queue_histogram(result, "wait") or "—",
                   queue_histogram(result, "acknowledgement") or "—")


def sync_rows(captures):
    for capture in captures:
        for row in capture.rows:
            v = row.get("result", {})
            sqlite = v.get("sqlite_vfs_sync")
            if not sqlite:
                continue
            columns = sqlite["columns"]
            classes = dict(zip(sqlite["classes"], sqlite["deltas"]))
            # Reconcile file classes and all six measures, including elapsed
            # time. Native shards can also use a SQLite catalog in this process.
            if len(classes) != len(sqlite["deltas"]) or any(
                sum(values[i] for values in classes.values()) != total for i, total in enumerate(sqlite["total"])
            ):
                raise ValueError(f"SQLite VFS classes do not reconcile in {capture.path}")
            sums = dict(zip(columns, sqlite["total"]))
            sqlite_calls = sums["calls"]
            native = v.get("native_vfs_per_shard")
            native_counts = None
            if native and native.get("deltas"):
                native_counts = [sum(d[native["columns"].index(k)] for d in native["deltas"]) for k in ("data_syncs", "wal_syncs")]
            combined = sqlite_calls + sum(native_counts or []) if row["engine"] == "sqlite" or native_counts else None
            by_file = "/".join(fmt(classes[name][columns.index("calls")]) for name in ("database", "wal", "rollback_journal", "other"))
            yield (capture.path.stem, row["trial"], row["path"], row["engine"], v["shards"], v["rate"], int(v["seconds"]),
                   by_file, fmt(sqlite_calls), "/".join(fmt(sums[k]) for k in ("sync_full", "sync_normal", "data_only")),
                   fmt(sums["errors"]), fmt(sums["elapsed_ns"] / 1e9, 3),
                   "/".join(fmt(n) for n in native_counts) if native_counts else "—", fmt(combined))


def repetition_table(captures):
    output = []
    for c in captures:
        if c.suite != "qualification":
            continue
        pairs = list(paired(c).values())
        if not pairs:
            continue
        for e in ("sqlite", "native"):
            values = [pair[e]["result"] for pair in pairs]
            spread = lambda vals: " / ".join(fmt(n, 2) for n in (min(vals), median(vals), max(vals)))
            output.append((c.path.stem, e, len(pairs), spread([v["write"]["records_per_second"] for v in values]),
                           spread([percentile(v["read"]) for v in values if v["read"]["completed"]]) if all(v["read"]["completed"] for v in values) else "—",
                           spread([percentile(v["write"]) for v in values if v["write"]["completed"]]) if all(v["write"]["completed"] for v in values) else "—",
                           sum(v["write"]["records_per_second"] >= 8320 for v in values),
                           sum(v["read"]["completed"] and percentile(v["read"]) < 3 for v in values),
                           sum(v["write"]["completed"] and percentile(v["write"]) < 50 for v in values),
                           sum(v["write"]["queue_refused"] == 0 for v in values),
                           sum(all(v[l]["scheduler_expired"] == v[l]["worker_errors"] == 0 for l in ("read","write")) for v in values)))
    return output


def correlated_rows(captures):
    # Select actual individual requests. The nested kernel fields are diagnostic
    # components of service; no percentile arithmetic or synthetic residuals.
    for c in captures:
        if c.suite not in {"exact", "reader-phases", "read-only", "qualification", "sustained", "soak", "audited-runtime", "audited-sustained", "best-shard"}:
            continue
        by_arm = defaultdict(list)
        for row in c.rows:
            if row["type"] != "mixed" or row["engine"] != "native":
                continue
            for sample in row["result"]["read"].get("slowest_sampled_reads_ns", []):
                by_arm[(row["path"], int(row["result"]["seconds"]))].append((sample["end_to_end"], row, sample))
        for (path, seconds), samples in by_arm.items():
            for _, row, sample in sorted(samples, key=lambda obs: obs[0], reverse=True)[:2]:
                def ms(key):
                    value = sample.get(key)
                    return fmt(value / 1e6, 3) if value is not None else "—"
                yield (c.path.stem, path, seconds, row["trial"], sample["arrival_key"],
                       *[ms(k) for k in ("end_to_end", "generator_lag", "harness_queue", "service", "auth", "dispatch",
                                         "kernel_total", "cache_lock", "io", "reservation", "decode", "reply")],
                       sample.get("file_reads", "—"), sample.get("checkpoint_overlap", "—"),
                       sample.get("publication_overlap", "—"))


def replace_output(path, contents):
    tmp = NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False)
    temporary = Path(tmp.name)
    try:
        with tmp:
            tmp.write(contents)
        os.chmod(temporary, (path.stat().st_mode & 0o777) if path.exists() else 0o644)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def report(captures, target, figure):
    def link(path, label):
        return f"[{label}]({quote(os.path.relpath(path, target.parent))})"
    docs = Path(__file__).resolve().parents[1] / "docs"
    campaign, points = rate_points(captures)
    svg = capacity_figure(campaign, points)
    sections = ["# Phase 8.2 runtime measurements",
                "All counts come from completed process records. R/W means reads/writes. Throughput counts records that finished inside the measurement window. Refused counts are full harness queues. Expiry counts missed generator deadlines. Worker errors include API failures returned after dequeue. Open-loop latency percentiles are histogram bucket upper bounds for successful operations, including drain. CPU is total process user plus system seconds, and RSS is peak process resident memory. Process totals include setup, fixture access, drain and close. The JSONL header fingerprints each executable and its source inputs.",
                "## Capture coverage"]
    if captures:
        host_path = captures[0].path.parent / "host.json"
        if host_path.exists():
            host = json.loads(host_path.read_text())
            if all(k in host for k in ("cpu", "host_model", "logical_cpus", "physical_ram_bytes")):
                sections.append(f"Measurements ran on {host['cpu']} ({host['host_model']}) with {host['logical_cpus']} logical CPUs and {host['physical_ram_bytes'] / 2**30:g} GiB RAM. The machine's OS cache and unrelated host activity were uncontrolled. " + link(host_path, "Host and concurrent workload conditions"))
    coverage = []
    for c in captures:
        count, issue = coverage_status(c)
        coverage.append((link(c.path,c.path.stem), c.suite, c.binary[:12], "Yes" if c.meta.get("fixture_cache") else "No",
                         count, issue, fmt((c.meta.get("load_average_at_start") or [None])[0], 1)))
    sections.append(table(("Raw file", "Suite", "Binary SHA-256 prefix", "Prepared fixture cache", "Cases recorded / expected", "Coverage", "Start load (1 min)"), coverage))
    absent = [suite for suite in ("rates", "sustained-rates", "refine", "shards", "fixed-total", "fixed-shard", "qualification", "sustained", "soak") if not any(c.suite == suite and c.rows for c in captures)]
    if absent:
        sections.append("Suites without completed records in this capture set include " + ", ".join(f"`{s}`" for s in absent) + ".")
    sections.extend(["## Fixed offered load", f"![Four-shard throughput and completion curves]({figure.name})"])
    if campaign:
        names = {name for runs in points.values() for name, _ in runs}
        sources = [link(c.path,c.path.name) for c in captures if c.path.name in names]
        sections.append("The figure uses paired engine trials with identical offered load, seed, duration, submitter count, binary and fixture-cache setting. Each point is the median of available paired measurements. Figure inputs are " + ", ".join(sources) + ".")
        sections.extend(["The table uses the offered rates pictured above. Loss means any refusal, expiry or worker error in either lane. The final column also requires read p99 below 3 ms and write p99 below 50 ms in every paired trial at that load. An em dash indicates that no pictured point met the condition.",
                         table(("Engine", "Highest observed zero-loss req/s", "Lowest observed loss req/s", "Highest zero-loss req/s meeting both p99 targets"), rate_summary(points))])
    mixed = [(c,row) for c in captures for row in c.rows if row["type"] == "mixed"]
    spotlights = []
    for c, row in mixed:
        if c.suite not in {"exact", "sustained", "soak", "barrier-control", "audited-runtime", "audited-sustained", "best-shard"}:
            continue
        v = row["result"]
        write = v["write"]
        spotlights.append((c.path.stem, c.binary[:10], row["engine"], row["path"], v["shards"], v["rate"], int(v["seconds"]),
                           fmt(write["records_per_second"], 1), fmt(100 * write["completed_in_window"] / write["offered"], 2),
                           write["queue_refused"], fmt(percentile(v["read"]), 2), fmt(percentile(write), 2)))
    if spotlights:
        sections.extend(["### Exact fixture, sustained runs and device-barrier control",
                         "The exact fixture uses one synchronous write submitter per shard. The concurrent fixture allows four. The barrier-control SQLite arm also enables fullfsync and checkpoint_fullfsync on shard writers under macOS. Its paired native arm retains the native device barrier.",
                         table(("Capture", "Executable", "Engine", "Path", "Shards", "Req/s", "s", "W rows/s", "W in-window %", "W refused", "Read p99 ms", "Write p99 ms"), spotlights)])
    if any(c.suite == "audited-sustained" and c.rows for c in captures):
        sections.append("The original final-sustained capture measures the earlier checkpoint implementation. The final-audited-sustained 300-second pair measures the later executable and reports its own synchronization counters.")
    for heading, suites in [
        ("Fixed-rate screens and refinement", {"rates", "sustained-rates", "refine"}),
        ("Matched fixture, repeated comparisons and soaks", {"exact", "qualification", "sustained", "soak", "barrier-control", "followup", "audited-runtime", "audited-sustained", "best-shard"}),
        ("Fixed load across shard counts and reader controls", {"shards", "reader-phases", "read-only"}),
    ]:
        sections.extend(["<details>\n<summary>" + heading + "</summary>",
                         table(OUTCOMES, (outcome_row(c,r) for c,r in mixed if c.suite in suites)), "</details>"])
    sections.extend(["## Repeated four-shard comparison",
                     "Each row uses only trials that contain both engines in the same capture and configuration. Ranges are minimum / median / maximum across runs. Five paired repetitions are required for the requested repeated comparison. Per-second completions and final drain counts alone cannot establish the absence of sustained queue growth.",
                     table(("Capture", "Engine", "Paired trials", "W rows/s", "Read p99 ms", "Write p99 ms", "Trials ≥8,320 W rows/s", "Trials R p99 <3 ms", "Trials W p99 <50 ms", "Trials zero W refusals", "Trials zero expiry/error"), repetition_table(captures)),
                     "## Closed-loop concurrency",
                     "Fixed-total keeps 32 clients across all shards. Fixed-shard uses two clients per shard. Each closed-loop request includes authentication and the embedded database call. These records expose measured completions, refusals and errors. Group/barrier counters include the final drain.",
                     table(("Suite", "Capture", "Shards", "Clients", "Reads/s", "W rows/s", "Completions R/W", "Refused R/W", "Errors", "Client p99 R/W ms", "Txn/barrier", "CPU s", "RSS MiB"), concurrency_rows(captures)),
                     "## Fixed-load shard selection",
                     "Each completed six-arm fixed-load screen yields one candidate. Selection minimizes unsuccessful arrivals across both lanes, then minimizes the worse ratio of observed read and write p99 to the 3 ms and 50 ms targets, then maximizes in-window write throughput. The duration, drain and RSS below apply to that candidate. A three-second result requires longer validation before choosing a production shard count.",
                     table(("Capture", "Trial", "Shards", "Req/s", "s", "Unsuccessful R+W", "Read p99 ms", "Write p99 ms", "W rows/s", "Drain R/W", "CPU s", "RSS MiB"),
                           (row for c in captures for row in shard_choice(c))),
                     "## Grouping, queue time and fairness",
                     "Counts are sums of per-shard measurement deltas including drain. Txn/barrier divides successful WAL transactions by successful commit barriers. Native VFS syncs count data and WAL synchronizations, including checkpoint activity. Harness queue wait starts at enqueue. Service starts at dequeue and includes authentication, runtime admission and storage. Each p50/p95/p99 triple describes one distribution. Jain fairness uses the per-tenant in-window completion fraction separately for reads and writes.",
                     table(("Capture", "Trial", "Engine", "Shards", "Req/s", "s", "Scheduler groups", "Requests", "Requests/group", "WAL txn", "Commit barriers", "Txn/barrier", "Native VFS syncs", "W queue p50/95/99 ms", "W service p50/95/99 ms", "Jain R/W"), (x for c,r in mixed if c.suite in {"shards","qualification","sustained","soak","barrier-control","exact","audited-runtime","audited-sustained","best-shard"} and (x:=grouping_row(c,r)))),
                     "### Instrumented synchronization calls",
                     "The supplemental executable counts SQLite xSync completions for all SQLite connections during the workload and drain, including the catalog when native owns the physical shard. The native data/WAL counters use the same interval. Combined calls sum these disjoint file sets. SQLite FULL and NORMAL are xSync mode flags. DATAONLY is an independent flag that may accompany a mode. Storage devices can implement a synchronization call with multiple lower-level operations.",
                     table(("Capture", "Trial", "Path", "Engine", "Shards", "Req/s", "s", "SQLite DB/WAL/journal/other", "SQLite calls", "FULL/NORMAL/DATAONLY", "SQLite errors", "SQLite sync s", "Native data/WAL", "Combined calls"), sync_rows(captures)),
                     "### Native group stage timings",
                     "Each stage value is cumulative measured time divided by scheduler groups, in milliseconds per group. The wall column covers transact_group. Data sync includes checkpoint work. The final column reports the maximum observed runtime writer queue wait across shards over the full process, including setup and drain. These measurements use different timing boundaries from end-to-end request percentiles.",
                     table(("Capture", "Trial", "Shards", "s", "Groups", "Wall", "Prepare", "WAL append", "WAL sync", "Publish", "Data sync", "Max runtime queue ms incl. setup"), stage_rows(captures)),
                     "### Outstanding arrivals and runtime waiting",
                     "Each second-end sample counts successfully enqueued reads and writes still queued or executing. Early and late columns are medians across the first and last quarter of the measurement window. A finite queue can remain full while refusals accumulate. Runtime writer wait spans runtime enqueue to dequeue. Acknowledgement spans runtime enqueue to reply. Each p50/95/99 triple reports histogram bucket upper bounds in milliseconds, using per-shard count deltas from window start through drain, excluding setup. Older executables did not record these intervals.",
                     table(("Capture", "Trial", "Engine", "Req/s", "s", "Early median R/W", "Late median R/W", "Max R/W", "Final R/W", "Runtime wait p50/95/99", "Ack p50/95/99"), interval_rows(captures)),
                     "## Individual slow reads",
                     "These are up to two of the slowest retained sampled reads for each capture, path and duration across its trials. Each row identifies a single arrival. Generator lag, harness queue time and service are sequential. Authentication, dispatch, kernel, decoding and reply are nested diagnostics within service. Cache lock and file I/O are nested within kernel time. Overlap is the checkpoint flag measured by that read. Sampling prevents interpreting these rows as a population percentile.",
                     table(("Capture", "Path", "s", "Trial", "Arrival", "E2E ms", "Gen ms", "Queue ms", "Service ms", "Auth ms", "Dispatch ms", "Kernel ms", "Cache lock ms", "I/O ms", "Reserve ms", "Decode ms", "Reply ms", "File reads", "Checkpoint overlap", "Publish overlap"), correlated_rows(captures)),
                     "Separate fixtures cover " + ", ".join([link(docs/"benchmarks/phase8-2-native/durability/README.md","shared durability and overflow"), link(docs/"native/MULTIMODEL_READINESS.md","graph and vector storage"), link(docs/"native/VOICE_PARITY.md","voice sessions")]) + ".",
                     "Regenerate from the repository root with `python3 scripts/report_phase82.py`. The program reads the runtime JSONL captures and writes this report and the adjacent SVG. The original M1 capture files are historical references in the " + link(docs/"native/BENCHMARKS.md","native benchmark report") + "."])
    replace_output(figure, svg)
    replace_output(target, ("\n\n".join(s.rstrip() for s in sections) + "\n").encode())


def main():
    default = Path(__file__).resolve().parents[1] / "docs/benchmarks/phase8-2-native"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=default)
    parser.add_argument("--output", type=Path, help="Directory for REPORT.md and capacity.svg; defaults to input")
    args = parser.parse_args()
    input_dir = args.input.resolve()
    output = (args.output or input_dir).resolve()
    captures = [c for path in sorted(input_dir.glob("*.jsonl")) if (c := load(path))]
    output.mkdir(parents=True, exist_ok=True)
    report(captures, output / "REPORT.md", output / "capacity.svg")


if __name__ == "__main__":
    main()
