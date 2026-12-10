#!/usr/bin/env python3
"""Reconcile one compact Native WAL run and trace its slow write windows."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path

from capacity_attribution import DRAIN, IN_WINDOW, distribution, load, responded_timing
from capacity_clock import timeline_sample_us
from summarize_wal_timeline_i14 import SYNC_BOUNDS_US, from_timeline, histogram_p99


WINDOW_US = 10_000_000
TARGET_US = 50_000
# LatencyHistogram bounds in relay-core/src/metrics.rs. The final bucket
# counts latencies over the last bound.
WRITER_BOUNDS_US = (10, 25, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000,
                    50_000, 250_000, 1_000_000)


def offer_audit(prefix, summary, windows):
    rate = summary["rate"]
    end_us = summary["duration_s"] * 1_000_000
    outcomes = Counter()
    operations = defaultdict(Counter)
    bin_outcomes = [Counter() for _ in windows]
    waits = {"read": [], "write": []}
    write_waits_by_bin = [[] for _ in windows]
    slow = defaultdict(list)
    failures_by_second = defaultdict(Counter)
    dispatched = 0
    for request, row in enumerate(load(prefix.with_suffix(".csv.gz"))):
        assert row.request == request and row.due == request * 1_000_000 // rate
        assert (row.op == "write") == (request % 5 == 0)
        index = row.due // WINDOW_US
        window = windows[index]
        dispatched += row.sent is not None
        outcomes[row.outcome] += 1
        bin_outcomes[index][row.outcome] += 1
        if row.outcome != "OK":
            failures_by_second[row.due // 1_000_000][row.outcome] += 1
        outcome = row.group(end_us)
        operations[row.op][outcome] += 1
        if outcome == IN_WINDOW:
            elapsed = row.done - row.due
            waits[row.op].append(elapsed)
            if row.op == "write":
                write_waits_by_bin[index].append(elapsed)
                if elapsed >= TARGET_US and window["write_p99_us"] >= TARGET_US:
                    slow[index].append(row)
    assert dict(outcomes) == summary["outcomes"]
    assert dispatched == summary["dispatched"]
    assert sum(outcomes.values()) == summary["offered"] == rate * summary["duration_s"]
    assert sum(operations["write"].values()) == summary["offered"] // 5
    for outcomes_in_bin, write_waits, window in zip(bin_outcomes, write_waits_by_bin, windows, strict=True):
        assert dict(outcomes_in_bin) == window["outcomes"]
        assert sum(outcomes_in_bin.values()) == rate * 10
        assert distribution(write_waits).get("p99") == window["write_p99_us"]
        window["writes_at_least_50_ms"] = sum(elapsed >= TARGET_US for elapsed in write_waits)
    assert sum(map(len, waits.values())) == summary["in_window"]
    assert outcomes["OK"] - summary["in_window"] == summary["drain_ok"]
    assert operations["write"][IN_WINDOW] + operations["write"][DRAIN] == summary["acknowledged_writes"]
    latency = {op: distribution(values) for op, values in waits.items()}
    for op, stats in latency.items():
        assert all(stats[q] == summary["timings"][f"{op}_us"][q] for q in ("p50", "p95", "p99"))
    return {"outcomes_by_operation": operations, "latency_us": latency,
            "writes_at_least_50_ms": sum(w["writes_at_least_50_ms"] for w in windows)}, slow, failures_by_second


def writer_tail_count(before, after, field, threshold):
    index = WRITER_BOUNDS_US.index(threshold) + 1

    def over(sample):
        return sum(sum(shard[field]["counts"][index:]) for _, shard in sample["writer"])

    return over(after) - over(before)


def shard_checkpoint_delta(samples):
    resources = [(elapsed, sample["native_resources"]) for elapsed, sample in samples
                 if sample["native_resources"]]
    if len(resources) < 2:
        return None
    first_time, first = resources[0]
    last_time, last = resources[-1]
    earlier = {shard["id"]: shard for shard in first["shards"]}
    fields = ("total_ns", "data_sync_ns", "metadata_sync_ns", "pressure_writeback_ns")
    by_shard = {
        shard["id"]: {key: shard["checkpoint"][key] - earlier[shard["id"]]["checkpoint"][key]
                      for key in fields}
        for shard in last["shards"]
    }
    return {"start_us": first_time, "end_us": last_time, "by_shard_ns": by_shard,
            "total_ns": {key: sum(delta[key] for delta in by_shard.values()) for key in fields}}


def new_group_records(samples):
    for (left, before), (right, after) in zip(samples, samples[1:]):
        earlier = dict(before["writer"])
        for shard, state in after["writer"]:
            record = state["slowest_document_group"]
            if record["wall_ns"] > earlier[shard]["slowest_document_group"]["wall_ns"]:
                yield {"shard": shard, "completion_after_us": left,
                       "observation_sample_start_us": right, "completion_by_us": right + after["sample_us"],
                       "group_wall_ns": record["wall_ns"], "requests": record["scheduler_requests"],
                       "shared_wal_submission_ns": record["native_wal_sync_ns"],
                       "data_file_sync_ns": record["native_data_sync_ns"],
                       "prepare_ns": record["native_prepare_ns"],
                       "publish_ns": record["native_publish_ns"]}


def counter_interval(first, last):
    left, before = first
    right, after = last
    old, new = before["native"][0], after["native"][0]
    old_stats, new_stats = old["group_diagnostics"], new["group_diagnostics"]
    hist = [b - a for a, b in zip(old_stats["commit_sync_histogram"],
                                 new_stats["commit_sync_histogram"], strict=True)]
    sync_tail_index = SYNC_BOUNDS_US.index(24_000) + 1
    return {"start_us": left, "end_us": right,
            "wal_sync_ns": new["sync_ns"] - old["sync_ns"],
            "wal_sync_p99_upper_us": histogram_p99(hist),
            "physical_barriers_over_24_ms": sum(hist[sync_tail_index:]),
            "commit_barriers": new["barriers"] - old["barriers"],
            "rotations": new_stats["rotations"] - old_stats["rotations"],
            "checkpoint_notices": new["checkpoint_notices"] - old["checkpoint_notices"],
            "endpoint_realtime_depth_max": max(state["realtime_depth"] for snap in (before, after)
                                               for _, state in snap["writer"]),
            "writer_wait_over_10_ms": writer_tail_count(before, after, "realtime_wait", 10_000),
            "writer_ack_over_50_ms": writer_tail_count(before, after, "acknowledgement", 50_000)}


def analyze(prefix):
    summary = json.loads(prefix.with_suffix(".json").read_text())
    assert summary["wal_mode"] == "compact" and summary["duration_s"] % 10 == 0
    assert summary["rate"] == 1300 and summary["shards"] == 4 and summary["records_per_write"] == 32
    assert summary["tenant_policy"] in (0, 100)
    assert summary["queue_limit"] == 256 and summary["workers"] == 64
    assert summary["group_us"] == 0 and not summary["prepared_compact"]
    windows = list(from_timeline(prefix))
    audit, slow, failures_by_second = offer_audit(prefix, summary, windows)
    with prefix.with_suffix(".timeline.jsonl").open() as stream:
        raw = list(map(json.loads, stream))
    samples = [(timeline_sample_us(summary, row), row) for row in raw]
    times = [elapsed for elapsed, _ in samples]
    assert times == sorted(times)
    records = list(new_group_records(samples))
    resource_samples = [item for item in samples if item[1]["native_resources"]]
    resource_intervals = [shard_checkpoint_delta((a, b))
                          for a, b in zip(resource_samples, resource_samples[1:])]
    end_us = summary["duration_s"] * 1_000_000
    in_window = [elapsed for elapsed in times if 0 <= elapsed < end_us]
    assert sum(window["server_samples"] for window in windows) == len(in_window)
    traces = []
    for index, window in enumerate(windows):
        left = index * WINDOW_US
        right = left + WINDOW_US
        start_index = bisect_left(times, left)
        end_index = bisect_left(times, right)
        sample_slice = samples[start_index:end_index]
        window["counter_trace"] = (counter_interval(sample_slice[0], sample_slice[-1])
                                   if len(sample_slice) >= 2 else None)
        window["shard_checkpoint_trace"] = shard_checkpoint_delta(sample_slice)
        tail = slow.get(index, [])
        trace_end = max(right, max((row.done for row in tail), default=right))
        window["new_slowest_shard_groups"] = [
            item for item in records if item["completion_after_us"] < trace_end and item["completion_by_us"] > left
        ]
        p99 = window["write_p99_us"]
        if p99 is None or p99 < TARGET_US:
            continue
        assert len(tail) == window["writes_at_least_50_ms"]
        window["post_dispatch_at_least_50_ms"] = sum(row.done - row.sent >= TARGET_US for row in tail)
        window["slow_writes_by_due_second"] = dict(sorted(Counter(row.due // 1_000_000 for row in tail).items()))
        window["failures_by_due_second"] = {second: failures_by_second[second]
                                            for second in range(left // 1_000_000, right // 1_000_000)
                                            if second in failures_by_second}
        trace_end_index = bisect_left(times, trace_end)
        bracket = samples[max(0, start_index - 1):trace_end_index + 1]
        window["trace_through_us"] = trace_end
        window["sample_intervals"] = [counter_interval(a, b) for a, b in zip(bracket, bracket[1:])]
        window["shard_checkpoint_intervals"] = [interval for interval in resource_intervals
                                                if interval["start_us"] < trace_end and interval["end_us"] > left]
        window["write_tail_timing_us"] = responded_timing(tail, end_us)
        window["slowest_writes"] = [
            {"request": row.request, "due_us": row.due, "issued_us": row.issued,
             "sent_us": row.sent, "done_us": row.done, "elapsed_us": row.done - row.due}
            for row in sorted(tail, key=lambda row: (-(row.done - row.due), row.request))[:5]
        ]
        traces.append(index)
    before, = summary["native_before"]
    after, = summary["native_after"]
    wal = {key: after[key] - before[key] for key in (
        "bytes", "logical_payload_bytes", "compact_submissions", "barriers", "transactions",
        "checkpoint_notices", "sync_ns", "append_ns", "framing_ns")}
    for key in ("rotations", "reclaimed_segments", "adaptive_waits"):
        wal[key] = after["group_diagnostics"][key] - before["group_diagnostics"][key]
    assert wal["compact_submissions"] > 0 and wal["adaptive_waits"] > 0
    return {"binary_sha256": summary["binary_sha256"], "duration_s": summary["duration_s"],
            "offered": summary["offered"], "in_window": summary["in_window"],
            "drain_ok": summary["drain_ok"], "outcomes": summary["outcomes"], **audit,
            "clock_qualified": summary["clock_qualified"],
            "clock_discontinuities": summary["clock_discontinuities"],
            "active_span_ns": summary["clock_end"]["active_ns"] - summary["start_active_ns"],
            "server_samples": len(in_window),
            "max_sample_gap_us": max((b - a for a, b in zip(in_window, in_window[1:])), default=None),
            "fixture_exit": summary["fixture_exit"], "reopened_receipts": summary["reopened_receipts"],
            "expected_reopened_receipts": summary["expected_reopened_receipts"],
            "write_p99_target_us": TARGET_US,
            "write_p99_under_target": audit["latency_us"]["write"]["p99"] < TARGET_US,
            "window_count": len(windows), "missed_window_indices": traces,
            "empty_write_window_indices": [i for i, w in enumerate(windows) if w["write_p99_us"] is None],
            "wal": wal, "windows": windows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path)
    print(json.dumps(analyze(parser.parse_args().prefix), indent=2))


if __name__ == "__main__":
    main()
