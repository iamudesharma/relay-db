"""Replay closed RelayDB benchmark CSV and generate a trace focus manifest."""

import argparse
from array import array
from collections import Counter
import csv
import gzip
import heapq
import json
from pathlib import Path

US_PER_SECOND = 1_000_000
WINDOW_US = 10 * US_PER_SECOND
THRESHOLD_US = 50_000
RATE = 1300
CONTEXT_US = 2 * US_PER_SECOND
HEADER = ["request", "write", "due_us", "issued_us", "sent_us", "done_us", "status", "outcome"]
PROGRESS = ("issued", "worker_start", "completed")


def file_path(prefix, suffix):
    return prefix.with_name(prefix.name + suffix)


def result_rows(prefix):
    with gzip.open(file_path(prefix, ".csv.gz"), "rt", newline="") as stream:
        reader = csv.reader(stream)
        if next(reader) != HEADER:
            raise ValueError("unexpected result schema")
        for fields in reader:
            request, write, due, issued, sent, done, status, outcome = fields
            yield (int(request), int(write), int(due), int(issued), int(sent) if sent else None,
                   int(done) if done else None, int(status), outcome)


def nearest_rank_99(samples):
    if not samples:
        return None
    count = len(samples)
    return sorted(samples)[(99 * count + 99) // 100 - 1]


def snapshot(raw_rows, duration_s):
    offered = RATE * duration_s
    finish_us = duration_s * US_PER_SECOND
    size = duration_s // 10
    write_us = [array("q") for _ in range(size)]
    post_issue_us = [array("q") for _ in range(size)]
    post_worker_start_us = [array("q") for _ in range(size)]
    outcomes = [Counter() for _ in range(size)]
    write_outcomes = [Counter() for _ in range(size)]
    last_tail_done = [None] * size
    totals = Counter()
    drainer = Counter()
    successful_in_load = 0
    for expected_i, row in enumerate(raw_rows):
        request, write, due, issued, sent, done, status, outcome = row
        if (request != expected_i or request >= offered or due != request * US_PER_SECOND // RATE
                or write != (request % 5 == 0)):
            raise ValueError(f"row {expected_i}: frozen schedule was not preserved")
        if ((sent is None) != (done is None) or (sent is not None and not (issued <= sent <= done))
                or (outcome == "OK" and (done is None or status != 200))):
            raise ValueError(f"row {request}: invalid worker timestamps or successful result")
        index = due // WINDOW_US
        outcomes[index][outcome] += 1
        totals[outcome] += 1
        if write:
            write_outcomes[index][outcome] += 1
        if outcome == "OK":
            if done <= finish_us:
                successful_in_load += 1
                if write:
                    write_us[index].append(done - due)
                    post_issue_us[index].append(done - issued)
                    post_worker_start_us[index].append(done - sent)
                    if done - due >= THRESHOLD_US:
                        previous = last_tail_done[index]
                        last_tail_done[index] = done if previous is None else max(previous, done)
            else:
                drainer["write" if write else "read"] += 1
    if sum(totals.values()) != offered:
        raise ValueError(f"expected {offered} offers, got {sum(totals.values())}")
    rows = []
    for index in range(size):
        if sum(outcomes[index].values()) != RATE * 10:
            raise ValueError(f"window {index}: wrong offer count")
        if sum(write_outcomes[index].values()) != RATE * 2:
            raise ValueError(f"window {index}: wrong write offer count")
        p99 = nearest_rank_99(write_us[index])
        count = len(write_us[index])
        tail = sum(latency >= THRESHOLD_US for latency in write_us[index])
        if bool(p99 is not None and p99 >= THRESHOLD_US) != (tail > count // 100):
            raise ValueError(f"window {index}: p99 rank and tail count disagree")
        rows.append({
            "window_index": index,
            "start_s": index * 10,
            "end_s": (index + 1) * 10,
            "offered": RATE * 10,
            "scheduled_writes": RATE * 2,
            "successful_writes_in_load": count,
            "successful_writes_tail_count_ge_50ms": tail,
            "last_successful_tail_completion_us": last_tail_done[index],
            "write_p99_pass": None if p99 is None else p99 < THRESHOLD_US,
            "write_p99_us": p99,
            "write_p99_from_issue_us": nearest_rank_99(post_issue_us[index]),
            "write_p99_from_worker_start_us": nearest_rank_99(post_worker_start_us[index]),
            "tail_writes_from_issue_ge_50ms": sum(
                latency >= THRESHOLD_US for latency in post_issue_us[index]),
            "tail_writes_from_worker_start_ge_50ms": sum(
                latency >= THRESHOLD_US for latency in post_worker_start_us[index]),
            "outcomes": dict(outcomes[index]),
            "write_outcomes": dict(write_outcomes[index]),
        })
    return rows, dict(totals), successful_in_load, dict(drainer)


def tail_record(row, origin):
    request, _, due, issued, sent, done, _, outcome = row
    return {
        "request": request,
        "outcome": outcome,
        "offer_to_response_us": done - due,
        "offer_to_issue_us": issued - due,
        "issue_to_worker_start_us": sent - issued,
        "worker_start_to_response_us": done - sent,
        "scheduled_offer_active_ns": origin + due * 1000,
        "issue_active_ns": origin + issued * 1000,
        "worker_start_active_ns": origin + sent * 1000,
        "completion_active_ns": origin + done * 1000,
    }


def focus(prefix, cfg, windows, focus_index):
    origin = cfg["start_active_ns"]
    duration_us = cfg["duration_s"] * US_PER_SECOND
    window = windows[focus_index]
    start = focus_index * WINDOW_US
    end = start + WINDOW_US
    left = max(0, start - CONTEXT_US)
    # Read enough post-window context to encompass the latest in-window tail.
    last_tail_done = window["last_successful_tail_completion_us"]
    right = min(duration_us, max(end, last_tail_done or 0) + CONTEXT_US)
    tails = []
    seen = {name: [] for name in PROGRESS}
    count_drops = Counter()
    for row in result_rows(prefix):
        request, write, due, issued, sent, done, _, outcome = row
        if write and start <= due < end and outcome == "OK" and done <= duration_us:
            if done - due >= THRESHOLD_US:
                tails.append(tail_record(row, origin))
        if left <= issued <= right and outcome != "OK":
            count_drops[outcome] += 1
        for name, stamp in zip(PROGRESS, (issued, sent, done)):
            if stamp is not None and left <= stamp <= right:
                seen[name].append((stamp, request, "write" if write else "read", outcome))
    if len(tails) != window["successful_writes_tail_count_ge_50ms"]:
        raise ValueError("focus tail disagrees with run audit")

    def choose_gaps(points):
        points.sort()
        pairs = zip(points, points[1:])
        possible = ((after[0] - before[0], before, after) for before, after in pairs)
        selected = heapq.nlargest(12, possible, key=lambda gap: gap[0])
        return [
            {"duration_us": gap, "start_active_ns": origin + before[0] * 1000,
             "end_active_ns": origin + after[0] * 1000, "before_request": before[1:],
             "after_request": after[1:]}
            for gap, before, after in selected
        ]

    first_tail = min(tails, key=lambda t: t["scheduled_offer_active_ns"], default=None)
    return {
        "clock": cfg.get("active_clock"),
        "benchmark_start_active_ns": origin,
        "window": window,
        "context_start_active_ns": origin + left * 1000,
        "context_end_active_ns": origin + right * 1000,
        "confirmed_p99_threshold_miss": window["write_p99_pass"] is False,
        "earliest_slow_offer": first_tail,
        "tail_writes_by_offer": tails,
        "largest_observed_progress_gaps": {k: choose_gaps(points) for k, points in seen.items()},
        "non_ok_issued_in_context": dict(count_drops),
        "semantics": (
            "A gap is between recorded driver markers. Worker start precedes encoding and socket IO. "
            "These boundaries localize candidate delays but do not identify the cause."
        ),
    }


def load_live_events(prefix, windows, origin):
    name = prefix.parent / "live-p99-misses.jsonl"
    records = []
    if not name.exists():
        return None
    with name.open() as stream:
        for line in stream:
            cert = json.loads(line)
            index = cert["window_index"]
            row = windows[index]
            if (row["write_p99_pass"] is not False
                    or row["successful_writes_in_load"] > cert["max_final_successes"]
                    or cert["window_start_active_ns"] != origin + row["start_s"] * US_PER_SECOND * 1000
                    or len(cert["slow_writes"]) <= cert["max_final_successes"] // 100
                    or len(cert["slow_writes"]) > row["successful_writes_tail_count_ge_50ms"]):
                raise ValueError(f"live certificate contradicts closed results for window {index}")
            records.append(cert)
    failure_ids = {row["window_index"] for row in windows if row["write_p99_pass"] is False}
    live_ids = {row["window_index"] for row in records}
    return {"records": records, "windows_missing_live_certificate": sorted(failure_ids - live_ids)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prefix", type=Path, help="benchmark output prefix, such as /tmp/run/arm")
    parser.add_argument("--seconds", type=int, default=1200, help="expected run length in seconds")
    parser.add_argument("--focus-json", type=Path, help="emit kernel-correlation context if a focus exists")
    parser.add_argument("--focus-window", type=int, help="force a zero-based window index")
    args = parser.parse_args()
    if args.seconds < 10 or args.seconds % 10:
        raise ValueError("duration must comprise full ten-second windows")
    cfg = json.loads(file_path(args.prefix, ".json").read_bytes())
    if (cfg["rate"], cfg["duration_s"], cfg["tenant_policy"], cfg["offered"]) != (
            RATE, args.seconds, 0, RATE * args.seconds):
        raise ValueError("expected frozen 1,300/s unthrottled capture at requested duration")
    windows, totals, in_load, drain = snapshot(result_rows(args.prefix), args.seconds)
    if (totals != cfg["outcomes"] or in_load != cfg["in_window"]
            or sum(drain.values()) != cfg["drain_ok"]):
        raise ValueError("result CSV disagrees with the driver totals")
    failures = [row["window_index"] for row in windows if row["write_p99_pass"] is False]
    missing = [row["window_index"] for row in windows if row["write_p99_pass"] is None]
    focus_index = args.focus_window if args.focus_window is not None else failures[0] if failures else None
    if focus_index is not None and not 0 <= focus_index < len(windows):
        raise ValueError("focus window outside capture")
    if args.focus_json and focus_index is not None:
        detail = focus(args.prefix, cfg, windows, focus_index)
        with args.focus_json.open("x") as stream:
            json.dump(detail, stream, indent=2)
            stream.write("\n")
    summary = {
        "duration_s": args.seconds,
        "rate": RATE,
        "tenant_policy": 0,
        "offered": cfg["offered"],
        "active_clock": cfg.get("active_clock"),
        "clock_qualified": cfg.get("clock_qualified"),
        "fixture_exit": cfg.get("fixture_exit"),
        "receipts_reopened": cfg.get("reopened_receipts"),
        "expected_receipts": cfg.get("expected_reopened_receipts"),
        "p99_error_threshold_us": THRESHOLD_US,
        "p99_miss_windows": failures,
        "windows_without_successful_writes": missing,
        "outcomes": totals,
        "successful_in_load": in_load,
        "successful_drain_by_operation": drain,
        "live_certificates": load_live_events(args.prefix, windows, cfg["start_active_ns"]),
        "windows": windows,
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
