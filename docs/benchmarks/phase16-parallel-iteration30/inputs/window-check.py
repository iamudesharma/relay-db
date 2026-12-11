"""Validate and compare the 120 ten-second write p99 windows in two reports."""

import argparse
import csv
import json
from pathlib import Path
import sys


WINDOW_COUNT = 120
WINDOW_SECONDS = 10
WINDOW_OFFERS = 13_000
TARGET_US = 50_000
OUTCOMES = {
    "ok": "OK",
    "scheduling_misses": "SCHEDULING_MISS",
    "driver_queue_drops": "DRIVER_QUEUE_DROP",
    "overloads": "OVERLOADED",
    "rate_limits": "RATE_LIMITED",
}


def windows_from(path):
    report = json.loads(path.read_bytes())
    windows = report["windows"]
    if (len(windows), report["window_count"], report["duration_s"], report["offered"]) != (
        WINDOW_COUNT, WINDOW_COUNT, WINDOW_COUNT * WINDOW_SECONDS, WINDOW_COUNT * WINDOW_OFFERS
    ):
        raise ValueError(f"{path}: expected 120 ten-second windows at 1,300 offers/s")
    if report["write_p99_target_us"] != TARGET_US:
        raise ValueError(f"{path}: expected a 50 ms target")

    rows = []
    misses = []
    for index, window in enumerate(windows):
        start = index * WINDOW_SECONDS
        end = start + WINDOW_SECONDS
        if (window["start_s"], window["end_s"]) != (start, end):
            raise ValueError(f"{path}: expected window {start}–{end} s")
        outcomes = window["outcomes"]
        if any(type(count) is not int or count < 0 for count in outcomes.values()) or (
            sum(outcomes.values()) != WINDOW_OFFERS
        ):
            raise ValueError(f"{path}: window {start}–{end} s must account for 13,000 offers")
        p99 = window["write_p99_us"]
        if type(p99) is not int or p99 < 0:
            raise ValueError(f"{path}: window {start}–{end} s requires a measured write p99")
        passed = p99 < TARGET_US
        if not passed:
            misses.append(index)
        counts = [outcomes.get(code, 0) for code in OUTCOMES.values()]
        rows.append((start, end, p99, str(passed).lower(), *counts, WINDOW_OFFERS - sum(counts)))

    if misses != report["missed_window_indices"]:
        raise ValueError(f"{path}: missed window indices disagree with the write p99 values")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("iteration28", type=Path, help="Iteration 28 window-report.json")
    parser.add_argument("iteration30", type=Path, help="Iteration 30 window-report.json")
    args = parser.parse_args()
    baseline, candidate = (windows_from(path) for path in (args.iteration28, args.iteration30))

    output = csv.writer(sys.stdout, lineterminator="\n")
    metrics = ("write_p99_us", "below_50000_us", *OUTCOMES, "other_errors")
    output.writerow(("start_s", "end_s", *(f"i{arm}_{metric}" for arm in (28, 30) for metric in metrics)))
    for before, after in zip(baseline, candidate, strict=True):
        output.writerow((*before, *after[2:]))


if __name__ == "__main__":
    main()
