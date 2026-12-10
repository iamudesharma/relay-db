"""Qualify an Iteration 31 capture against its quiet-host evidence."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
from statistics import median


SECOND_US = 1_000_000
HOST_COUNTERS = ("Pageins", "Pageouts", "Swapins", "Swapouts", "Compressions", "Decompressions")
# The sampler runs every 10 seconds. A 20-second gap would miss a probe.
MAX_SAMPLE_GAP_US = 20 * SECOND_US


def read_json(path):
    return json.loads(path.read_bytes())


def preflight(arm):
    path = arm / "host-quiet.log"
    stamp, *fields = path.read_text().splitlines()[-1].split()
    fields = dict(field.split("=", 1) for field in fields)
    attempt = int(fields["attempt"])
    raw = path.with_suffix(f".log.{attempt}").read_text()
    cpu_idle = [float(value) for value in re.findall(r"^CPU usage: .* ([\d.]+)% idle", raw, re.M)]
    # The first top sample is cumulative and the six following samples are intervals.
    intervals = cpu_idle[1:]
    count = sum(idle >= 60 for idle in intervals)
    minimum = min(intervals, default=None)
    before, after = (int(fields[key]) for key in ("swapouts_before", "swapouts_after"))
    return {
        "utc": stamp,
        "attempt": attempt,
        "idle_percent": intervals,
        "idle_min_percent": minimum,
        "idle_samples_at_least_60": count,
        "swapouts_before": before,
        "swapouts_after": after,
        "qualified": len(intervals) == count == int(fields["idle_samples_at_least_60"]) == 6
        and minimum == float(fields["idle_min_percent"]) and before == after,
    }


def counter_deltas(samples):
    if len(samples) < 2 or any(key not in row for row in samples for key in HOST_COUNTERS):
        return None
    first, last = samples[0], samples[-1]
    return {key: last[key] - first[key] for key in HOST_COUNTERS}


def paging(arm, start, end):
    observed = [json.loads(line) for line in (arm / "host-samples.jsonl").read_text().splitlines()]
    before = next((row for row in reversed(observed) if row["epoch_us"] <= start), None)
    after = next((row for row in observed if row["epoch_us"] >= end), None)
    during = [row for row in observed if start < row["epoch_us"] < end]
    brackets = [before, *during, after] if before is not None and after is not None else []
    deltas = counter_deltas(brackets)
    gaps = [right["epoch_us"] - left["epoch_us"] for left, right in zip(brackets, brackets[1:])]
    incomplete = sum(any(key not in row for key in HOST_COUNTERS) for row in brackets)
    page_sizes = {row.get("page_size") for row in brackets}
    loads = [row["load_1_5_15"][0] for row in during]
    monotonic = deltas is not None and all(
        left[key] <= right[key]
        for left, right in zip(brackets, brackets[1:]) for key in HOST_COUNTERS
    )
    return {
        "samples_strictly_inside_offers": len(during),
        "bracket_samples_with_missing_counters": incomplete,
        "page_size_bytes": next(iter(page_sizes)) if len(page_sizes) == 1 else None,
        "before_offer_s": (start - before["epoch_us"]) / SECOND_US if before else None,
        "after_offer_s": (after["epoch_us"] - end) / SECOND_US if after else None,
        "max_bracket_sample_gap_s": max(gaps) / SECOND_US if gaps else None,
        "host_load_1_minute": {"min": min(loads), "median": median(loads), "max": max(loads)} if loads else None,
        "bracket_counter_deltas": deltas,
        "strictly_in_offer_counter_deltas": counter_deltas(during),
        "samples_complete": len(during) >= 2 and len(page_sizes) == 1 and None not in page_sizes
        and monotonic and all(0 < gap < MAX_SAMPLE_GAP_US for gap in gaps),
    }


def epoch_us(value):
    return (datetime.fromisoformat(value) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)


def audit(arm):
    fixture = read_json(arm / "compact.json")
    duration, rate, offered, policy = (fixture[key] for key in ("duration_s", "rate", "offered", "tenant_policy"))
    if (duration, rate, offered, policy) != (1200, 1300, 1_560_000, 0):
        raise ValueError("expected 1,560,000 unthrottled offers at 1,300/s over 1,200 seconds")
    start = fixture["start_epoch_us"]
    end = start + duration * SECOND_US
    idle = preflight(arm)
    vm = paging(arm, start, end)
    apfs = read_json(arm / "compact.apfs.json")
    apfs_covers_offers = epoch_us(apfs["start_utc"]) <= start < end <= epoch_us(apfs["end_utc"])
    active_events = [event for event in apfs["events"] if start <= event["epoch_us"] < end]
    generator = read_json(arm / "generator.json")
    generator_passed = (generator["duration_s"], generator["rate"], generator["offered"], generator["outcomes"]) == (
        30, 1300, 39_000, {"OK": 39_000}
    )
    quiet = bool(fixture["clock_qualified"] and idle["qualified"] and vm["samples_complete"]
                 and vm["bracket_counter_deltas"]["Swapouts"] == 0
                 and apfs["capture_complete"] and apfs_covers_offers and not active_events)
    return {
        "quiet_host_qualified": quiet,
        "clock_qualified": fixture["clock_qualified"],
        "scheduled_offers": {"start_epoch_us": start, "end_epoch_us": end, "duration_s": duration,
                             "rate": rate, "offered": offered, "tenant_policy": policy},
        "native_outcomes": fixture["outcomes"],
        "generator_control": {"offered": generator["offered"], "outcomes": generator["outcomes"],
                              "passed": generator_passed},
        "quiet_preflight": idle,
        "host_paging": vm,
        "apfs_capture_complete": apfs["capture_complete"],
        "apfs_capture_covers_offers": apfs_covers_offers,
        "apfs_events_by_offer_interval": {
            "before": sum(event["epoch_us"] < start for event in apfs["events"]),
            "during": len(active_events),
            "after": sum(event["epoch_us"] >= end for event in apfs["events"]),
        },
        "active_apfs_events": active_events,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arm", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.arm), indent=2))
