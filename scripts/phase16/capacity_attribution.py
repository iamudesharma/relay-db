"""Attribute archived fixed-arrival capacity results without replaying the workload."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
import gzip
from hashlib import file_digest
from itertools import groupby
import json
import math
from pathlib import Path


ARMS = ("generator", "postgres", "sqlite")
OPERATIONS = ("read", "write")
FAILURES = ("SCHEDULING_MISS", "DRIVER_QUEUE_DROP", "OVERLOADED")
IN_WINDOW = "OK_IN_WINDOW"
DRAIN = "OK_DRAIN"


@dataclass(frozen=True, slots=True)
class Offer:
    request: int
    op: str
    due: int
    issued: int
    sent: int | None
    done: int | None
    status: int
    outcome: str

    def group(self, end):
        if self.outcome == "OK":
            return IN_WINDOW if self.done <= end else DRAIN
        return self.outcome


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def load(path):
    def optional(value):
        return int(value) if value else None

    with gzip.open(path, "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            assert row["write"] in ("0", "1")
            yield Offer(
                int(row["request"]), OPERATIONS[int(row["write"])], int(row["due_us"]),
                int(row["issued_us"]), optional(row["sent_us"]), optional(row["done_us"]),
                int(row["status"]), row["outcome"],
            )


def distribution(values):
    values = sorted(values)
    if not values:
        return {"samples": 0}
    return {"samples": len(values), "min": values[0], "max": values[-1], **{
        f"p{p}": values[math.ceil(len(values) * p / 100) - 1] for p in (50, 95, 99)
    }}


def interval_counter(intervals):
    intervals = list(intervals)
    starts = sorted(begin for begin, _ in intervals)
    finishes = sorted(end for _, end in intervals)
    strict_starts = sorted(begin for begin, end in intervals if begin < end)
    strict_finishes = sorted(end for begin, end in intervals if begin < end)

    def bounds(time):
        # Same-microsecond events have unknown ordering. The lower bound omits
        # both boundaries and the upper includes both.
        return (bisect_left(strict_starts, time) - bisect_right(strict_finishes, time),
                bisect_right(starts, time) - bisect_left(finishes, time))

    return bounds


def responded_timing(offers, end):
    return {
        "end_to_end_us": distribution(row.done - row.due for row in offers),
        "generator_lateness_us": distribution(row.issued - row.due for row in offers),
        "client_queue_us": distribution(row.sent - row.issued for row in offers),
        "client_worker_us": distribution(row.done - row.sent for row in offers),
        "after_window_us": distribution(row.done - end for row in offers if row.done > end),
    }


def categories(offers, end):
    counts = defaultdict(Counter)
    for row in offers:
        counts[row.op][row.group(end)] += 1
    return {op: dict(counts[op]) for op in OPERATIONS}


def cooccurrence(bins):
    return {
        "bins_by_outcome": {kind: sum(bin_[kind] > 0 for bin_ in bins) for kind in FAILURES},
        "miss_and_drop_bins": sum(
            min(bin_["SCHEDULING_MISS"], bin_["DRIVER_QUEUE_DROP"]) > 0 for bin_ in bins
        ),
        "drop_and_overload_bins": sum(
            min(bin_["DRIVER_QUEUE_DROP"], bin_["OVERLOADED"]) > 0 for bin_ in bins
        ),
        "miss_and_overload_bins": sum(
            min(bin_["SCHEDULING_MISS"], bin_["OVERLOADED"]) > 0 for bin_ in bins
        ),
    }


def attribution(arm, rows, config, window_us, bins_out, bursts_out):
    rate = config["rate"]
    end = config["duration_s"] * 1_000_000
    late = config["lateness_limit_us"]
    capacity = config["queue_limit"]
    workers = config["workers"]
    assert len(rows) == config["offered"] == rate * config["duration_s"]
    for i, row in enumerate(rows):
        assert i == row.request and row.due == i * 1_000_000 // rate
        if row.outcome in ("SCHEDULING_MISS", "DRIVER_QUEUE_DROP"):
            assert row.sent is None and row.done is None and row.status == 0
            assert (row.issued - row.due > late) == (row.outcome == "SCHEDULING_MISS")
        else:
            assert row.issued <= row.sent <= row.done
            assert row.issued - row.due <= late
            if row.outcome == "OK":
                assert row.status == (0 if arm == "generator" else 200)
    assert all(a.issued <= b.issued for a, b in zip(rows, rows[1:]))
    assert Counter(row.outcome for row in rows) == config["outcomes"]
    assert sum(row.group(end) == IN_WINDOW for row in rows) == config["in_window"]
    assert sum(row.group(end) == DRAIN for row in rows) == config["drain_ok"]

    dispatched = [row for row in rows if row.sent is not None]
    assert len(dispatched) == config["dispatched"]
    queued = interval_counter((row.issued, row.sent) for row in dispatched)
    active = interval_counter((row.sent, row.done) for row in dispatched)
    relative_bins = [Counter() for _ in range(math.ceil(end / window_us))]
    issue_bins = [Counter() for _ in relative_bins]
    for index, batch in groupby(rows, key=lambda row: row.due // window_us):
        rows_in_bin = list(batch)
        counts = relative_bins[index]
        counts.update(row.group(end) for row in rows_in_bin)
        successes = [row for row in rows_in_bin if row.group(end) == IN_WINDOW]
        bins_out.write(json.dumps({
            "arm": arm, "due_start_us": index * window_us,
            "due_until_us_exclusive": min((index + 1) * window_us, end),
            "offered": len(rows_in_bin), "counts": dict(counts),
            "by_operation": categories(rows_in_bin, end),
            "success_queue_us": distribution(row.sent - row.issued for row in successes),
            "success_client_worker_us": {
                op: distribution(row.done - row.sent for row in successes if row.op == op)
                for op in OPERATIONS
            },
        }, sort_keys=True) + "\n")

    failures = {kind: [] for kind in FAILURES}
    for row in rows:
        if row.outcome in failures:
            failures[row.outcome].append(row)
            # Overload decisions are observed at response completion. Earlier
            # server decision times and reasons are absent in this capture.
            time = row.done if row.outcome == "OVERLOADED" else row.issued
            index = time // window_us
            if 0 <= index < len(issue_bins):
                issue_bins[index][row.outcome] += 1

    bursts = defaultdict(list)
    for label, run in groupby(rows, key=lambda row: row.outcome):
        if label not in failures:
            continue
        burst = list(run)
        first, last = burst[0], burst[-1]
        record = {
            "arm": arm, "outcome": label, "count": len(burst),
            "first_request": first.request, "last_request": last.request,
            "start_due_us": first.due, "last_due_us": last.due,
            "start_issued_us": first.issued, "last_issued_us": last.issued,
            "max_lateness_us": max(row.issued - row.due for row in burst),
        }
        bursts[label].append(record)
        bursts_out.write(json.dumps(record, sort_keys=True) + "\n")

    def occupancy(offers, bounds, limit):
        pairs = []
        for row in offers:
            lower, upper = bounds(row.issued)
            pairs.append((lower, min(upper, limit)))
        assert all(0 <= a <= b <= limit for a, b in pairs)
        return {
            "samples": len(pairs),
            "definitely_saturated": sum(a == limit for a, _ in pairs),
            "possibly_saturated": sum(b == limit for _, b in pairs),
            "lower_counts": dict(sorted(Counter(a for a, _ in pairs).items())),
            "upper_counts": dict(sorted(Counter(b for _, b in pairs).items())),
        }

    failure_context = {}
    for label, offers in failures.items():
        queue = occupancy(offers, queued, capacity)
        if label == "DRIVER_QUEUE_DROP":
            assert queue["possibly_saturated"] == len(offers)
        failure_context[label] = {
            "lateness_us": distribution(row.issued - row.due for row in offers),
            "queued_at_issue": queue,
            "active_at_issue": occupancy(offers, active, workers),
            "contiguous_bursts": len(bursts[label]),
            "largest_bursts": sorted(bursts[label], key=lambda run: -run["count"])[:5],
            "after_window_responses": sum(row.done is not None and row.done > end for row in offers),
        }

    def writer(key):
        def sum_shards(phase):
            return sum(shard.get(key, 0) for _, shard in config[phase])
        return sum_shards("writer_after") - sum_shards("writer_before")

    return {
        "rate": rate, "duration_us": end, "offered": len(rows),
        "dispatched": len(dispatched), "driver_queue_limit": capacity,
        "driver_workers": workers, "lateness_limit_us": late,
        "driver_observed_queue_peak": config["queue_peak"],
        "generator_cpu_seconds": config["generator_cpu_seconds"],
        "counts_by_operation": categories(rows, end),
        "failure_context": failure_context,
        "due_bin_cooccurrence": cooccurrence(relative_bins),
        "observed_issue_or_response_bin_cooccurrence": cooccurrence(issue_bins),
        "response_status_by_outcome": {
            kind: dict(Counter(row.status for row in rows if row.outcome == kind))
            for kind in sorted(config["outcomes"])
        },
        "reply_timing": {
            op: {group: responded_timing([
                row for row in dispatched if row.op == op and row.group(end) == group
            ], end) for group in (IN_WINDOW, DRAIN, "OVERLOADED")}
            for op in OPERATIONS
        },
        "writer_counter_deltas": {
            key: writer(key) for key in
            ("admitted", "rejected", "byte_budget_rejected", "expired_before_execution")
        } if config.get("writer_after") else None,
    }, {
        "failed_request_ids": {row.request for row in rows if row.outcome in FAILURES},
        "failed_due_bins": {
            i for i, counts in enumerate(relative_bins) if any(counts[kind] for kind in FAILURES)
        },
    }


def main(capture, output, window_us):
    output.mkdir(parents=True, exist_ok=True)
    report = {"bin_width_us": window_us, "captures": {}, "arms": {}}
    matched = None
    failures = {}
    with (
        (output / "due-bins.jsonl").open("x") as bins,
        (output / "failure-bursts.jsonl").open("x") as bursts,
    ):
        for arm in ARMS:
            raw, descriptor = capture / f"{arm}.csv.gz", capture / f"{arm}.json"
            config = json.loads(descriptor.read_text())
            rows = list(load(raw))
            shape = [(row.due, row.op) for row in rows]
            if matched is None:
                matched = shape
            else:
                assert shape == matched
            report["captures"][arm] = {
                "capture_sha256": digest(raw), "descriptor_sha256": digest(descriptor),
                "binary_sha256": config["binary_sha256"],
            }
            report["arms"][arm], failures[arm] = attribution(
                arm, rows, config, window_us, bins, bursts
            )
    report["separate_run_overlap"] = {
        key: len(postgres & failures["sqlite"][key])
        for key, postgres in failures["postgres"].items()
    }
    with (output / "summary.json").open("x") as dest:
        json.dump(report, dest, sort_keys=True, indent=2)
        dest.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--bin-width-us", type=int, default=100_000)
    args = parser.parse_args()
    if not 1_000 <= args.bin_width_us <= 1_000_000:
        parser.error("bin width must be between 1 and 1,000 milliseconds")
    main(args.capture, args.output, args.bin_width_us)
