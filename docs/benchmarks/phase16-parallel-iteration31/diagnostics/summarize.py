"""Reconcile the frozen pressure diagnostic and the three historical read refusals."""

from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
HISTORY = HERE.parents[1] / "phase16-parallel-iteration30" / "quiet-repeat"


def read_json(path):
    return json.loads(path.read_bytes())


def pressure_run():
    capture = HERE / "frozen-i30-pressure-75s"
    fixture = read_json(capture / "compact.json")
    timing = read_json(capture / "compact.read-overloads.json")
    outcomes, refused = Counter(), {}
    with gzip.open(capture / "compact.csv.gz", "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            outcomes[row["outcome"]] += 1
            if row["status"] == "503":
                assert row["write"] == "0" and row["outcome"] == "OVERLOADED"
                refused[int(row["request"])] = row
    assert outcomes == fixture["outcomes"] and sum(outcomes.values()) == fixture["offered"]
    assert len(refused) == len(timing["overloads"])
    assert set(refused) == {row["request"] for row in timing["overloads"]}

    refusals = []
    for row in timing["overloads"]:
        raw = refused[row["request"]]
        assert row["status"] == 503 and row["code"] == "OVERLOADED"
        header = row["server_timing"]
        counters = dict(re.findall(r'\b(\w+);desc="(\d+)"', header))
        assert row["counters"] == {key: int(counters[key]) for key in row["counters"]}
        queue_ms = re.search(r"\breader_queue;dur=(\d+\.\d+)", header)
        assert queue_ms is not None
        refusals.append({
            "request": row["request"],
            "shard": row["shard"],
            "offer_us": int(raw["due_us"]),
            "post_dispatch_us": int(raw["done_us"]) - int(raw["sent_us"]),
            "reader_queue_ms": float(queue_ms[1]),
            **row["counters"],
        })
    return {
        **{key: fixture[key] for key in (
            "binary_sha256", "rate", "duration_s", "offered", "outcomes", "clock_qualified",
            "fixture_exit", "reopened_receipts", "expected_reopened_receipts",
        )},
        "timing_coverage": timing["timing_coverage"],
        "read_refusals": sorted(refusals, key=lambda row: row["request"]),
    }


def historical_run():
    fixture = read_json(HISTORY / "compact.json")
    prior = read_json(HISTORY / "residual.json")["iteration30"]
    refusals = prior["overload_responses"]
    active, epoch = fixture["start_active_ns"], fixture["start_epoch_us"]
    assert fixture["clock_qualified"] and len(refusals) == 3

    for row in refusals:
        assert row["status"] == 503 and row["operation"] == "read"
        row["post_dispatch_ns"] = row["response_offset_ns"] - row["dispatch_offset_ns"]
        row["retained_physical_wal"] = []
        row["overlapping_checkpoint_count"] = 0
    with gzip.open(HISTORY / "compact.native-trace.jsonl.gz", "rt") as stream:
        for event in map(json.loads, stream):
            is_wal = event["kind"] == "wal"
            if not is_wal and event.get("operation") != "background_checkpoint":
                continue
            start_key, end_key = (
                ("sync_started_ns", "sync_finished_ns") if is_wal else ("started_ns", "finished_ns")
            )
            start, end = event[start_key] - active, event[end_key] - active
            for row in refusals:
                overlap = min(end, row["response_offset_ns"]) - max(start, row["dispatch_offset_ns"])
                if overlap <= 0:
                    continue
                if is_wal:
                    row["retained_physical_wal"].append({
                        "barrier": event["barrier_number"],
                        "start_offset_ns": start,
                        "end_offset_ns": end,
                        "overlap_ns": overlap,
                    })
                else:
                    row["overlapping_checkpoint_count"] += 1

    first = min(row["dispatch_offset_ns"] for row in refusals) // 1000 + epoch
    last = max(row["response_offset_ns"] for row in refusals) // 1000 + epoch
    samples = list(map(json.loads, (HISTORY / "host-samples.jsonl").read_text().splitlines()))
    before = max((row for row in samples if row["epoch_us"] <= first), key=lambda row: row["epoch_us"])
    after = min((row for row in samples if row["epoch_us"] >= last), key=lambda row: row["epoch_us"])
    return {
        "had_server_timing": False,
        "repeat_window": next(row for row in prior["windows"] if row["start_s"] == 920),
        "read_refusals": refusals,
        "host_sample_bracket": {
            "start_offset_us": before["epoch_us"] - epoch,
            "end_offset_us": after["epoch_us"] - epoch,
            "page_size": after["page_size"],
            "swapouts_delta": after["Swapouts"] - before["Swapouts"],
            "pageins_delta": after["Pageins"] - before["Pageins"],
            "pageouts_delta": after["Pageouts"] - before["Pageouts"],
        },
    }


if __name__ == "__main__":
    print(json.dumps({"frozen_i30_pressure": pressure_run(), "iteration30_repeat": historical_run()}, indent=2))
