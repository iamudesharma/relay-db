"""Check I24 sparse WAL captures for late arrivals after two-shard dispatch."""

import argparse
import collections
import gzip
import itertools
import json
from pathlib import Path


WAIT_NS = 2_000_000
GROUP_BYTES = 2 * 1024 * 1024
WINDOW_NS = 10_000_000_000


def reduce(capture):
    report = json.loads((capture / "compact.wal-stalls.json").read_text())
    if (not report["coverage"]["clock_qualified"]
            or report["coverage"]["trace_dropped_records"] != 0):
        raise ValueError("expected a qualified clock and a lossless sparse capture")
    start = report["coverage"]["start_active_ns"]
    misses = {
        row["index"] for row in report["ten_second_write_windows"]
        if row["missed_write_p99_target"]
    }
    with gzip.open(capture / "compact.native-trace.jsonl.gz", "rt") as stream:
        barriers = sorted(
            (event for line in stream if (event := json.loads(line))["kind"] == "wal"),
            key=lambda event: event["barrier_number"],
        )
    evidence = []
    for pair, following in itertools.pairwise(barriers):
        if len(pair["members"]) != 2:
            continue
        if following["barrier_number"] != pair["barrier_number"] + 1:
            continue
        pair_shards = {member["shard"] for member in pair["members"]}
        over_bytes = pair["bytes"] + following["bytes"] > GROUP_BYTES
        offset = pair["sync_started_ns"] - start
        deadline = pair["received_ns"] + WAIT_NS
        members = [
            {
                "shard": member["shard"],
                "transactions": member["transactions"],
                "queued_from_pair_observation_ns": member["queued_ns"] - pair["received_ns"],
                "queued_from_pair_dispatch_ns": member["queued_ns"] - pair["formed_ns"],
                "fits_window": (
                    not over_bytes
                    and member["shard"] not in pair_shards
                    and pair["formed_ns"] < member["queued_ns"] <= deadline
                ),
            } for member in following["members"]
        ]
        evidence.append({
            "pair_barrier": pair["barrier_number"],
            "next_barrier": following["barrier_number"],
            "pair_sync_start_offset_ns": offset,
            "pair_dwell_ns": pair["formed_ns"] - pair["received_ns"],
            "pair_sync_ns": pair["sync_finished_ns"] - pair["sync_started_ns"],
            "pair_shards": sorted(pair_shards),
            "pair_and_next_bytes": pair["bytes"] + following["bytes"],
            "next_members": members,
            "window_start_s": (offset // WINDOW_NS) * 10,
            "window_missed_target": offset // WINDOW_NS in misses,
        })

    def summarize(rows):
        found = collections.Counter(
            sum(member["fits_window"] for member in row["next_members"])
            for row in rows
        )
        both = sum(
            len(row["next_members"]) == 2
            and all(member["fits_window"] for member in row["next_members"])
            for row in rows
        )
        return {
            "consecutive_retained_examples": len(rows),
            "one_or_more_late_eligible_members": len(rows) - found[0],
            "both_members_of_next_pair_late_and_eligible": both,
        }

    return {
        "schema_version": 1,
        "window_ns": WAIT_NS,
        "window_origin": "coordinator observed first member of the first barrier",
        "interval": "strictly after first group dispatch through the original deadline",
        "sampling": "adjacent retained barrier numbers only; enriched for physical syncs over 16ms",
        "byte_eligibility": "exact total for both barriers; require 2MiB or less as a conservative upper bound",
        "workload_priority": "fixture realtime writes; no voice or bulk offers",
        "counts": {
            "all": summarize(evidence),
            "missed_windows": summarize([row for row in evidence if row["window_missed_target"]]),
            "740_to_750_s": summarize([row for row in evidence if row["window_start_s"] == 740]),
        },
        "examples": evidence,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    args = parser.parse_args()
    print(json.dumps(reduce(args.capture), indent=2))
