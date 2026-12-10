"""Capture existing Server-Timing headers on failed reads in a diagnostic arm."""

import argparse
import asyncio
import gc
from collections import Counter
import json
from pathlib import Path
import re
import sys
import time

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(1, str(REPO / "scripts/phase16"))
import capacity

COUNTER = re.compile(r'\b(reader_refused|catalog_refused|reader_calls);desc="(\d+)"')


async def run(args):
    _, clock_id, _ = capacity.platform_clocks()
    collection_started = None
    collections = []
    clock = lambda: time.clock_gettime_ns(clock_id)

    def measure_collection(phase, info):
        nonlocal collection_started
        if phase == "start":
            collection_started = clock()
        else:
            finished = clock()
            if collection_started is not None and finished - collection_started >= 500_000:
                collections.append({"start_active_ns": collection_started, "end_active_ns": finished,
                                    "generation": info["generation"]})
            collection_started = None

    overloads = []
    slow_reads = []
    timings = Counter()

    class ReadTimingClient(capacity.Client):
        async def request(self, token, i, op, *, timing=None, active_ns=None):
            if op["op"] != "get":
                return await super().request(token, i, op, timing=timing, active_ns=active_ns)
            trace = {}
            status, message = await super().request(
                token, i, op, timing=trace, active_ns=lambda: time.clock_gettime_ns(clock_id)
            )
            header = trace.get("server_timing", "")
            timings["reads_with_timing" if header else "reads_without_timing"] += 1
            wire_ns = trace["wire_received_active_ns"] - trace["wire_sent_active_ns"]
            if status == 503 or wire_ns >= 5_000_000:
                metrics = {key: int(value) for key, value in COUNTER.findall(header)}
                shard, _, _, _ = capacity.coordinates(i)
                row = {"request": i, "shard": shard + 1, "status": status,
                       "code": message.get("error", {}).get("code"), "counters": metrics, **trace}
                if status == 503:
                    overloads.append(row)
                if wire_ns >= 5_000_000:
                    slow_reads.append(row)
            return status, message

    capacity.Client = ReadTimingClient
    case = argparse.Namespace(output=args.output, binary=args.binary, seconds=args.seconds,
                              rate=args.rate, backend="native", policy=0, records=32, shards=4,
                              group_us=0, adaptive_groups=True, wal_mode="compact",
                              timeline=True, trace_wal_stalls=True, trace_writes=True, verify_reopen=True)
    gc.callbacks.append(measure_collection)
    try:
        exit_code = await capacity.main(case)
    finally:
        gc.callbacks.remove(measure_collection)
    with args.output.with_suffix(".gc-trace.json").open("x") as stream:
        json.dump(collections, stream)
    with args.output.with_suffix(".read-overloads.json").open("x") as stream:
        json.dump({"timing_coverage": timings, "overloads": overloads}, stream, indent=2)
    with args.output.with_suffix(".slow-reads.jsonl").open("x") as stream:
        for row in slow_reads:
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    return exit_code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--rate", type=int, default=1300)
    args = parser.parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
