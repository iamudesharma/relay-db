"""Capture existing Server-Timing headers on failed reads in a diagnostic arm."""

import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path
import re
import sys
import time

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts/phase16"))
import capacity

COUNTER = re.compile(r'\b(reader_refused|catalog_refused|reader_calls);desc="(\d+)"')


async def run(args):
    _, clock_id, _ = capacity.platform_clocks()
    overloads = []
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
            if status == 503:
                metrics = {key: int(value) for key, value in COUNTER.findall(header)}
                shard, _, _, _ = capacity.coordinates(i)
                overloads.append({"request": i, "shard": shard + 1, "status": status,
                                  "code": message.get("error", {}).get("code"),
                                  "counters": metrics, **trace})
            return status, message

    capacity.Client = ReadTimingClient
    case = argparse.Namespace(output=args.output, binary=args.binary, seconds=args.seconds,
                              rate=args.rate, backend="native", policy=0, records=32, shards=4,
                              group_us=0, adaptive_groups=True, wal_mode="compact",
                              timeline=True, trace_wal_stalls=True, verify_reopen=True)
    exit_code = await capacity.main(case)
    with args.output.with_suffix(".read-overloads.json").open("x") as stream:
        json.dump({"timing_coverage": timings, "overloads": overloads}, stream, indent=2)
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
