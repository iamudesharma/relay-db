"""Run the fixed-arrival driver with isolated HTTP connection reuse controls."""

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path

import capacity
from capacity_attribution import attribution, load


class CountedClient(capacity.Client):
    attempts = 0
    opened = 0

    async def open(self):
        CountedClient.attempts += 1
        await super().open()
        CountedClient.opened += 1


class FreshConnection(CountedClient):
    async def request(self, token, i, op):
        try:
            return await super().request(token, i, op)
        finally:
            self.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("mode", choices=("generator", "keepalive", "fresh"))
    parser.add_argument("rate", type=int)
    parser.add_argument("seconds", type=int)
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    if (args.mode == "generator") != (args.binary is None) or not (
        1 <= args.rate <= 10_000 and 1 <= args.seconds <= 120
    ):
        parser.error("invalid schedule or transport fixture binary")
    args.backend = "generator" if args.mode == "generator" else "transport"
    args.policy = 100
    capacity.Client = FreshConnection if args.mode == "fresh" else CountedClient
    asyncio.run(capacity.main(args))
    descriptor = args.output.with_suffix(".json")
    config = json.loads(descriptor.read_text())
    rows = list(load(args.output.with_suffix(".csv.gz")))
    with (
        args.output.with_suffix(".due-bins.jsonl").open("x") as bins,
        args.output.with_suffix(".bursts.jsonl").open("x") as bursts,
    ):
        report, _ = attribution(args.mode, rows, config, 100_000, bins, bursts)
    shape = sha256()
    for row in rows:
        shape.update(f"{row.request}:{row.due}:{row.op}\n".encode())
    report["schedule_sha256"] = shape.hexdigest()
    with args.output.with_suffix(".attribution.json").open("x") as capture:
        json.dump(report, capture, indent=2, sort_keys=True)
    with args.output.with_suffix(".connections.json").open("x") as capture:
        json.dump({"mode": args.mode, "attempts": CountedClient.attempts,
                   "opened": CountedClient.opened}, capture, indent=2)


if __name__ == "__main__":
    main()
