"""Run the archived fixed-arrival driver against an isolated HTTP control."""
import argparse
import asyncio
from pathlib import Path

import capacity


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("rate", type=int)
    parser.add_argument("seconds", type=int)
    parser.add_argument("--connections", type=int, choices=(16, 32, 64), default=64)
    args = parser.parse_args()
    if not (1 <= args.rate <= 10_000 and 1 <= args.seconds <= 120):
        parser.error("unsupported control window")
    args.backend = "transport"
    args.policy = 100
    capacity.WORKERS = args.connections
    asyncio.run(capacity.main(args))
