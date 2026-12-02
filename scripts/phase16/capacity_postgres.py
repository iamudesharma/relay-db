"""Run the archived workload driver against the PostgreSQL-backed app fixture."""
import argparse
import asyncio
from pathlib import Path

from capacity import main


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("rate", type=int)
    parser.add_argument("seconds", type=int)
    args = parser.parse_args()
    if not (1 <= args.rate <= 4800 and 1 <= args.seconds <= 30):
        parser.error("invalid diagnostic window")
    args.binary = Path(__file__).with_name("postgres_capacity_fixture.py")
    args.backend = "postgres"
    args.policy = 500
    asyncio.run(main(args))
