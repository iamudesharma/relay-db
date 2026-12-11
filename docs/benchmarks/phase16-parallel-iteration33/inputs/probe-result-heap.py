"""Compare the stock and packed row stores at the historical burst's age."""

import argparse
import gc
import json
import resource
from statistics import median
from time import perf_counter_ns, process_time_ns

from observation_rows import ObservationRows, _ROW


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("store", choices=("tuple", "packed"))
    args = parser.parse_args()
    offers = 1_560_000
    filled = 979_000
    rows = [None] * offers if args.store == "tuple" else ObservationRows(offers)
    for i in range(filled):
        due = i * 1_000_000 // 1300
        rows[i] = (i, int(i % 5 == 0), due, due + 85, due + 113, due + 1600, 200, "OK")
    samples = []
    for _ in range(7):
        wall, cpu = perf_counter_ns(), process_time_ns()
        gc.collect(2)
        samples.append({"wall_ms": (perf_counter_ns() - wall) / 1e6,
                        "cpu_ms": (process_time_ns() - cpu) / 1e6})
    print(json.dumps({"store": args.store, "allocated_offer_slots": offers, "filled_rows": filled,
                      "packed_bytes_per_offer": _ROW.size if args.store == "packed" else None,
                      "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                      "full_collection_wall_ms_median": median(row["wall_ms"] for row in samples),
                      "full_collection_cpu_ms_median": median(row["cpu_ms"] for row in samples),
                      "full_collection_samples": samples}, indent=2))


if __name__ == "__main__":
    main()
