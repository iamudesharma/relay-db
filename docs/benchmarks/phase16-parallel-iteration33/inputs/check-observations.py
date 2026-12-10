"""Prove the packed representation round-trips the prior raw HTTP capture."""

import csv
import gzip
from pathlib import Path
import sys

from observation_rows import ObservationRows


def observations(path):
    with gzip.open(path, "rt", newline="") as stream:
        reader = csv.reader(stream)
        assert next(reader) == ["request", "write", "due_us", "issued_us", "sent_us", "done_us", "status", "outcome"]
        for i, write, due, issued, sent, done, status, code in reader:
            yield (int(i), int(write), int(due), int(issued), int(sent) if sent else None,
                   int(done) if done else None, int(status), code)


def main():
    source = Path(sys.argv[1])
    packed = ObservationRows(1_560_000)
    for row in observations(source):
        packed[row[0]] = row
    assert all(a == b for a, b in zip(packed, observations(source), strict=True))
    dropped = (0, 0, 0, 23_000, None, None, 0, "DRIVER_QUEUE_DROP")
    refused = (1, 1, 769, 854, 880, 14_000, 503, "OVERLOADED")
    small = ObservationRows(2)
    small[1] = refused
    small[0] = dropped
    assert list(small) == [dropped, refused]
    print("Verified exact field equality on 1,560,000 archived offers, plus queue drop and 503 samples.")


if __name__ == "__main__":
    main()
