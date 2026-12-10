"""Decode or freeze a local RelayDB libc trace ring."""

import argparse
import json
import mmap
from pathlib import Path
import struct

HEADER = struct.Struct("<8s6IQQIIQ64x")
RECORD = struct.Struct("<QQQQQqqqIi")
FREEZE_OFFSET = 52
INCOMPLETE = 1 << 63
OPERATIONS = [
    "unknown", "fsync", "pread", "pwrite", "kevent", "kevent64",
    "read", "write", "send", "recv", "sendmsg", "recvmsg",
    "readv", "writev", "accept", "connect", "pthread_mutex_lock",
    "pthread_cond_wait", "pthread_cond_timedwait", "pthread_cond_timedwait_relative_np",
    "fcntl_fullfsync",
]


def inspect(data, left, right, minimum_ns, operation, thread):
    (magic, version, header_size, record_size, capacity, active_capacity, pid,
     origin_ns, total, used_active, frozen, dropped) = HEADER.unpack_from(data)
    if (magic, version, header_size, record_size) != (b"RELAYSC1", 1, HEADER.size, RECORD.size):
        raise ValueError("unsupported trace ring version or record layout")
    if len(data) != header_size + (capacity + active_capacity) * record_size:
        raise ValueError("trace ring size does not match its header")
    ring = header_size + active_capacity * record_size
    first = max(1, total - capacity + 1)

    def parse(offset, seq, live):
        row = RECORD.unpack_from(data, offset)
        stamp, entered, exited, tid, token, arg, count, result, op, error = row
        if not stamp or stamp & INCOMPLETE or (seq and stamp != seq) or not entered:
            return
        after_stamp = struct.unpack_from("<Q", data, offset)[0]
        if after_stamp != stamp:
            return
        if entered > right or (exited and exited < left):
            return
        if exited and exited - entered < minimum_ns:
            return
        name = OPERATIONS[op] if op < len(OPERATIONS) else str(op)
        if operation and name not in operation:
            return
        if thread and tid != thread and token != thread:
            return
        return {
            "kind": "active" if live else "call", "op": name, "start_ns": entered,
            "end_ns": exited or None, "duration_ns": exited - entered if exited else None,
            "tid": tid, "pthread": token, "argument": arg, "count": count,
            "result": result if exited else None, "error": error if exited else None,
        }

    def records():
        for seq in range(first, total + 1):
            offset = ring + ((seq - 1) % capacity) * record_size
            if row := parse(offset, seq, False):
                yield row
        for index in range(min(used_active, active_capacity)):
            if row := parse(header_size + index * record_size, 0, True):
                yield row

    return {
        "kind": "metadata", "origin_ns": origin_ns, "pid": pid, "records_produced": total,
        "first_possible_sequence": first, "retained_capacity": capacity,
        "registered_threads": used_active, "frozen": bool(frozen), "writer_dropped": dropped,
    }, records()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ring", type=Path)
    parser.add_argument("--after-ns", type=int, default=0)
    parser.add_argument("--before-ns", type=int, default=(1 << 64) - 1)
    parser.add_argument("--near-ns", type=int)
    parser.add_argument("--radius-ms", type=float, default=250)
    parser.add_argument("--minimum-us", type=float, default=0)
    parser.add_argument("--operation", action="append")
    parser.add_argument("--thread", type=int, help="kernel thread ID or legacy pthread token")
    parser.add_argument("--freeze", action="store_true")
    parser.add_argument("--header-only", action="store_true")
    args = parser.parse_args()
    left, right = args.after_ns, args.before_ns
    if args.near_ns is not None:
        radius = int(args.radius_ms * 1e6)
        left = max(left, args.near_ns - radius)
        right = min(right, args.near_ns + radius)
    with args.ring.open("r+b" if args.freeze else "rb") as file, mmap.mmap(
        file.fileno(), 0, access=mmap.ACCESS_WRITE if args.freeze else mmap.ACCESS_READ
    ) as data:
        if args.freeze:
            if data[:8] != b"RELAYSC1":
                raise ValueError("trace ring is not initialized")
            struct.pack_into("<I", data, FREEZE_OFFSET, 1)
        header, rows = inspect(data, left, right, args.minimum_us * 1000,
                               args.operation, args.thread)
        print(json.dumps(header, separators=(",", ":")))
        if not args.header_only:
            for row in sorted(rows, key=lambda value: value["start_ns"]):
                print(json.dumps(row, separators=(",", ":")))


if __name__ == "__main__":
    main()
