#!/usr/bin/env python3
"""Collect sanitized, same-container APFS lifecycle events around an I24 run."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import re
import subprocess
import sys


EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SECOND = timedelta(seconds=1)
MICROSECOND = timedelta(microseconds=1)
CONTAINER = re.compile(r"disk[0-9]+")
MOUNT = re.compile(
    r"^apfs_log_op_with_proc:[0-9]+: (disk[0-9]+(?:s[0-9]+)*) "
    r"(mounting|mount-complete|unmounting|unmount-complete) volume\b"
)
SEAL = re.compile(
    r"^authapfs_seal_break:[0-9]+: (disk[0-9]+(?:s[0-9]+)*) "
    r"integrity protection will be disabled\b"
)
PROCESS = re.compile(
    r", requested by: ([^;()]+?) \(pid ([0-9]+)\)"
    r"(?:; parent: ([^;()]+?) \(pid ([0-9]+)\))?\s*$"
)
PHASES = {
    "mounting": "mount_start",
    "mount-complete": "mount_complete",
    "unmounting": "unmount",
    "unmount-complete": "unmount",
}
UPDATE_LABELS = {"MobileSoftwareUpdate", "com.apple.MobileSoftwareUpdate"}
PREVIEW_SECONDS = 120
PID_MATCH_US = 10_000_000


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("a timezone is required")
    return parsed.astimezone(timezone.utc)


def utc(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def log_command(container, start, end):
    # log show accepts whole seconds. The normalizer filters to the exact bounds.
    bounds = [value.strftime("%Y-%m-%d %H:%M:%S%z")
              for value in (start, end.replace(microsecond=0) + SECOND)]
    predicate = (
        'process == "kernel" AND '
        '(eventMessage BEGINSWITH "apfs_log_op_with_proc:" OR '
        'eventMessage BEGINSWITH "authapfs_seal_break:") '
        f'AND eventMessage CONTAINS "{container}"'
    )
    return ["/usr/bin/log", "show", "--info", "--style", "ndjson", "--no-pager",
            "--timezone", "UTC", "--start", bounds[0], "--end", bounds[1],
            "--predicate", predicate]


def normalize(text, container, start, end):
    device_pattern = re.compile(re.escape(container) + r"(?:s[0-9]+)*")
    events, update_pids = [], {}
    finished = False
    for line in text.splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        if finished or not isinstance(row, dict):
            raise ValueError("invalid log stream")
        if "finished" in row:
            finished = True
            continue
        message = row.get("eventMessage", "")
        mount = MOUNT.match(message)
        seal = SEAL.match(message)
        match = mount or seal
        if match is None or not device_pattern.fullmatch(match.group(1)):
            continue
        seen = timestamp(row["timestamp"])
        if not start <= seen <= end:
            continue
        device = match.group(1)
        phase = PHASES[mount.group(2)] if mount else "seal"
        epoch_us = (seen - EPOCH) // MICROSECOND
        actor = "unknown"
        parent_pid = None
        process = PROCESS.search(message)
        if process:
            requester, requester_pid, parent, pid = process.groups()
            requester = requester.rstrip(".")
            parent = parent.rstrip(".") if parent else None
            for label, identity in ((requester, requester_pid), (parent, pid)):
                if label in UPDATE_LABELS:
                    actor = "MobileSoftwareUpdate"
                    update_pids.setdefault((device, identity), []).append(epoch_us)
            if actor == "unknown" and requester == "mount_apfs":
                actor = "mount_apfs"
                if parent == "com.apple.Mobile":
                    parent_pid = pid
        events.append(({"epoch_us": epoch_us, "utc": utc(seen), "device": device,
                        "kind": phase, "actor": actor}, parent_pid))
    if not finished:
        raise ValueError("missing log footer")

    ambiguous_update = False
    for event, parent_pid in events:
        if parent_pid is None:
            continue
        matches = update_pids.get((event["device"], parent_pid), [])
        if any(abs(event["epoch_us"] - seen) <= PID_MATCH_US for seen in matches):
            event["actor"] = "MobileSoftwareUpdate"
            event["actor_evidence"] = "same_device_and_parent_pid"
        else:
            ambiguous_update = True
    records = sorted((event for event, _ in events), key=lambda event: event["epoch_us"])
    return records, ambiguous_update


def capture(container, start, end):
    result = {"apfs_container": container, "start_utc": utc(start), "end_utc": utc(end),
              "capture_complete": False, "events": []}
    try:
        log = subprocess.run(log_command(container, start, end), capture_output=True,
                             encoding="utf-8", timeout=90, check=False)
    except subprocess.TimeoutExpired:
        return {**result, "failure": "log_timeout"}
    except (OSError, UnicodeError):
        return {**result, "failure": "log_unavailable"}
    if log.returncode:
        reason = ("log_sandbox_denied" if "Cannot run while sandboxed" in log.stderr + log.stdout
                  else "log_command_failed")
        return {**result, "failure": reason, "exit_code": log.returncode}
    try:
        records, ambiguous = normalize(log.stdout, container, start, end)
    except (KeyError, TypeError, ValueError):
        return {**result, "failure": "invalid_or_incomplete_log_output"}
    return {**result, "capture_complete": True, "events": records,
            "unresolved_update_actor": ambiguous}


def power_source():
    try:
        read = subprocess.run(["/usr/bin/pmset", "-g", "batt"], capture_output=True,
                              encoding="utf-8", timeout=5, check=True)
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return "unknown"
    first = read.stdout.partition("\n")[0]
    return {"Now drawing from 'AC Power'": "ac",
            "Now drawing from 'Battery Power'": "battery"}.get(first, "unknown")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", required=True, help="APFS container such as disk3")
    parser.add_argument("--start-utc", help="ISO 8601 timestamp with an explicit offset")
    parser.add_argument("--end-utc", help="ISO 8601 timestamp with an explicit offset")
    parser.add_argument("--preflight", action="store_true",
                        help="report APFS activity from the last two minutes and power source")
    args = parser.parse_args()
    if not CONTAINER.fullmatch(args.container):
        parser.error("--container must be a disk identifier such as disk3")
    if args.preflight:
        if args.start_utc is not None or args.end_utc is not None:
            parser.error("--preflight cannot be combined with explicit timestamps")
        end = datetime.now(timezone.utc)
        start = end - PREVIEW_SECONDS * SECOND
    else:
        if args.start_utc is None or args.end_utc is None:
            parser.error("--start-utc and --end-utc are required without --preflight")
        try:
            start, end = timestamp(args.start_utc), timestamp(args.end_utc)
        except ValueError as exc:
            parser.error(str(exc))
        if start >= end:
            parser.error("--start-utc must precede --end-utc")
    result = capture(args.container, start, end)
    if args.preflight:
        result["power_source"] = power_source()
        recent_update = any(event["actor"] == "MobileSoftwareUpdate"
                            for event in result["events"])
        if recent_update:
            result["recent_update_mount"] = True
        elif result.get("unresolved_update_actor") or not result["capture_complete"]:
            result["recent_update_mount"] = None
        else:
            result["recent_update_mount"] = False
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["capture_complete"] else 1)


if __name__ == "__main__":
    main()
