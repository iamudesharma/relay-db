"""Run an isolated serial workflow matrix with per-arm process resource usage."""
import argparse
import hashlib
import json
import os
import platform
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ARMS = (
    ("sqlite", "manual", 1),
    ("native", "automatic", 1),
    ("sqlite", "automatic", 1),
    ("native", "manual", 1),
    ("native", "manual", 4),
    ("sqlite", "automatic", 4),
    ("native", "automatic", 4),
    ("sqlite", "manual", 4),
)


def utc():
    return datetime.now(timezone.utc).isoformat()


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def host():
    return {"utc": utc(), "platform": platform.platform(), "load": os.getloadavg()}


def native_delta(item):
    earlier = item["storage_before"]["durability"]
    later = item["storage_after"]["durability"]
    if not earlier:
        return None
    before = {group["group"]: group for group in earlier}
    counters = ("transactions", "barriers", "prep_ns", "busy_ns", "queue_ns",
                "sync_ns", "append_ns", "dwell_ns", "checkpoint_ns", "appended_bytes")
    return {key: sum(group[key] - before[group["group"]][key] for group in later)
            for key in counters}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cycles", type=int, default=32)
    args = parser.parse_args()
    if args.cycles not in range(16, 129, 4):
        parser.error("cycles must be a multiple of four between 16 and 128")
    args.output.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    digest = sha256(binary)
    rows = []
    failures = False
    for engine, mode, shards in ARMS:
        name = f"{engine}-{mode}-{shards}"
        output = args.output / f"{name}.json"
        status = {"case": name, "binary": str(binary), "sha256": digest,
                  "cycles": args.cycles, "host_before": host()}
        with (args.output / f"{name}.stderr.log").open("x") as error, output.open("x") as raw:
            command = [str(binary), engine, mode, str(args.cycles), str(shards)]
            status["command"] = command
            process = subprocess.Popen(command, stdout=raw, stderr=error)
            _, result, usage = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(result)
        status.update({"host_after": host(), "exit": process.returncode,
                       "user_cpu_s": usage.ru_utime, "system_cpu_s": usage.ru_stime,
                       "peak_rss_bytes": usage.ru_maxrss * (1 if platform.system() == "Darwin" else 1024)})
        if process.returncode == 0:
            result = json.loads(output.read_text())
            status.update({key: result[key] for key in (
                "completed_jobs", "jobs_per_second", "latency_ms", "foreground_quiet",
                "foreground_mixed", "overload_retries", "conflict_retries", "reopen_verify_ms")})
            status["native_delta"] = native_delta(result)
        else:
            failures = True
        rows.append(status)
        print(json.dumps(status), flush=True)
    with (args.output / "matrix.json").open("x") as handle:
        json.dump(rows, handle, indent=2)
        handle.write("\n")
    return int(failures)


if __name__ == "__main__":
    raise SystemExit(main())
