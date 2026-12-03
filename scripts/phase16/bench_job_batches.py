"""Run matched job-batch arms serially against one frozen embedded driver."""

import argparse
from datetime import datetime, timezone
import hashlib
from itertools import product
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time


def optional_command(*argv):
    try:
        return subprocess.check_output(argv, text=True, stderr=subprocess.DEVNULL, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None


def host():
    processes = optional_command("ps", "-axo", "comm=")
    known = {"cargo", "rustc", "clang", "cc", "ld", "relaydb", "phase16_jobs",
             "phase10_1_disk_vectors", "phase15_memory_scale", "phase16_document_query"}
    running = (sorted(Path(name.strip()).name for name in processes.splitlines()
                      if Path(name.strip()).name in known) if processes is not None else None)
    return {
        "utc": datetime.now(timezone.utc).isoformat(), "platform": platform.platform(),
        "logical_cpus": os.cpu_count(), "loadavg": os.getloadavg(), "known_processes": running,
        "vm_stat": optional_command("vm_stat"), "swap": optional_command("sysctl", "vm.swapusage"),
        "free_bytes": shutil.disk_usage(Path.cwd()).free,
    }


def execute(argv, stdout, stderr):
    start = time.monotonic()
    with stdout.open("xb") as reply, stderr.open("xb") as error:
        with subprocess.Popen(argv, stdout=reply, stderr=error) as child:
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
    return {
        "exit": child.returncode, "wall_seconds": time.monotonic() - start,
        "user_cpu_seconds": usage.ru_utime, "system_cpu_seconds": usage.ru_stime,
        "max_rss_bytes": usage.ru_maxrss * (1 if platform.system() == "Darwin" else 1024),
        "block_inputs": usage.ru_inblock, "block_outputs": usage.ru_oublock,
    }


def total_delta(data, table, metric, *path):
    def read(row):
        if table == "queue":
            row = row[1]
        for part in path:
            row = row[part]
        return row[metric]

    return sum(read(row) for row in data["after"][table]) - sum(
        read(row) for row in data["before"][table]
    )


def summarize(sample, capture):
    data = json.loads(capture.read_text())
    latencies = data["latency_ms"]
    native = data["backend"] == "native"
    domain_delta = lambda field: total_delta(data, "domains", field) if native else None
    return {
        **{key: data[key] for key in (
            "backend", "batch_size", "workers", "active_shards", "configured_shards", "jobs",
            "completed_per_second", "job_transitions_per_second", "acknowledged_write_calls",
            "overload_retries", "conflict_retries", "recovery_probe",
        )},
        "p95_ms": {key: entry["p95"] if entry is not None else None for key, entry in latencies.items()},
        "max_rss_bytes": sample["max_rss_bytes"],
        "logical_file_growth_bytes": data["logical_file_bytes_after"] - data["logical_file_bytes_before"],
        "scheduler_groups": total_delta(data, "queue", "scheduler_groups", "document_groups"),
        "storage_requests": total_delta(data, "queue", "scheduler_requests", "document_groups"),
        "native_barriers": domain_delta("barriers"),
        "native_transactions": domain_delta("transactions"),
        "native_sync_ns": domain_delta("sync_ns"),
        "native_append_ns": domain_delta("append_ns"),
        "native_dwell_ns": domain_delta("dwell_ns"),
        "native_queue_wait_ns": domain_delta("queue_wait_ns"),
        "native_coordinator_busy_ns": domain_delta("coordinator_busy_ns"),
        "native_wal_appended_bytes": domain_delta("bytes"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rows", type=int, default=256)
    parser.add_argument("--sizes", type=int, nargs="+", choices=[1, 4, 8], default=[1, 4, 8])
    parser.add_argument("--workers", type=int, nargs="+", choices=[1, 2, 4, 8, 16], default=[1, 2, 4, 8, 16])
    parser.add_argument("--shards", type=int, nargs="+", choices=[1, 4], default=[1, 4])
    opts = parser.parse_args()
    if not 32 <= opts.rows <= 1024 or any(opts.rows % count for count in opts.workers):
        parser.error("specify 32–1024 jobs evenly divided among workers")
    if any(len(values) != len(set(values)) for values in (opts.sizes, opts.workers, opts.shards)):
        parser.error("supply each setting once")
    opts.output.mkdir(parents=True)
    binary = opts.binary.resolve(strict=True)
    with binary.open("rb") as stream:
        sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    all_passed = True
    summaries = []
    with (opts.output / "processes.jsonl").open("x", buffering=1) as ledger:
        for index, (shards, workers, batch) in enumerate(product(opts.shards, opts.workers, opts.sizes)):
            backends = ("sqlite", "native") if index % 2 == 0 else ("native", "sqlite")
            for backend in backends:
                case = f"{backend}-b{batch}-w{workers}-s{shards}"
                before = host()
                if before["known_processes"] is None or before["known_processes"]:
                    raise SystemExit(f"cannot establish an isolated arm for {case}")
                command = [str(binary), backend, str(opts.rows), "--batches", str(batch), str(workers), str(shards)]
                capture = opts.output / f"{case}.jsonl"
                result = execute(command, capture, opts.output / f"{case}.stderr.log")
                print(json.dumps({"case": case, "command": command, "binary_sha256": sha256,
                                  "host_before": before, "host_after": host(), **result}), file=ledger)
                print(case, result["exit"], flush=True)
                all_passed &= result["exit"] == 0
                if result["exit"] == 0:
                    summaries.append({"case": case, **summarize(result, capture)})
    with (opts.output / "summary.json").open("x") as output:
        json.dump(summaries, output, indent=2)
        output.write("\n")
    with binary.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
            raise SystemExit("driver changed while evidence was captured")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
