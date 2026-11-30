#!/usr/bin/env python3
"""Run RelayDB storage cases serially and append one JSON object per observation."""
import argparse
import itertools
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import threading
import time

SHARDS = (1, 2, 4, 8, 16, 32)
RATIOS = (99, 95, 90, 80, 50, 20, 0)
PATTERNS = ("uniform", "hot-key", "skewed-tenant")


def probe(*command):
    try:
        return subprocess.check_output(command, text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def disk_description(device):
    if not device:
        return None
    result = probe("diskutil", "info", device)
    include = {"Device Identifier", "Device / Media Name", "Protocol", "Disk Size",
               "File System Personality", "Solid State", "Internal"}
    pairs = (line.strip().partition(":") for line in (result or "").splitlines())
    return {key: value.strip() for key, _, value in pairs if key in include} or None


def device_mib(device):
    result = probe("iostat", "-Id", device) if device else None
    return float(result.splitlines()[-1].split()[-1]) if result else None


def run(binary, args, device):
    with subprocess.Popen([str(binary), *map(str, args)], stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as process:
        samples, markers, errors = [], {}, []
        started, ended = threading.Event(), threading.Event()
        interval_markers = args[0] in ("voice", "mixed")
        if not interval_markers:
            started.set()

        def watch():
            for line in process.stderr:
                label = line.strip()
                if label in ("measurement_start", "measurement_end"):
                    markers[label] = (time.monotonic(), device_mib(device))
                    (started if label == "measurement_start" else ended).set()
                else:
                    errors.append(label)
            ended.set()
            started.set()

        def sample():
            started.wait()
            while not ended.is_set():
                reading = probe("ps", "-o", "rss=,%cpu=", "-p", str(process.pid))
                if reading:
                    rss, cpu = map(float, reading.split())
                    samples.append((rss * 1024, cpu))
                ended.wait(1)

        observers = [threading.Thread(target=work) for work in (watch, sample)]
        for observer in observers:
            observer.start()
        output = process.stdout.read()
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
        for observer in observers:
            observer.join()
    if process.returncode:
        raise RuntimeError(f"{args} exited {process.returncode}: {' '.join(errors)}")
    result = json.loads(output)
    first = markers.get("measurement_start")
    last = markers.get("measurement_end")
    result["host_observations"] = {
        "rss_median_bytes": statistics.median(row[0] for row in samples) if samples else None,
        "rss_peak_sample_bytes": max(row[0] for row in samples) if samples else None,
        "rss_peak_child_bytes": usage.ru_maxrss if os.uname().sysname == "Darwin" else usage.ru_maxrss * 1024,
        "cpu_percent_median_sample": statistics.median(row[1] for row in samples) if samples else None,
        "cpu_seconds_for_child": usage.ru_utime + usage.ru_stime,
        "process_samples": len(samples),
        "sample_region": "measurement interval" if interval_markers else "whole child process",
        "whole_device_total_mib_per_second":
            (last[1] - first[1]) / (last[0] - first[0])
            if first and last and first[1] is not None and last[1] is not None else None,
    }
    return result


def cases(options, trial):
    engines = ("sqlite", "redb")[::(-1 if trial % 2 else 1)]
    seed = 7100 + trial
    if options.suite == "reads":
        for engine in engines:
            yield "read", engine, 100_000, seed
        return
    if options.suite == "profile":
        for engine in engines:
            yield "batch", engine, 32, seed
        return
    if options.suite == "voice":
        for clients in (100, 500, 1000, 5000, 10000):
            yield "voice", clients
        return
    if options.suite == "full":
        matrix = itertools.product((60, 300), SHARDS, RATIOS, PATTERNS)
    elif options.suite == "sustained":
        matrix = ((seconds, options.shards, options.read_pct, options.pattern) for seconds in options.durations)
    elif options.suite == "runtime":
        matrix = ((options.durations[0], count, 80, "uniform") for count in SHARDS)
        engines = ("sqlite",)
    elif options.suite == "scaling":
        matrix = ((3, count, 50, "uniform") for count in SHARDS)
    else:
        matrix = ((1, 2, ratio, pattern) for ratio, pattern in itertools.product(RATIOS, PATTERNS))
    path = "runtime" if options.suite == "runtime" else "native"
    for seconds, shards, reads, pattern in matrix:
        for engine in engines:
            yield "mixed", path, engine, shards, seconds, 0, options.rate, reads, pattern, 32, seed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--suite", required=True,
                        choices=("profile", "reads", "scaling", "patterns", "sustained", "full", "runtime", "voice"))
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--durations", type=int, nargs="+", default=[60, 300])
    parser.add_argument("--rate", type=int, default=4000)
    parser.add_argument("--shards", type=int, default=4, choices=SHARDS, help="sustained suite")
    parser.add_argument("--read-pct", type=int, default=80, choices=RATIOS, help="sustained suite")
    parser.add_argument("--pattern", default="uniform", choices=PATTERNS, help="sustained suite")
    parser.add_argument("--device", help="macOS iostat device, such as disk0")
    opts = parser.parse_args()
    if opts.repetitions < 1:
        parser.error("repetitions must be positive")
    with opts.output.open("x", buffering=1) as output:
        scratch = os.environ.get("TMPDIR", "/tmp")
        filesystem = probe("df", "-P", scratch)
        volume = filesystem.splitlines()[-1].split()[0] if filesystem else None
        uname = os.uname()
        digest = probe("shasum", "-a", "256", str(opts.binary.resolve()))
        metadata = {
            "type": "environment", "suite": opts.suite,
            "kernel": {"system": uname.sysname, "release": uname.release, "machine": uname.machine},
            "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
            "hardware_model": probe("sysctl", "-n", "hw.model"),
            "logical_cpus": os.cpu_count(), "memory_bytes": probe("sysctl", "-n", "hw.memsize"),
            "os_version": probe("sw_vers", "-productVersion"), "scratch": scratch,
            "scratch_filesystem": filesystem,
            "devices": disk_description(opts.device),
            "storage_free_bytes_start": shutil.disk_usage(scratch).free,
            "versions": json.loads(probe(str(opts.binary.resolve()), "versions") or "{}"),
            "scratch_volume": disk_description(volume),
            "rustc_on_runner_path": probe("rustc", "--version"),
            "binary_sha256": digest.split()[0] if digest else None,
            "duration_selection": opts.durations,
            "rate": opts.rate, "repetitions": opts.repetitions,
        }
        output.write(json.dumps(metadata) + "\n")
        for trial in range(opts.repetitions):
            for args in cases(opts, trial):
                result = run(opts.binary.resolve(), args, opts.device)
                result.update(trial=trial, command=args)
                output.write(json.dumps(result) + "\n")
                print(trial, *args, flush=True)


if __name__ == "__main__":
    main()
