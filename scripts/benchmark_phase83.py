#!/usr/bin/env python3
"""Run and resume serial Phase 8.3 open-loop comparisons."""

import argparse
import ctypes
import datetime
import json
import os
from pathlib import Path
import plistlib
import resource
import subprocess
import sys
import tempfile
import threading
import time

from benchmark_phase8_native import probe, sha256


ARMS = (
    ("sqlite-production", "runtime83", "sqlite", 0),
    ("sqlite-device", "runtime83-fullfsync", "sqlite", 0),
    ("native-independent", "runtime83", "native", 0),
    ("native-grouped", "runtime83-grouped", "native", 2),
    ("native-global", "runtime83-global", "native", 0),
)
DWELL_US = (0, 25, 50, 100, 250, 500, 1000, 2000)
SHARDS = (1, 2, 4, 8, 16, 32)


def case(arm, shards, seconds, rate, dwell=0, writers=4, schedule=1, cache=4096, dirty=1024,
         read_pct=80, batch=32):
    name, path, engine, width = arm
    return {
        "name": name, "shards": shards, "seconds": seconds, "rate": rate, "dwell_us": dwell,
        "group_width": width, "writers_per_shard": writers, "checkpoint_schedule": schedule,
        "clean_cache_pages": cache, "dirty_cache_pages": dirty,
        "command": ["mixed", path, engine, str(shards), str(seconds), "0", str(rate),
                    str(read_pct), "uniform", str(batch), "7204"],
    }


def matrix(suite, candidate=None, background_checkpoint=False):
    independent, grouped, global_wal = ARMS[2:]
    if suite == "smoke":
        return [case(arm, 4, 2, 400) for arm in ARMS]
    if suite == "qualification":
        return [case(arm, 4, 300, 1300, dwell=100) for arm in ARMS]
    if suite == "headline":
        return [case(arm, 4, 60, 1300, dwell=100) for arm in ARMS]
    if suite == "rates":
        return [case(arm, 4, 60, rate, dwell=100)
                for rate in (160, 400, 800, 1000, 1300, 1600, 2000, 2500) for arm in ARMS]
    if suite == "refine":
        return [case(arm, 4, 60, rate, dwell=100) for rate in (1100, 1200, 1400, 1800)
                for arm in (independent, grouped, global_wal)]
    if suite == "dwell":
        return [case(arm, 8, 5, rate, dwell=dwell) for rate in (160, 1300)
                for dwell in DWELL_US for arm in (grouped, global_wal)]
    if suite in ("shards", "fixed-per-shard", "fixed-total"):
        rows = []
        for shards in SHARDS:
            variants = [independent, global_wal]
            if suite == "shards":
                variants.extend((f"native-grouped-{width}", "runtime83-grouped", "native", width)
                                for width in (2, 4, 8) if width < shards)
            writers = 32 // shards if suite == "fixed-total" else 4
            rate = 1300 if suite != "fixed-per-shard" else 200 * shards
            rows.extend(case(arm, shards, 5, rate, dwell=100, writers=writers) for arm in variants)
        return rows
    if suite == "checkpoint":
        check = ("native-checkpoint-stress", "runtime83-checkpoint", "native", 0)
        overflow = ("native-overflow", "runtime83-overflow", "native", 0)
        return [case(check, 4, 30, 1300, schedule=s) for s in (0, 1)] + [
            case(overflow, 4, 30, 1300, schedule=1, batch=4),
            case(global_wal, 4, 30, 1300, dwell=100, read_pct=100),
        ]
    if suite == "soak":
        return [case(arm, 4, 600, 1300, dwell=100) for arm in ARMS]
    if suite == "memory":
        return [case(arm, shards, 600, 800 if shards == 4 else 1300, dwell=100, cache=cache, dirty=dirty)
                for shards in (4, 8) for cache, dirty in ((4096, 1024), (1024, 256))
                for arm in (independent, global_wal)]
    if suite == "component-profile":
        return [case(arm, shards, 60, rate, dwell=100, cache=cache, dirty=dirty)
                for arm, shards, rate in ((independent, 4, 800), (global_wal, 8, 1300))
                for cache, dirty in ((4096, 1024), (1024, 256))]
    if suite == "long-soak":
        return [case(global_wal, 8, 1200, 1300, dwell=1000, cache=1024, dirty=256)]
    if suite == "p99-tuning":
        return [
            {**case(global_wal, shards, 20, 1300, dwell=1000, cache=1024, dirty=256),
             "segment_mib": segment, "checkpoint_mib": checkpoint}
            for shards in (4, 8)
            for segment, checkpoint in ((16, 16), (32, 16), (64, 32), (64, 48))
        ]
    if suite == "p99-screen":
        return [
            {**case(global_wal, shards, 30, 1300, dwell=dwell, cache=1024, dirty=256),
             "segment_mib": segment, "checkpoint_mib": checkpoint}
            for shards, segment, checkpoint, dwell in (
                (4, 16, 16, 100), (4, 32, 16, 1000), (4, 64, 48, 1000),
                (8, 64, 32, 100), (8, 64, 32, 1000), (8, 64, 48, 1000),
                (16, 64, 32, 1000), (16, 64, 48, 1000),
            )
        ]
    if suite == "p99-checkpoints":
        return [
            {**case(global_wal, 4, 30, 1300, dwell=dwell, cache=1024, dirty=dirty),
             "segment_mib": 64, "checkpoint_mib": checkpoint}
            for checkpoint, dwell, dirty in (
                (64, 1000, 256), (64, 1000, 1024), (80, 1000, 1024),
                (96, 1000, 256), (96, 2000, 1024), (96, 2000, 2048),
            )
        ]
    if suite == "p99-background":
        return [
            {**case(global_wal, 4, 60, 1300, dwell=1000, cache=1024, dirty=dirty),
             "segment_mib": segment, "checkpoint_mib": checkpoint, "background_sync": 1}
            for segment, checkpoint, dirty in ((32, 16, 1024), (64, 32, 1024), (64, 48, 1024), (64, 64, 2048))
        ]
    if suite == "p99-dwell":
        return [
            {**case(global_wal, 4, 90, 1300, dwell=dwell, cache=1024, dirty=1024),
             "segment_mib": 64, "checkpoint_mib": 48, "background_sync": 1, "stream_observations": 1}
            for dwell in (1000, 2000, 3500, 5000)
        ]
    if suite == "p99-rotation":
        return [
            {**case(global_wal, 4, 120, 1300, dwell=5000, cache=1024, dirty=dirty),
             "segment_mib": segment, "checkpoint_mib": 48, "background_sync": 1, "stream_observations": 1}
            for segment, dirty in ((64, 1024), (128, 1024), (128, 2048))
        ]
    if suite == "p99-reuse":
        return [
            {**case(global_wal, 4, 120, 1300, dwell=dwell, cache=1024, dirty=1024),
             "segment_mib": 64, "checkpoint_mib": 48, "background_sync": 1, "stream_observations": 1}
            for dwell in (1000, 2000, 3500)
        ]
    if suite in ("p99-qualification", "p99-sustained", "p99-controls", "p99-long"):
        shards, segment, checkpoint, dwell, dirty = candidate
        if suite == "p99-controls":
            return [case(arm, shards, 300, 1300, cache=1024, dirty=dirty) for arm in ARMS[:3]]
        windows = {"p99-qualification": (300,), "p99-sustained": (600, 1200), "p99-long": (1200,)}[suite]
        rows = [
            {**case(global_wal, shards, seconds, 1300, dwell=dwell, cache=1024, dirty=dirty),
             "segment_mib": segment, "checkpoint_mib": checkpoint}
            for seconds in windows
        ]
        if background_checkpoint:
            for row in rows:
                row["background_sync"] = 1
        if suite == "p99-long":
            rows[0]["stream_observations"] = 1
        return rows
    raise ValueError(f"unknown suite {suite}")


def inputs():
    paths = {Path("Cargo.toml"), Path("Cargo.lock"), Path("rust-toolchain.toml"),
             Path("experiments/native-storage/Cargo.toml"), Path("experiments/native-storage/Cargo.lock"),
             Path(__file__).relative_to(Path.cwd().resolve()), Path("scripts/benchmark_phase8_native.py")}
    paths.update(Path("crates").glob("*/Cargo.toml"))
    paths.update(Path("crates").glob("*/src/**/*.rs"))
    experiment = Path("experiments/native-storage")
    paths.update(experiment.glob("examples/storage_lab/**/*.rs"))
    paths.update(experiment.glob("src/**/*.rs"))
    return {str(path): sha256(path) for path in sorted(paths)}


def host():
    record = {
        "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
        "model": probe("sysctl", "-n", "hw.model"),
        "architecture": os.uname().machine,
        "logical_cpus": os.cpu_count(),
        "physical_ram_bytes": probe("sysctl", "-n", "hw.memsize"),
        "os": probe("uname", "-srv"),
        "os_version": probe("sw_vers", "-productVersion"),
        "scratch_mount": probe("df", "-P", tempfile.gettempdir()),
        "page_cache": "OS cache is uncontrolled. Cases use fresh copies of closed seeded fixtures.",
        "host_load_1_5_15": os.getloadavg(),
    }
    if sys.platform == "darwin":
        power = probe("pmset", "-g", "batt")
        record["power"] = power.splitlines()[0] if power else None
        record["thermal"] = probe("pmset", "-g", "therm")
        if record["scratch_mount"]:
            device = record["scratch_mount"].splitlines()[-1].split()[0]
            details = probe("diskutil", "info", "-plist", device)
            if details:
                info = plistlib.loads(details.encode())
                record["storage"] = {k: info.get(k) for k in (
                    "FileSystemPersonality", "FilesystemType", "BusProtocol", "MediaName",
                    "SolidState", "Internal", "TotalSize")}
    elif Path("/proc/meminfo").exists():
        record["physical_ram_bytes"] = int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]) * 1024
        record["storage"] = probe("findmnt", "-T", tempfile.gettempdir(), "-n", "-o", "SOURCE,FSTYPE")
    return record


def make_sampler():
    if sys.platform == "darwin":
        class TaskInfo(ctypes.Structure):
            # Darwin SDK sys/proc_info.h, PROC_PIDTASKINFO.
            _fields_ = [(n, ctypes.c_uint64) for n in (
                "virtual_bytes", "resident_bytes", "total_user", "total_system",
                "threads_user", "threads_system")] + [(n, ctypes.c_int32) for n in (
                "policy", "faults", "pageins", "cow_faults", "messages_sent", "messages_received",
                "mach_syscalls", "unix_syscalls", "context_switches", "threads", "running_threads",
                "priority")]

        class ResourceInfo(ctypes.Structure):
            # Darwin SDK sys/resource.h, RUSAGE_INFO_V0.
            _fields_ = [("uuid", ctypes.c_uint8 * 16)] + [(n, ctypes.c_uint64) for n in (
                "user_time", "system_time", "idle_wakeups", "interrupt_wakeups", "pageins",
                "wired_bytes", "resident_bytes", "physical_footprint_bytes", "start_time", "exit_time")]

        libsystem = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        query = libsystem.proc_pidinfo
        query.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int)
        query.restype = ctypes.c_int
        usage_query = libsystem.proc_pid_rusage
        usage_query.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
        usage_query.restype = ctypes.c_int

        def darwin(pid):
            out = TaskInfo()
            size = ctypes.sizeof(out)
            if query(pid, 4, 0, ctypes.byref(out), size) != size:
                return {"sample_error": ctypes.get_errno()}
            sample = {n: getattr(out, n) for n, _ in out._fields_}
            usage = ResourceInfo()
            if usage_query(pid, 0, ctypes.byref(usage)) == 0:
                sample["physical_footprint_bytes"] = usage.physical_footprint_bytes
            else:
                sample["physical_footprint_error"] = ctypes.get_errno()
            return sample

        return darwin

    def linux(pid):
        try:
            fields = dict(line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines())
            result = {k: int(fields[k].split()[0]) for k in
                      ("VmRSS", "VmSize", "Threads", "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches")}
            result["resident_bytes"] = result.pop("VmRSS") * 1024
            result["virtual_bytes"] = result.pop("VmSize") * 1024
            return result
        except (OSError, KeyError, ValueError) as error:
            return {"sample_error": str(error)}

    return linux


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def run(binary, fixture_dir, config, sample, interval):
    parameters = {
        "GROUP_WIDTH": config["group_width"] or 2, "DWELL_US": config["dwell_us"],
        "WRITERS_PER_SHARD": config["writers_per_shard"], "SCHEDULE": config["checkpoint_schedule"],
        "CACHE_PAGES": config["clean_cache_pages"], "DIRTY_PAGES": config["dirty_cache_pages"],
        "READERS_PER_SHARD": 1, "SEGMENT_MIB": config.get("segment_mib", 16),
        "CHECKPOINT_MIB": config.get("checkpoint_mib", 16),
        "BACKGROUND_SYNC": config.get("background_sync", 0),
        "STREAM_OBSERVATIONS": config.get("stream_observations", 0),
    }
    env = {**os.environ, **{f"RELAY_BENCH_{name}": str(value) for name, value in parameters.items()},
           **config.get("environment", {}),
           "RELAY_BENCH_FIXTURES": str(fixture_dir)}
    timed = time.monotonic()
    started, load = utc(), os.getloadavg()
    observations = []
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as errors:
        error_output = subprocess.PIPE if config.get("stream_observations") else errors
        with subprocess.Popen([binary, *config["command"]], stdout=out, stderr=error_output, env=env) as child:
            captured_stderr = []
            receiver = None
            if child.stderr is not None:
                receiver = threading.Thread(target=lambda: captured_stderr.append(child.stderr.read()))
                receiver.start()
            next_sample = timed
            while True:
                pid, status, usage = os.wait4(child.pid, os.WNOHANG)
                if pid:
                    child.returncode = os.waitstatus_to_exitcode(status)
                    break
                now = time.monotonic()
                if now >= next_sample:
                    observations.append({"elapsed_ms": int((now - timed) * 1000), **sample(child.pid)})
                    next_sample = now + interval
                time.sleep(0.10)
            if receiver is None:
                errors.seek(0)
                captured_stderr.append(errors.read())
            else:
                receiver.join()
            stderr = captured_stderr[0].decode(errors="replace")
            if child.returncode:
                return {"type": "failure", "exit_code": child.returncode, "stderr": stderr}
        out.seek(0)
        result = json.load(out)
    if config.get("stream_observations"):
        prefix = "phase83_sample "
        runtime_samples = []
        other_stderr = []
        for line in stderr.splitlines(keepends=True):
            if line.startswith(prefix):
                runtime_samples.append(json.loads(line[len(prefix):]))
            else:
                other_stderr.append(line)
        samples = result["result"]["phase83_observations"]
        insert_at = next(index for index, row in enumerate(samples) if row["phase"] == "drained")
        if not runtime_samples:
            raise ValueError("no timed phase83 observations arrived from the child")
        samples[insert_at:insert_at] = runtime_samples
        stderr = "".join(other_stderr)
    return {**result, "started_utc": started, "completed_utc": utc(), "load_average_start": load,
            "load_average_end": os.getloadavg(), "sample_interval_seconds": interval,
            "process_samples": observations, "process_peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            "process_user_seconds": usage.ru_utime, "process_system_seconds": usage.ru_stime,
            "voluntary_context_switches": usage.ru_nvcsw, "involuntary_context_switches": usage.ru_nivcsw,
            "standard_error": stderr}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fixtures", type=Path, required=True)
    parser.add_argument("--suite", required=True, choices=("smoke", "headline", "qualification", "rates",
                        "refine", "dwell", "shards", "fixed-per-shard", "fixed-total", "checkpoint",
                        "soak", "memory", "long-soak", "component-profile", "p99-tuning", "p99-screen",
                        "p99-checkpoints", "p99-background", "p99-dwell", "p99-rotation", "p99-reuse", "p99-qualification", "p99-sustained",
                        "p99-controls", "p99-long"))
    parser.add_argument("--candidate", nargs=5, type=int,
                        metavar=("SHARDS", "SEGMENT_MIB", "CHECKPOINT_MIB", "DWELL_US", "DIRTY_PAGES"))
    parser.add_argument("--background-checkpoint", action="store_true")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--sample-interval", type=float, default=5.0)
    args = parser.parse_args()
    if args.repeats < 1 or not 0.1 <= args.sample_interval <= 60:
        parser.error("repeats and sample interval outside supported range")
    requires_candidate = args.suite in ("p99-qualification", "p99-sustained", "p99-controls", "p99-long")
    if requires_candidate != (args.candidate is not None):
        parser.error("--candidate is required only for qualification, sustained, and control reruns")
    if args.background_checkpoint and (not requires_candidate or args.suite == "p99-controls"):
        parser.error("--background-checkpoint requires a qualification or sustained candidate")
    if args.candidate is not None:
        shards, segment, checkpoint, dwell, dirty = args.candidate
        if shards not in SHARDS or not (1 <= segment <= 128 and 1 <= checkpoint <= 96
                                       and 0 <= dwell <= 5000 and 1 <= dirty <= 4096):
            parser.error("candidate falls outside supported shard counts or durability settings")
    keys = matrix(args.suite, args.candidate, args.background_checkpoint)
    binary = args.binary.resolve()
    env = {
        "type": "environment", "utc": utc(), "suite": args.suite, "repeats": args.repeats,
        "source_revision": probe("git", "rev-parse", "HEAD"),
        "source_files_sha256": inputs(), "binary_sha256": sha256(binary),
        "compiler": probe("rustc", "--version", "--verbose"), "build_profile": "release",
        "cpu_limit_seconds": resource.getrlimit(resource.RLIMIT_CPU)[0], "host": host(),
        "expected_cases": len(keys) * args.repeats,
    }
    if args.candidate is not None:
        env["candidate"] = args.candidate
        env["background_checkpoint"] = args.background_checkpoint
    completed = set()
    if args.resume:
        with args.output.open() as saved:
            header = json.loads(saved.readline())
            if any(header.get(key) != env.get(key) for key in ("candidate", "background_checkpoint")):
                parser.error("resume would mix different candidate settings")
            for name in ("suite", "repeats", "source_files_sha256", "binary_sha256"):
                if header[name] != env[name]:
                    parser.error(f"resume would mix different {name}")
            for line in saved:
                row = json.loads(line)
                if row["type"] == "mixed":
                    completed.add((row["trial"], row["case_index"]))
    args.fixtures.mkdir(parents=True, exist_ok=True)
    sample = make_sampler()
    with args.output.open("a" if args.resume else "x", buffering=1) as output:
        print(json.dumps({**env, "type": "resume"} if args.resume else env), file=output)
        for trial in range(1, args.repeats + 1):
            order = list(enumerate(keys))
            if trial % 2 == 0:
                order.reverse()
            for index, config in order:
                if (trial, index) in completed:
                    continue
                print(trial, config["name"], *config["command"], flush=True)
                result = run(binary, args.fixtures.resolve(), config, sample, args.sample_interval)
                print(json.dumps({**result, "trial": trial, "case_index": index, "configuration": config}), file=output)
                if result["type"] == "failure":
                    raise SystemExit(f"benchmark failed with exit code {result['exit_code']}")


if __name__ == "__main__":
    main()
