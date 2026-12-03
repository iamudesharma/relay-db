#!/usr/bin/env python3
"""Run raw and compact native WAL against matched synthetic payloads."""

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

from benchmark_phase8_native import probe, sha256


CORPORA = (
    "repetitive-json", "structured-json", "voice-transcript", "product-description",
    "graph-records", "embedding-384", "embedding-768", "embedding-1536", "embedding-3072",
    "random-binary", "precompressed-zlib",
)


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def environment(binary, corpora, batches, repeats, seed):
    sources = {
        Path("rust-toolchain.toml"), Path("Cargo.lock"), Path("Cargo.toml"),
        Path("experiments/native-storage/Cargo.lock"), Path("experiments/native-storage/Cargo.toml"),
        Path("experiments/native-storage/examples/phase85_compression.rs"),
        Path("scripts/benchmark_phase8_native.py"), Path("scripts/benchmark_phase85_compression.py"),
    }
    for crate in ("relay-storage-native", "relay-core"):
        root = Path("crates") / crate
        sources.add(root / "Cargo.toml")
        sources.update((root / "src").rglob("*.rs"))
    return {
        "type": "environment", "captured_utc": utc(), "checkout_head": probe("git", "rev-parse", "HEAD"),
        "worktree_dirty": bool(probe("git", "status", "--porcelain")),
        "compiler": probe("rustc", "--version", "--verbose"), "cargo": probe("cargo", "--version"),
        "host": probe("uname", "-srv"), "cpu": probe("sysctl", "-n", "machdep.cpu.brand_string"),
        "logical_cpus": os.cpu_count(), "ram_bytes": probe("sysctl", "-n", "hw.memsize"),
        "scratch_mount": probe("df", "-P", tempfile.gettempdir()), "load_average_at_start": os.getloadavg(),
        "binary_sha256": sha256(binary), "source_sha256": {str(p): sha256(p) for p in sorted(sources)},
        "corpora": corpora, "batches": batches, "repeats": repeats, "seed": seed,
        "cache_control": "fresh roots, native validation scan precedes reopen, OS page cache uncontrolled",
    }


def run(binary, command):
    started = {"command": command, "started_utc": utc(), "load_average_at_start": os.getloadavg()}
    with subprocess.Popen([binary, *command], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as child:
        try:
            stdout, stderr = child.communicate(timeout=120)
        except subprocess.TimeoutExpired:
            # The binary has a nested writer process and both own this temporary case.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = child.communicate()
            return {**started, "type": "failure", "reason": "timeout", "stderr": stderr, "stdout": stdout}
        if child.returncode != 0:
            return {**started, "type": "failure", "exit_code": child.returncode, "stderr": stderr, "stdout": stdout}
    try:
        result = json.loads(stdout)
        if result.get("type") != "compression_workload" or [result.get("corpus"), result.get("mode")] != command[:2]:
            raise ValueError("response did not match the benchmark command")
    except (ValueError, AttributeError) as error:
        return {**started, "type": "failure", "reason": str(error), "stdout": stdout, "stderr": stderr}
    return {**started, **result, "completed_utc": utc(), "load_average_at_end": os.getloadavg()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--corpus", nargs="+", choices=CORPORA, default=CORPORA)
    parser.add_argument("--batches", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--seed", type=int, default=7204)
    args = parser.parse_args()
    if not 8 <= args.batches <= 128 or args.repeats < 1 or not 0 <= args.seed < 2 ** 64:
        parser.error("expected 8–128 batches, a positive repeat count and an unsigned 64-bit seed")
    binary = args.binary.resolve(strict=True)
    corpora = tuple(dict.fromkeys(args.corpus))
    metadata = environment(binary, corpora, args.batches, args.repeats, args.seed)
    failures = 0
    with args.output.open("x", buffering=1) as output:
        print(json.dumps(metadata), file=output)
        for trial in range(1, args.repeats + 1):
            order = corpora if trial % 2 else reversed(corpora)
            modes = ("raw", "compact") if trial % 2 else ("compact", "raw")
            for corpus in order:
                pair = []
                for mode in modes:
                    result = run(binary, [corpus, mode, str(args.batches), str(args.seed)])
                    print(json.dumps({"trial": trial, **result}), file=output)
                    if result["type"] == "failure":
                        failures += 1
                    else:
                        metrics = result["foreground"]
                        pair.append((metrics["input_sha256"], metrics["wal"]["decoded_bytes"]))
                if len(pair) == 2 and pair[0] != pair[1]:
                    failures += 1
                    print(json.dumps({"type": "failure", "trial": trial, "corpus": corpus,
                                      "reason": "arms differed in input digest or decoded WAL bytes", "pair": pair}), file=output)
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
