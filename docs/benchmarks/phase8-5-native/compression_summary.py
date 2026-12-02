#!/usr/bin/env python3
"""Verify and summarize the matched compression capture without running RelayDB."""

import argparse
import hashlib
import json
import math
from pathlib import Path
from statistics import median


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_fingerprints(environment, root, binary):
    paths = {
        "Cargo.lock", "Cargo.toml", "rust-toolchain.toml",
        "experiments/native-storage/Cargo.lock", "experiments/native-storage/Cargo.toml",
        "experiments/native-storage/examples/phase85_compression.rs",
        "scripts/benchmark_phase8_native.py", "scripts/benchmark_phase85_compression.py",
    }
    for crate in ("relay-storage-native", "relay-core"):
        directory = root / "crates" / crate
        paths.add((directory / "Cargo.toml").relative_to(root).as_posix())
        paths.update(path.relative_to(root).as_posix() for path in (directory / "src").rglob("*.rs"))
    sources = environment["source_sha256"]
    require(paths == set(sources), "recorded source inventory differs from the build tree")
    for path in sorted(paths):
        require(sha256(root / path) == sources[path], f"source fingerprint differs for {path}")
    require(sha256(binary) == environment["binary_sha256"], "executable fingerprint differs")


def verify_case(row, identity, environment, settings):
    _, corpus, mode = identity
    batches = environment["batches"]
    config = row["configuration"]
    require(config == settings and config["batches"] == batches and config["seed"] == environment["seed"],
            f"configuration drift for {identity}")
    require(row["command"] == [corpus, mode, str(batches), str(environment["seed"])],
            f"recorded command differs for {identity}")
    foreground = row["foreground"]
    wal = foreground["wal"]
    recovery = row["recovery"]
    require(foreground["sequence"] == recovery["recovered_sequence"] == wal["barriers"] == batches,
            f"incomplete commits, barriers or recovery for {identity}")
    require(recovery["verified_keys"] == config["keys"], f"incomplete value verification for {identity}")
    require(len(foreground["write_samples"]) == len(foreground["read_samples_ns"]) == batches,
            f"incomplete latency samples for {identity}")
    require(wal["decoded_bytes"] == sum(wal["decoded_layout"].values()) > 0,
            f"decoded WAL byte accounting differs for {identity}")
    require(wal["compact_frames"] >= 0 and wal["raw_frames"] >= 0
            and wal["compact_frames"] + wal["raw_frames"] == batches,
            f"frame counts differ for {identity}")
    require(wal["stored_payload_bytes"] + 28 * batches == wal["appended_bytes"],
            f"shared WAL byte accounting differs for {identity}")
    if mode == "raw" or wal["compact_frames"] == 0:
        require(wal["compact_frames"] == 0 and wal["stored_payload_bytes"] == wal["decoded_bytes"],
                f"raw WAL size or encoding differs for {identity}")
    else:
        require(0 < wal["stored_payload_bytes"] < wal["decoded_bytes"], f"compact WAL grew for {identity}")
    for phase in (foreground, recovery):
        usage = phase["reservations"]
        require(0 <= usage["live"] <= usage["peak"] <= usage["capacity"],
                f"reservation accounting differs for {identity}")
    require(foreground["input_bytes"] > 0, f"empty workload for {identity}")
    return (foreground["input_sha256"], foreground["input_bytes"], wal["decoded_bytes"], wal["decoded_layout"])


def load(capture, root, binary):
    environment, *rows = [json.loads(line) for line in capture.read_text().splitlines()]
    require(environment["type"] == "environment", "missing capture environment row")
    verify_fingerprints(environment, root, binary)
    for row in rows:
        require(row["type"] == "compression_workload", f"unsuccessful case in raw evidence: {row}")
    corpora = environment["corpora"]
    repeats = environment["repeats"]
    require(corpora and len(set(corpora)) == len(corpora) and repeats > 0, "invalid case inventory")
    planned = [
        (trial, corpus, mode)
        for trial in range(1, repeats + 1)
        for corpus in (corpora if trial % 2 else reversed(corpora))
        for mode in (("raw", "compact") if trial % 2 else ("compact", "raw"))
    ]
    labelled = [(row["trial"], row["corpus"], row["mode"]) for row in rows]
    require(labelled == planned, "capture has missing, duplicate or out-of-order cases")
    by_corpus = {corpus: {"raw": [], "compact": []} for corpus in corpora}
    reference = {}
    for identity, row in zip(labelled, rows):
        _, corpus, mode = identity
        matched = verify_case(row, identity, environment, rows[0]["configuration"])
        require(matched == reference.setdefault(corpus, matched), f"unmatched input or decoded images for {identity}")
        by_corpus[corpus][mode].append(row)
    return environment, by_corpus


def display(value, digits=2):
    return "—" if value is None else f"{value:.{digits}f}"


def center(rows, metric):
    values = [metric(row) for row in rows]
    return None if None in values else median(values)


def pair(arms, metric, digits=2):
    return " / ".join(display(center(arms[mode], metric), digits) for mode in ("raw", "compact"))


def p95(samples):
    return sorted(samples)[math.ceil(len(samples) * 0.95) - 1]


def write_cpu(row):
    values = [sample["process_cpu_ns"] for sample in row["foreground"]["write_samples"]]
    return None if None in values else sum(values) / len(values) / 1_000


def ms(timing, field):
    value = timing[field]
    return None if value is None else value / 1_000_000


def wal(row):
    return row["foreground"]["wal"]


def amplification(row):
    foreground = row["foreground"]
    return (wal(row)["appended_bytes"] + foreground["data_io"]["write_bytes"]) / foreground["input_bytes"]


def wal_reduction(row):
    usage = wal(row)
    return 100 * (1 - usage["stored_payload_bytes"] / usage["decoded_bytes"])


def render(environment, corpora):
    repeats, batches = environment["repeats"], environment["batches"]
    print(f"Verified {2 * repeats * len(corpora)} cases, {repeats * len(corpora)} pairs and all source and binary fingerprints.")
    print(f"Each case contains {batches} timed writes and point reads. Paired columns show raw / compact. Values are medians across repeats. The latency columns use each case's nearest-rank p95.")
    print("\nForeground file amplification includes physical WAL appends and observed data-file writes per input value byte. Recovery traffic is separate.")
    print("\n| Corpus | Decoded KiB | Stored payload KiB | WAL payload reduction % | Compact / raw frames in compact arm | Foreground file amplification | Foreground peak native MiB | Recovery data writes MiB | Recovery peak native MiB |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for corpus, arms in corpora.items():
        frames = " / ".join(display(center(arms["compact"], lambda row: wal(row)[name]), 1)
                            for name in ("compact_frames", "raw_frames"))
        print("| " + " | ".join((
            corpus,
            display(center(arms["raw"], lambda row: wal(row)["decoded_bytes"] / 1024), 1),
            pair(arms, lambda row: wal(row)["stored_payload_bytes"] / 1024, 1),
            display(center(arms["compact"], wal_reduction), 1),
            frames,
            pair(arms, amplification),
            pair(arms, lambda row: row["foreground"]["reservations"]["peak"] / 2**20),
            pair(arms, lambda row: row["recovery"]["data_io"]["write_bytes"] / 2**20),
            pair(arms, lambda row: row["recovery"]["reservations"]["peak"] / 2**20),
        )) + " |")
    print("\n| Corpus | Write p95 ms | Read p95 µs | Producer preparation µs/commit | Foreground CPU µs/commit | Frame scan wall ms | Frame scan CPU ms | Reopen wall ms | Reopen CPU ms |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for corpus, arms in corpora.items():
        print("| " + " | ".join((
            corpus,
            pair(arms, lambda row: p95([sample["wall_ns"] for sample in row["foreground"]["write_samples"]]) / 1_000_000),
            pair(arms, lambda row: p95(row["foreground"]["read_samples_ns"]) / 1_000),
            pair(arms, lambda row: wal(row)["producer_prepare_ns"] / batches / 1_000),
            pair(arms, write_cpu),
            pair(arms, lambda row: ms(row["frame_validation_and_decode"], "wall_ns")),
            pair(arms, lambda row: ms(row["frame_validation_and_decode"], "process_cpu_ns")),
            pair(arms, lambda row: ms(row["recovery"]["timing"], "wall_ns")),
            pair(arms, lambda row: ms(row["recovery"]["timing"], "process_cpu_ns")),
        )) + " |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--source-root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    try:
        render(*load(args.capture, args.source_root.resolve(), args.binary))
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise SystemExit(f"Compression capture verification failed: {error}") from error


if __name__ == "__main__":
    main()
