# Phase 8.4 benchmark reproduction

The runtime captures use authenticated tenant routing, durable document writes and receipts, outbox mutation and replay, and the existing read path. The four-shard reference schedules 1,300 requests/s with 80% reads and 32 mutations per write at seed 7204. Each measured child reopens a fresh copy of its seeded logical fixture. The native reference uses 64 MiB physical segments, a 48 MiB logical checkpoint threshold before shard staggering, 1 ms group dwell, and 1,024 clean and dirty pages per shard with background checkpoint synchronization. The local APFS machine's cache and ambient load are recorded but uncontrolled. [Coverage and results](report.md)

## Historical replay and initial screen

Use a fresh checkout of `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088` for each source archive. Apply the previous [Phase 8.3 reuse patch](../phase8-3-native/followup/reuse-source.patch.gz) to reproduce the [five-minute baseline replay](baseline-replay-300s.jsonl). Build the release `storage_lab` example, then run the historical runner as shown below, with a new results directory. See the source SHA-256 manifest and binary hash in the first JSONL row.

```sh
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
lab=experiments/native-storage/target/release/examples/storage_lab
results="$(mktemp -d)"
python3 scripts/benchmark_phase83.py "$lab" "$results/baseline-replay-300s.jsonl" \
  --fixtures "$results/fixtures" --suite p99-qualification --candidate 4 64 48 1000 1024 \
  --background-checkpoint --sample-interval 2
```

Apply the [Phase 8.4 screen patch](screen-source.patch.gz) in a separate checkout with `gzip -dc <path-to-patch> | git apply` for `screen.jsonl`. The [pre-correction source patch](qualification-pre-reservation-source.patch.gz) added readiness and page-ID telemetry. Its first 20-minute trial completed, and the series stopped after that saved trial to address reservation accounting. The later suites use the [qualification source patch](final-source.patch.gz). All patches apply independently to the base commit. Build using the same Cargo command and run the applicable suites below. A second repeat reverses case order. `--resume` requires identical executable, input fingerprints and parameters and appends a new environment record before running uncompleted cases. Failed cases remain in the raw evidence. [Verified source archive manifest](verification/source-archive.txt) · [Release executable digests](verification/final-executables.txt)

```sh
python3 scripts/benchmark_phase84.py "$lab" "$results/screen.jsonl" \
  --fixtures "$results/fixtures" --suite screen
python3 scripts/benchmark_phase84.py "$lab" "$results/grouping.jsonl" \
  --fixtures "$results/fixtures" --suite grouping --repeats 2
python3 scripts/benchmark_phase84.py "$lab" "$results/qualification.jsonl" \
  --fixtures "$results/fixtures" --suite qualification --profile native-compact-events --repeats 3
python3 scripts/benchmark_phase84.py "$lab" "$results/soak.jsonl" \
  --fixtures "$results/fixtures" --suite soak --profile native-compact-events
python3 scripts/benchmark_phase84.py "$lab" "$results/controls.jsonl" \
  --fixtures "$results/fixtures" --suite controls --profile native-compact-events --repeats 2
for suite in rates shards payloads; do
  python3 scripts/benchmark_phase84.py "$lab" "$results/$suite.jsonl" \
    --fixtures "$results/fixtures" --suite "$suite" --profile native-compact-events
done
python3 scripts/report_phase84.py "$results"
```

The raw records include exact configuration, SHA-256 sources and binary, input and completion counts, final drain, latency histograms, allocator and process memory samples, synchronization counters, byte traffic and checkpoint observations. The coverage table exposes execution failures and partial matrices. A screen establishes which arms warrant sustained qualification. Device-barrier comparisons report actual dispatch; power-loss equivalence still requires independent hardware testing. [Historical sync dispatch](../../native/DURABILITY_CONTRACTS.md)

`coordinator_windows.py` derives windowed occupancy and host/queue correlations. `wal_comparison.py` reconciles raw and encoded shared frames with file writes and the authoritative-record counters. Both accept the raw captures directly. The application workload uses the separate mixed-model runner. The Darwin interposer repeated the Phase 8.3 sync-dispatch probe using the current lockfile and SDK. [Application fixtures and reproduction](../../native/MULTIMODEL_BENCHMARKS.md) · [Darwin dispatch replay](darwin-sync-probe.jsonl) · [Sync-probe commands](../../native/DURABILITY_CONTRACTS.md)

## Snapshot and historical delta probes

The snapshot probe uses a single native shard and 128 deterministic 16 KiB values to isolate copy-on-write retention. It samples the same key range for 60 seconds with the initial snapshot pinned and 60 seconds after releasing it, at 24 scheduled overwrites/s. It checks all historical and latest values, including after reopen. The Phase 8.3 changed-run research binary uses its original standalone fixture. Run these separately from the embedded runtime measurements. [Regression and fault results](verification/README.md)

```sh
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml \
  --example phase84_snapshot_retention --example phase83_wal_delta
examples=experiments/native-storage/target/release/examples
python3 docs/benchmarks/phase8-4-native/snapshot_capture.py \
  "$examples/phase84_snapshot_retention" "$results/snapshot-retention.jsonl"
"$examples/phase83_wal_delta" > "$results/wal-delta-replay.jsonl"
```
