# Phase 8.5 evidence and reproduction

The original [Phase 8.4 captures](../phase8-4-native/report.md) live in their original directory. The native qualification fixture is four shards, 1,300 offered requests/s, 80% reads, 32 mutations per write, seed 7204, compact shared WAL and packed outbox. The native reference keeps 1 ms grouping. [Results](report.md) · [Verification](verification/README.md) · [Exact Phase 8.4 source and commands](../phase8-4-native/README.md)

## Continuous Phase 8.4 soak

Restore the Phase 8.4 qualification source as documented in its capture directory. Apply [this harness-only duration patch](phase84-soak-duration.patch) to a separate restored source tree. Build a new release executable and use a fresh output path. The storage kernel, benchmark fixtures and all runtime settings come from the frozen Phase 8.4 revision. The raw capture's header includes the updated harness file's SHA-256, all other source input hashes, the executable hash and the case configuration.

```sh
git apply /path/to/phase84-soak-duration.patch
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
lab=experiments/native-storage/target/release/examples/storage_lab
results="$(mktemp -d)"
python3 scripts/benchmark_phase84.py "$lab" "$results/soak-duration-corrected.jsonl" \
  --fixtures "$results/fixtures" --suite soak --profile native-compact-events
```

Verify saved measurements against their own source tree and executable. The verifier uses the original capture parser to validate matrix and request accounting, then hashes every declared source input. Its output separates complete cases and process failures.

```sh
python3 docs/benchmarks/phase8-5-native/verify_phase84.py "$source" "$lab" "$capture"
```

## Phase 8.5 comparisons

Use a different release `storage_lab` executable built from the Phase 8.5 source. Apply the complete [qualified source patch](qualified-source.patch.gz) to base revision `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088` in a fresh checkout using `gzip -dc /path/to/qualified-source.patch.gz | git apply`. The patch includes the Phase 8.4 prerequisites and restored byte-for-byte for 122 files. The [initial source archive](source.patch.gz) produced a [Rust compile error](verification/research-tests.txt) in the graph fixture's JSON expression. The correction computes the same two-valued size field before serialization. It changes only the standalone compression example. New timing results use the serial host, with archived input hashes and configuration in each capture. Use separate outputs for the read-queue screen and 20-minute attribution. [Qualified source inventory](qualified-source-archive.txt) · [Initial source inventory](source-archive.txt) · [Read-queue commands and trace format](READ_REFUSAL_DIAGNOSTICS.md)

The standalone compression examples measure persistent native frame encoding, reading and replay with actual file barriers. The multi-model workloads use the authenticated embedded runtime for lexical and exact retrieval quality, concurrent ingestion and durable voice workflows. [Compression commands](../../native/COMPRESSION_WORKLOADS.md) · [Multi-model commands](../../native/MULTIMODEL_BENCHMARKS.md)

Derive long-duration memory summaries and coordinator windows from the saved samples. The receipt count is inferred from distinct acknowledged keys in this fixture and the outbox cap is computed from the configured retention policy and partition count.

```sh
python3 docs/benchmarks/phase8-5-native/memory.py \
  docs/benchmarks/phase8-4-native/qualification.jsonl \
  docs/benchmarks/phase8-4-native/soak-duration-corrected.jsonl
```

To verify the mixed retrieval source and executable and merge the per-shard histograms, run the offline checker from the main repository. Supply the source tree and release executable used for the capture.

```sh
bench=docs/benchmarks/phase8-5-native
python3 "$bench/retrieval_quality.py" "$source" "$mixed_binary" \
  "$bench/voice-retrieval-controls.jsonl" "$bench/mixed-retrieval.jsonl"
```
