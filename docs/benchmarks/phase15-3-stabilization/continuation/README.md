# Phase 15.3 scalability continuation evidence

This directory contains the continuation of the existing Phase 15.3 investigation. The parent directory retains the original failed broad-memory, large lexical and scheduling controls, as well as their successful comparison arms. The current code and fixture fingerprints are independent of the archived ones. [Phase report](../../../PHASE15_3_FEATURE_STABILIZATION.md) · [Archived Phase 15.3 results](../README.md)

## Workload and verification records

| Area | Evidence |
| --- | --- |
| Broad memory and graph identity | [Archived label-by-label attribution and replay commands](memory/README.md) |
| IVF source mutations | [ESCI controls, correctness, commands and limitations](vector/README.md) |
| Lexical capacity | [Component profiles, failed intermediate arm and HTTP controls](lexical/README.md) |
| Durable scheduled consolidation | [Matched 65-second HTTP and recovery controls](maintenance/README.md) · [Policy, restart and audit contract](../../../memory/CONSOLIDATION.md) · [Focused scheduling test](verification/consolidation-scheduler.log) |
| Build independence | [Final runtime and package audit](native-independence/summary.json) · [Storage and catalog comparison](verification/storage-source-integrity.json) · [Eight-group Native-only tests](verification/native-only-complete.log) · [Legacy archive conversion](verification/legacy-archive-final.json) |
| Workspace verification | [All-feature and research ledger](workspace/summary.jsonl) · [Final default tests](workspace-default-final/summary.jsonl) · [Final format and Clippy ledger](workspace-final-checks/summary.jsonl) |
| Client interoperability | [Final SDK, CLI, MCP and Studio outcomes](verification/interop-status-final.log) |
| External gates | [Host availability](hosts/availability.json) |

## Freeze and reproduce

Run from the repository root. Build all timed executables before measuring, use disposable roots, and capture only the workload running in the timed window. The current data covers the developer host. The dedicated-host, device power-loss and production promotion gates remain open.

```sh
out=docs/benchmarks/phase15-3-stabilization/continuation
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-cont-dual \
  -p relay-cli --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-cont-native \
  -p relay-cli --no-default-features --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-cont-dual \
  -p relay-core --features native-multimodel,native-shared-wal \
  --example phase10_1_disk_vectors --example phase15_memory_scale
shasum -a 256 -c "$out/candidate.sha256"
shasum -a 256 -c "$out/../candidate.sha256"
shasum -a 256 -c "$out/../captures.sha256"
```

[Source tree archive](source/source.tar.gz) · [Per-file source hashes](source/source.json) · [Executable fingerprints](candidate.sha256) · [Failed and passing build output](builds)

Verify the continuation from the repository root with `shasum -a 256 -c docs/benchmarks/phase15-3-stabilization/continuation/captures.sha256`. [Continuation capture hashes](captures.sha256)

The Native-only audit exercised the extracted package, an authenticated mixed application fixture, live file signatures, reopen, restore and unread acknowledgement recovery. The dual executable supplied the positive SQLite linkage and file control. The existing [Phase 15.3 interoperability commands](../README.md#functional-verification) apply with the continuation target directories and the same verified Studio and Rust probe binaries from the executable manifest.

```sh
python=sdks/python/.venv/bin/python
out=docs/benchmarks/phase15-3-stabilization/continuation
"$python" scripts/package_release.py target/phase15-3-cont-native/release/relaydb \
  aarch64-apple-darwin --native-only --output target/phase15-3-cont-package/native-final
"$python" scripts/phase15_2/verify_native_only.py <new-audit-directory> \
  --native-target-dir target/phase15-3-cont-native --sqlite-target-dir target/phase15-3-cont-dual \
  --sqlite-features graph,native-shared-wal,studio \
  --native-archive target/phase15-3-cont-package/native-final/relaydb-0.1.0-aarch64-apple-darwin.zip \
  --source-archive "$out/source/source.tar.gz"
"$python" scripts/phase15_2/verify_legacy_native_archive.py --frozen target/phase15-1-frozen/relaydb \
  --compatibility target/phase15-3-cont-dual/release/relaydb \
  --native target/phase15-3-cont-native/release/relaydb
```
