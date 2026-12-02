# Phase 15.3 evidence

The [phase report](../../PHASE15_3_FEATURE_STABILIZATION.md) tracks current implementation and qualification alongside the existing [backlog](../../../TODO.md). These captures use the Apple Silicon developer host. The [availability check](hosts/availability.json) found no configured authorized dedicated benchmark target.

## Frozen application and fixtures

[Application source archive](source/source.tar.gz) · [Application source hashes](source/source.json) · [Timed fixture source hashes](source-timed/source.json) · [Executable and local package hashes](candidate.sha256) · [Protected kernel and catalog comparison](verification/storage-source-integrity.json)

Use separate target directories for these builds. Finish all builds before beginning the timed cases. The existing [Phase 15.2 executables](../phase15-2-stabilization/candidate.sha256) and [diagnostic executables](../phase15-2-stabilization/permit-diagnostics/candidates.sha256) passed their original hash checks.

```sh
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-dual \
  -p relay-cli --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-native \
  -p relay-cli --no-default-features --features graph,native-shared-wal,studio
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-dual \
  -p relay-core --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
cargo build --locked --offline --jobs 2 --release --target-dir target/phase15-3-dual -p relay-studio
shasum -a 256 -c docs/benchmarks/phase15-3-stabilization/candidate.sha256
```

Before each serial timed series, use a private developer fixture and record load, current swap activity, compilers and free storage. The vector preflight captured zero compiler processes and no new swap-outs over its sample interval. [Vector preflight](hosts/before-vector.json)

## Functional verification

The [default and all-feature workspace ledger](workspace/summary.jsonl) records formatting, strict Clippy, 200 default tests, 369 all-feature tests and 23 standalone research tests. The [Native-only core selection](verification/native-only-complete.log) passed 84 tests in the same eight groups as the earlier [80-test selection](../phase15-2-stabilization/verification/native-bootstrap-tests.log). The [graph adjacency regression](verification/graph-concurrent.log), [direct diagnostic boundary test](verification/diagnostic-boundary.log) and [GraphRAG watermark cases](graphrag/README.md) passed.

```sh
CARGO_TARGET_DIR=target/phase15-2-native-tests cargo test --locked --offline --jobs 2 \
  -p relay-core --no-default-features --features native-multimodel,native-shared-wal \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage --test phase10_1_disk \
  -- --test-threads=1
```

The [Native-only application and package evidence](native-independence/README.md) includes the SQLite positive control, restore and crash recovery for both products, and legacy archive conversion. The existing live memory and graph probes exercised scoped Rust WebSocket, Python, JavaScript, Dart, remote CLI, and MCP on both releases. The TypeScript strict check passed. The SQLite fixture separately installed and used the memory skill. The first Dart attempt pointed at a missing historic installation. The rerun used the [official SDK and checked archive digest](verification/dart-official-sdk.log). [Interop outcomes](verification/interop-repeat-status.log)

The existing macOS Studio executable passed the memory inspector, versioned evidence, temporal history, scoped credentials, read-only tools and backup checks on both releases. Both archives contained the expected backend catalog. [SQLite Studio log](verification/studio-sqlite.log) · [Native Studio log](verification/studio-native.log)

```sh
python=sdks/python/.venv/bin/python
dart=/path/to/verified/dart-sdk/bin/dart
rust=target/phase15-1-frozen/phase12_memory
for backend in sqlite native; do
  if [ "$backend" = native ]; then target=phase15-3-native; else target=phase15-3-dual; fi
  binary="target/$target/release/relaydb"
  "$python" scripts/phase12/verify_memory.py --relaydb "$binary" --rust-probe "$rust" \
    --dart "$dart" --backend "$backend" --crash-after-commit
  "$python" scripts/verify_studio_macos.py --relaydb "$binary" \
    --studio target/phase15-3-dual/release/relaydb-studio --memory --backend "$backend"
done
"$python" scripts/verify_phase9_sdks.py --relaydb target/phase15-3-dual/release/relaydb \
  --python "$PWD/$python" --dart "$dart"
"$python" scripts/verify_phase9_sdks.py --relaydb target/phase15-3-native/release/relaydb \
  --python "$PWD/$python" --dart "$dart" --native
(cd sdks/javascript && tsc --strict --noEmit --module nodenext --target es2022 test/types.mts)
```

## Serial local workloads

[Vector maintenance and holdouts](vector/README.md) · [Multi-session memory](memory/README.md) · [GraphRAG reproduction](graphrag/README.md) · [Lexical and maintenance process ledger](local-processes.log)

The lexical driver uses the pinned SciFact corpus with additional authored phrases, repeat tokens and exact identifiers. Run both backends on private loopback. Preserve failed build logs and use separate output paths when changing corpus size. The original 96 MiB collection ceiling applies to both sizes. [Lexical outcomes](lexical/README.md) · [Concurrent scheduled expiry](maintenance/README.md)

```sh
python=sdks/python/.venv/bin/python
dataset=target/phase10-text/datasets/scifact
mkdir -p new-phase15-3-control
for backend in sqlite native; do
  if [ "$backend" = native ]; then target=phase15-3-native; else target=phase15-3-dual; fi
  "$python" scripts/phase15_3/lexical_scale.py "new-phase15-3-control/$backend-12000.jsonl" \
    --binary "target/$target/release/relaydb" --backend "$backend" --scifact "$dataset" --additional 12000
done
for backend in native sqlite; do
  if [ "$backend" = native ]; then target=phase15-3-native; else target=phase15-3-dual; fi
  out="new-phase15-3-control/maintenance-$backend"
  "$python" scripts/phase15_3/maintenance_window.py "$out" \
    --binary "target/$target/release/relaydb" --backend "$backend" --seconds 45
done
for backend in native sqlite; do
  if [ "$backend" = native ]; then target=phase15-3-native; else target=phase15-3-dual; fi
  "$python" scripts/phase15_3/lexical_scale.py "new-phase15-3-control/$backend-2000.jsonl" \
    --binary "target/$target/release/relaydb" --backend "$backend" --scifact "$dataset" --additional 2000
done
for backend in native sqlite; do
  out="new-phase15-3-control/maintenance-$backend"
  "$python" scripts/phase15_1/summarize.py "$out"
  "$python" scripts/phase15_2/analyze_permit_trace.py "$out/http.jsonl" \
    --mixed-operations "$out/operations.jsonl" --output "$out/permits.json"
done
```
