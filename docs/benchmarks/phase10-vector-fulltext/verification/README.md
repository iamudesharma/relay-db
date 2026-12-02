# Phase 10 verification

The archived timing release completed authenticated SDK interoperability on SQLite and native. Python seeded the collection, committed evidence and an embedding, and verified the exact fallback. JavaScript rebuilt the index and checked lexical and vector contributions. The Rust client verified the collection over WebSocket. Dart retrieved the exact SKU and observed deletion with a new watermark. The same run exercised the Phase 9 graph SDK tests on both backends. [SQLite output](sdk-sqlite.log) · [Native output](sdk-native.log) · [CLI and probe fingerprints](../runtime/release.json)

The targeted Rust cases cover Float32 score parity, bounded HNSW and checksummed snapshots, complete lexical postings, authoritative and derived index visibility, stale pagination, protection of tenant and collection scope, atomic rollbacks, finalized-turn fencing, idempotency and backup. The returned IDs are checked alongside relevance in the real shopping and synthetic customer experiments. The earlier logs contain development failures and subsequent successful checks. [Initial integration suite](integration-journal.log) · [Initial full-text module checks](../text/unit-current.log) · [Graph and WAL fault checks](../hardening/README.md)

## Reproduce SDK interoperability

Run from the extracted source archive with the graph-enabled CLI and Rust example. Use a Python environment with this repository's SDK dependencies and resolve the Dart package's dependencies once with `dart pub get` inside `sdks/dart`. Use Node.js 22 or newer. The driver provisions fresh disposable roots and does not print credentials.

```sh
python3 scripts/verify_phase9_sdks.py --relaydb "$CARGO_TARGET_DIR/release/relaydb" \
  --retrieval-probe "$CARGO_TARGET_DIR/release/examples/phase10_search" \
  --python /path/to/python --dart /path/to/dart
python3 scripts/verify_phase9_sdks.py --relaydb "$CARGO_TARGET_DIR/release/relaydb" \
  --retrieval-probe "$CARGO_TARGET_DIR/release/examples/phase10_search" \
  --python /path/to/python --dart /path/to/dart --native
```

[Source archive and build flags](../runtime/README.md)

## Current API checks

The final release repeated all four authenticated SDK checks on each backend. The fixture commits typed vector properties and checks that JavaScript, Dart and the Rust WebSocket client recover them. It also verifies exact and hybrid plans, evidence, SKU lookup, atomic deletion and the resulting watermark. [SQLite output](final-sdk-sqlite.log) · [Native output](final-sdk-native.log) · [Final compiler and executable fingerprints](../runtime/final-release.json) · [Dart analysis](final-dart-analysis.log) · [TypeScript strict-check output](final-typescript.log)

Seven focused tests passed, with one ignored subprocess entry point invoked by the recovery test. They cover two backend executions of process crash, stale or absent document references, fenced finalized-turn evidence, typed vector metadata, storage conversion, bounded lexical fallback and scoped authentication. The first test runs exposed incorrect expectations about ownership of the backup handle, primary revisions and sequence renumbering during backend conversion. The final test checks stable event identities across conversion. [Focused results](final-focused-all.log) · [Test-only source corrections](test-source.patch)

## Workspace regression matrix

On macOS ARM64, the default workspace passed 171 tests and the all-feature workspace passed 303. The isolated native-storage, shared-WAL and multi-model feature runs passed 8, 5 and 11 tests respectively. Standalone research passed 23 tests. Workspace format and strict Clippy passed in both feature configurations. Standalone strict Clippy caught a redundant unit expression in the benchmark driver. Removing it passed the rerun without changing the driver's behavior. The initial output is preserved. Seven focused tests and the cross-language probes are additional executions of specific coverage outside these reported workspace counts. Ignored tests include process helper entry points that supervising tests invoke directly. [Workspace command ledger](workspace/summary.jsonl) · [Initial standalone Clippy output](workspace/research-clippy.log) · [Successful standalone rerun](research-retry/summary.jsonl)

The command runner records flags, UTC boundaries, elapsed time, exit status and aggregate counts. Reproduce the verification source by extracting the final runtime archive and applying `test-source.patch` with `patch -p1`. Run the reusable standalone and workspace regression driver from the source root with a fresh Cargo target.

```sh
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
python3 scripts/verify_phase9.py /path/to/new-output-directory
```

The locked workspace release, the CLI with `graph,native-shared-wal`, and the standalone research release examples all built successfully. The final ledger selects the successful standalone rerun and retains the initial command history above. [Final 14-command ledger](final-summary.jsonl)
