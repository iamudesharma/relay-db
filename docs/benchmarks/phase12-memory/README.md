# Phase 12 reproducible evidence

Both Phase 12 executables are pinned independently of the frozen V3 executable. `release-final.json` identifies the first Phase 12 timing build. `release-complete.json` identifies the final build after exact context deduplication. The memory quality, transport and mixed drivers report their own source hashes in each capture. The earlier SDK, workload smoke and timing traces remain available. [First source inventory](runtime-source/source.json) · [First executable identity](release-final.json) · [Complete source inventory](runtime-source-complete/source.json) · [Complete locked release](release-complete.json)

## Interoperability and recovery

The final release verified the Python command lifecycle, Rust WebSocket history, JavaScript source metadata, Dart typed predicates, scoped CLI and MCP, and the installed memory skill's documented CLI access. Both backends checked source deletion and a previous finalized conversation turn. Workspace integration tests cover delegated voice boundaries. The native macOS Studio test opened the new memory inspector and verified the current citation and both revisions. It also exercised existing document paging, scoped tool restrictions and a disposable SQLite backup. [SQLite probe](interop-final-sqlite.log) · [Native probe](interop-final-native.log) · [Studio rendering and actions](studio-accessibility.log)

```sh
sdks/python/.venv/bin/python scripts/phase12/verify_memory.py \
  --backend sqlite --relaydb target/phase12-runtime-final/relaydb \
  --rust-probe target/phase12-runtime-final/phase12_memory --dart /path/to/dart
python3 scripts/verify_studio_macos.py --memory \
  --relaydb target/phase12-runtime-final/relaydb \
  --studio target/phase12-runtime-final/relaydb-studio
```

Repeat the first command with `--backend native`. The Studio verifier uses the local macOS Accessibility test runner and a temporary fixture. The skill probe installs into a disposable project and invokes the documented tool. A model provider never participates in the database probe. [Core default](core-default.log) · [Native storage with default memory dependencies](core-native-storage.log) · [Core multimodel and shared WAL](core-native-multimodel.log) · [Frozen V3 ingestion recovery](../phase10-2-retrieval-performance/v3/recovery.log)

The final release ran both interoperability probes again with `--crash-after-commit` and its own SDK probe and CLI. The driver intentionally terminates only the disposable server after acknowledged writes. All runtime checks execute against the same fixture after it reopens. Apply the driver overlay to add this optional test flag when using the source archive. [SQLite process recovery and SDKs](interop-complete-sqlite.log) · [Native process recovery and SDKs](interop-complete-native.log) · [Final Studio rendering](studio-complete.log) · [Driver overlay](process-recovery-driver.patch)

```sh
sdks/python/.venv/bin/python scripts/phase12/verify_memory.py \
  --backend sqlite --relaydb target/phase12-runtime-complete/relaydb \
  --rust-probe target/phase12-runtime-complete/phase12_memory --dart /path/to/dart \
  --crash-after-commit
python3 scripts/verify_studio_macos.py --memory \
  --relaydb target/phase12-runtime-complete/relaydb \
  --studio target/phase12-runtime-complete/relaydb-studio
```

Run the process-recovery command with each of `sqlite` and `native`.

## Workload measurements

The authored memory holdout and the mixed workload use independent fixture drivers. The recorded schedules include foreground recall, memory updates, GraphRAG source and context work, voice fencing, exact recovery validation and background search rebuilds. The HTTP trace links all authenticated requests to their offered workflow and captures reader queue and service durations separately. [Memory quality](../../memory/BENCHMARKS.md) · [Transport comparison and limits](../phase10-2-retrieval-performance/transport/README.md)

```sh
sdks/python/.venv/bin/python scripts/phase12/memory_quality.py memory-sqlite.jsonl \
  --backend sqlite --relaydb target/phase12-runtime-final/relaydb
sdks/python/.venv/bin/python scripts/phase12/mixed_memory.py \
  mixed-sqlite.jsonl mixed-sqlite.http.jsonl \
  --backend sqlite --relaydb target/phase12-runtime-final/relaydb --reuse \
  --rates 12 60 120 180 360 --seconds 20 --sustained 180 --sustained-rate 60
sdks/python/.venv/bin/python scripts/phase12/summarize_mixed_memory.py \
  mixed-sqlite.jsonl mixed-sqlite.http.jsonl mixed-sqlite-summary.json
```

Repeat on a fresh native fixture with `--backend native`. Native uses the current global WAL settings and remains experimental. The schedules measure database operations and workflows. Voice generation and audio streaming are outside these fixtures. [Initial sustained process ledgers](sustained/processes.log) · [SQLite timing and recovery](sustained/sqlite-summary.json) · [Native timing and recovery](sustained/native-summary.json)

For the final repeat, use `target/phase12-runtime-complete/relaydb` with `--rates 60 --seconds 20 --sustained 180 --sustained-rate 60`. The executable SHA-256 in each capture matches the locked release. The same quality command with that executable and 45 cases precedes the repeat. [Final quality summary](quality-complete-summary.json) · [Repeat process ledger](sustained-repeat/processes.log) · [SQLite repeat summary](sustained-repeat/sqlite-summary.json) · [Native repeat summary](sustained-repeat/native-summary.json)

## Regression verification

The final workspace and research matrix finished with 181 default workspace tests, 331 all-feature workspace tests and 23 standalone storage research tests passed. The independent native storage, shared WAL and multimodel feature checks passed. Formatting, strict Clippy, and the default, graph plus shared WAL, and standalone research locked release builds passed. The ledger contains exact command arguments, test skips and process exits. [Final verification ledger](workspace-complete/summary.jsonl)
