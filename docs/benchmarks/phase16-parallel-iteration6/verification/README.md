# Iteration 6 build and regression verification

RelayDB and Voice Duplex were built locally from the separately archived worktree sources. RelayDB's default compiled backend and runtime default use SQLite WAL/FULL. The second release profile disables default features. The application keeps its pre-existing independent SQLite and PostgreSQL adapters.

```sh
features=graph,native-shared-wal,studio,workflow-runtime,remote-durable-workflows,reactive-shared-evaluation,optimizer-statistics,remote-relayql,derived-vector-hw-sha
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration6-release -p relay-cli --features "$features"
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration6-native -p relay-cli --no-default-features --features "$features"
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests" \
  python3 scripts/verify_phase9.py /tmp/relaydb-i6-workspace \
  --only format research-format clippy-default tests-default clippy-all-features tests-all-features research-clippy research-tests
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 1 --target-dir target/phase16-iteration3-tests \
  -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal,workflow-runtime,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage --test phase10_1_disk \
  --test phase12_persistent_memory --test storage_headroom --test durable_jobs \
  --test durable_workflows --test autonomous_workflows --test declarative_query \
  --test optimizer_statistics -- --test-threads=1
```

The RelayDB default and all-feature suites passed 235 and 449 tests respectively. The established Native-only selection passed 145 tests and standalone research passed 23. Workspace and research formatting and strict Clippy passed. The Voice Duplex final all-feature suite passed 111 active tests. Its default Rust 1.96 strict Clippy still reports existing style warnings. With the three existing style categories allowed, every target passed. The ignored authenticated contracts and speech tests have their own driver and captures. [Workspace ledger](workspace/summary.jsonl) · [Native-only tests](native-only.log) · [Voice Duplex suite](voice-suite-identity.log) · [Strict Voice Duplex log](voice-clippy-identity.log) · [Existing-lint rerun](voice-clippy-existing-allowances.log)

The frozen RelayDB source and linked package do not incorporate the Voice Duplex application or provide model inference. Native-only independence concerns the database binary and runtime files. Voice Duplex separately retains both legacy store adapters. [RelayDB manifest](../source/relaydb.json) · [Application manifest](../source/voice-duplex.json) · [Protected source paths](../source/protected-boundary.json)

Both local release packages, the extracted Native independence audit, legacy archive conversion, both SDK and Studio profiles and local stdio and private-CA HTTPS MCP checks passed. The initial independence command used a Python interpreter without the installed SDK WebSocket dependency. Its SDK-venv retry passed. The packages and staged smoke reports remain local. [Interoperability and recovery logs](interoperability/)

```sh
bash scripts/phase16/verify_iteration6_release.sh \
  /tmp/relaydb-i6-verification /tmp/relaydb-i6-packages \
  docs/benchmarks/phase16-parallel-iteration6/source/relaydb.tar.gz
```
