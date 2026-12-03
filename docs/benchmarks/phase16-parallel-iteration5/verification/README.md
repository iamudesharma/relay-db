# Integrated verification

The integration build enables the experiments while retaining SQLite WAL/FULL as the runtime default. The Native-only profile excludes the default SQLite feature. Both CLI releases use locked dependencies. Package staging and runtime probes use disposable local roots and listeners.

```sh
features=graph,native-shared-wal,studio,workflow-runtime,reactive-shared-evaluation,optimizer-statistics,relayql,derived-vector-hw-sha
cargo build --locked --offline --release --jobs 2 --target-dir target/phase16-iteration5-dual -p relay-cli --features "$features"
cargo build --locked --offline --release --jobs 2 --target-dir target/phase16-iteration5-native -p relay-cli --no-default-features --features "$features"
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests" \
  python3 scripts/verify_phase9.py /tmp/relaydb-iteration5-workspace \
  --only format research-format clippy-default tests-default clippy-all-features tests-all-features research-clippy research-tests
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 2 --target-dir target/phase16-iteration3-tests -p relay-core \
  --no-default-features --features native-multimodel,native-shared-wal,workflow-runtime,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha \
  --lib --test document_query --test native_budget --test native_indexes --test native_purge --test native_shared_wal \
  --test native_storage --test phase10_1_disk --test phase12_persistent_memory --test storage_headroom \
  --test durable_jobs --test durable_workflows --test autonomous_workflows --test declarative_query --test optimizer_statistics -- --test-threads=1
```

The release log ending in `-final` contains the rebuild with the workflow quota-starvation correction. The initial query check observed an in-progress schedule module and the first focused test missed a grouped response field. The corrected query and mixed suite is preserved. The final format logs cover the import and layout corrections that followed the first integration check. [Workspace ledger](workspace/summary.jsonl) · [Focused query and mixed suite](query-and-mixed.log) · [Final format](format-final.log)

The extracted Native package uses its ordinary crate graph, symbols, linked libraries, build artifacts and runtime file checks. Additional interoperability uses existing Rust, Python, JavaScript and Dart SDKs, scoped MCP and skills, frozen legacy archive profiles, and the compatible frozen macOS Studio executable. [Package audit](native-independence/summary.json) · [Integration captures](interoperability/)

| Check | Outcome |
| --- | --- |
| Default workspace | 233 passed, two ignored |
| All-feature workspace | 444 passed, nine ignored |
| Native-only selection | 144 passed, five ignored |
| Standalone research | 23 passed, one ignored |
| Format and strict Clippy | Final format and default, all-feature and research Clippy passed |
| Locked releases and integration | Dual and Native-only builds, extracted package audit, recovery, migration, SDK, scoped MCP, installed skills, Studio and RelayQL credential checks passed |

[Final checks ledger](checks.json) · [Frozen RelayQL CLI smoke](relayql-releases.log)
