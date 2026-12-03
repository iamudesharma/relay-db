# Integrated checks

The final candidate retains SQLite WAL/FULL as the default. Build the experimental dual and Native-only profiles with the feature string recorded in both the package dependency audit and the root iteration report.

```sh
base=target/phase16-iteration4
features=graph,native-shared-wal,studio,durable-workflows,reactive-subscriptions,advanced-document-query,derived-vector-hw-sha
cargo build --locked --offline --release --jobs 2 --target-dir "$base-dual" -p relay-cli --features "$features"
cargo build --locked --offline --release --jobs 2 --target-dir "$base-native" -p relay-cli --no-default-features --features "$features"
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests" \
  python3 scripts/verify_phase9.py /tmp/relaydb-iteration4-workspace \
    --only format research-format clippy-default tests-default clippy-all-features tests-all-features research-clippy research-tests
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 2 --target-dir target/phase16-iteration3-tests \
  -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal,durable-workflows,reactive-subscriptions,advanced-document-query,derived-vector-hw-sha \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage --test phase10_1_disk \
  --test phase12_persistent_memory --test storage_headroom --test durable_jobs --test durable_workflows \
  -- --test-threads=1
```

The original workspace attempt retains a transport fixture macro error and an existing job example's exhaustive response mismatch. The corrected benchmark example build and strict all-feature retry are recorded separately. The first mixed fixture used an incorrect response variant for `RunOnce`. Its corrected assertion verifies the returned lease-backed job state and the final workflow state. [Initial workspace](workspace/summary.jsonl) · [Corrected workspace](workspace-retry/summary.jsonl) · [Final Native-only tests](native-only-final.log)

The completed checkpoint passed 232 default tests, 429 all-feature tests, 136 Native-only tests and 23 standalone research tests. Native-only uses the preceding iteration's test selection extended with the workflow suite. Formatting and strict Clippy passed for the default, all-feature and research scopes. Both locked release builds passed. [Suite counts](checks.json)

Both archives were staged and run locally. Native passed the normal dependency, static symbol, dynamic library, build artifact and restored-file audit. The legacy conversion accepted both frozen archive profiles using the compatibility build. Graph and memory interoperability exercised the shipped Rust, Python, JavaScript and Dart paths, with scoped MCP and installed skill checks. The first Studio run used the older prebuilt UI and stopped at its missing Memory view. A fresh build of Studio passed the memory, evidence, history, operator and backup checks on both backend profiles. [Release audit](native-independence/summary.json) · [Legacy conversion](interoperability/legacy.log) · [Interoperability ledger](interoperability/status.txt)

The Linux exhaustion control uses two disposable mounts of 4 MiB each in a cached, offline Rust container. It checks independent device reservations and writes only inside the bounded test file. The local Docker/cgroup controls retain their diagnostic scope. [Storage fault log](linux-storage-enospc.log)
