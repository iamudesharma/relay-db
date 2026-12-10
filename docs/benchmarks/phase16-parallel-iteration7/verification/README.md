# Iteration 7 regression and build verification

The RelayDB service and Voice Duplex application are separately fingerprinted. The default service remains SQLite WAL/FULL. The Native-only build disables Cargo default features. New service features remain opt-in.

```sh
features=graph,native-shared-wal,studio,workflow-event-triggers,remote-durable-workflows,reactive-shared-evaluation,optimizer-statistics,remote-prepared-relayql,derived-vector-hw-sha
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration7-release -p relay-cli --features "$features"
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration7-native -p relay-cli --no-default-features --features "$features"
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests" \
  python3 scripts/verify_phase9.py /tmp/relaydb-i7-workspace \
  --only format research-format clippy-default tests-default clippy-all-features tests-all-features research-clippy research-tests
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 1 \
  --target-dir target/phase16-iteration3-tests -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal,workflow-event-triggers,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha,materialized-queries \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage --test phase10_1_disk \
  --test phase12_persistent_memory --test storage_headroom --test durable_jobs \
  --test durable_workflows --test autonomous_workflows --test declarative_query \
  --test optimizer_statistics --test workflow_triggers -- --test-threads=1
bash scripts/phase16/verify_iteration7_release.sh \
  /tmp/relaydb-i7-interoperability /tmp/relaydb-i7-packages \
  docs/benchmarks/phase16-parallel-iteration7/source/relaydb.tar.gz
```

RelayDB passed 237 default tests, 459 all-feature tests, 151 Native-only tests and 23 standalone research tests. Workspace and research formatting and strict Clippy passed. The initial all-feature selection exposed two test-only `App` initializers missing the prepared registry, and the rerun includes the corrected test fixtures. The Native-only command covers the previous selection plus the materialized-query unit tests and trigger integration tests. [Default and research ledger](workspace/summary.jsonl) · [All-feature rerun ledger](workspace-all-features-retry/summary.jsonl) · [Native-only results](native-only-retry.log)

Voice Duplex passed 114 active all-feature tests plus two local Python candidate evidence tests. Strict Clippy reproduces the 29 existing style findings. The separate all-targets check with the three known style categories allowed passed. Browser JavaScript syntax passed. The relay-dependent store contracts and local speech use the independently frozen application executables. [Suite](voice-suite-final.log) · [Strict Clippy](voice-clippy.log) · [Existing-lint pass](voice-clippy-existing-allowances.log) · [Candidate review tests](voice-candidate-review.log)

Both locked RelayDB releases built. All 14 package and interoperability checks passed, including the extracted Native dependency and symbol inspection, running and restored file inventories, lost-acknowledgement recovery, legacy migration, SDKs, Studio and local stdio and private-CA HTTPS MCP. The initial audit ran during a relink and missed its Cargo fingerprint. The retry passed and matched the originally packaged bytes. [Locked release fingerprints](release-executables.sha256) · [Release verification](interoperability/README.md)

Source-only whitespace, Rust formatting, launcher syntax and browser JavaScript syntax checks passed. The full Git whitespace check reports spacing in the captured Cargo harness output, which is preserved verbatim. [Raw all-feature output](workspace-all-features-retry/tests-all-features.log)

The Iteration 6 raw manifest and frozen RelayDB releases are preserved. All 84 entries in the earlier workflow manifest verify using the current raw captures and frozen source. The earlier four Voice Duplex test executable paths used a mutable Cargo cache, which was reused for these builds. Their historical hashes and source archive remain available. Iteration 7's test executables were copied to separate retained paths before timing. When storage ran low, cleanup removed rebuildable Voice Duplex incremental state, compiler objects and static compilation intermediates from the scratch build. All four executable hashes still match. [Historical live-path check](iteration6-voice-live-fingerprints.log) · [Workflow archive recheck](iteration6-workflow-archive-recheck.log) · [Iteration 7 binaries](../voice/test-executables.sha256) · [Scratch cleanup](scratch-cache-cleanup.log) · [Objects](scratch-objects-cleanup.log) · [Static intermediates](scratch-static-cleanup.log)

[RelayDB source](../source/relaydb.json) · [Voice Duplex source](../source/voice-duplex.json) · [Protected source paths](../source/protected-boundary.json)
