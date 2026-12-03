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

Voice Duplex passed 114 active all-feature tests plus two local Python candidate evidence tests. Strict Clippy reproduces the 29 existing style findings. The separate all-targets check with the three known style categories allowed passed. Browser JavaScript syntax passed. The relay-dependent store contracts and local speech use the independently frozen application executables. [Suite](voice-suite-final.log) · [Strict Clippy](voice-clippy.log) · [Existing-lint pass](voice-clippy-existing-allowances.log) · [Candidate review tests](voice-candidate-review.log)

Both locked RelayDB releases built. All 14 package and interoperability checks passed, including the extracted Native dependency and symbol inspection, running and restored file inventories, lost-acknowledgement recovery, legacy migration, SDKs, Studio and local stdio and private-CA HTTPS MCP. The initial audit ran during a relink and missed its Cargo fingerprint. The retry passed and matched the originally packaged bytes. [Locked release fingerprints](release-executables.sha256) · [Release verification](interoperability/README.md)

The Iteration 6 raw manifest and frozen RelayDB releases are preserved. The earlier four Voice Duplex test executable paths used a mutable Cargo cache, which was reused for these builds. Their historical hashes and source archive remain available. Iteration 7's test executables were copied to separate retained paths before timing. [Historical live-path check](iteration6-voice-live-fingerprints.log) · [Iteration 7 binaries](../voice/test-executables.sha256)

[RelayDB source](../source/relaydb.json) · [Voice Duplex source](../source/voice-duplex.json) · [Protected source paths](../source/protected-boundary.json)
