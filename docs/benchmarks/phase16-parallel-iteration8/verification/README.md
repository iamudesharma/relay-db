# Iteration 8 regression ledger

Both locked RelayDB profiles built. All 14 extracted package and interoperability stages passed. The macOS Native package passed normal and build dependency, defined-symbol, live-file, restore and lost-acknowledgement checks. Legacy conversion, the installed SDK paths, the pinned Studio application and local stdio/private-CA HTTPS MCP passed. [Release evidence](interoperability/README.md) · [Release hashes](release-executables.sha256)

RelayDB passed 237 default tests, 463 all-feature tests, 154 Native-only tests and 23 standalone research tests. Workspace and research formatting and strict default/all-feature workspace Clippy passed. [Workspace and research ledger](workspace/summary.jsonl) · [Native-only suite](native-only.log)

Voice Duplex passed its all-feature suite and final strict Clippy. Mechanical lint fixes retained the existing build and provider contracts. The final readiness harness-only change passed all active duplex tests and strict Clippy for that test. [Application suite](voice-tests-frozen.log) · [Strict Clippy](voice-clippy-frozen.log) · [Pacing regression](voice-pacing-final-tests.log) · [Pacing Clippy](voice-pacing-final-clippy.log)

Both database backends passed the authenticated compound initialization fixture. It verifies atomic rollback on duplicate tickets, idempotent repeat, single-use ticket consumption, concurrent compare-and-swap and terminal attachment denial. The early setup timing rehearsal ran during verification and is retained for correctness only. The final timing fixture identifies REST refusal reasons and uses its own frozen binary. The browser controller fixture verifies bounded telemetry, completed-buffer acknowledgement and the signed path after forced disconnection. [Compound tests](voice-compound.log) · [Pacing rehearsal](readiness-preflight.log) · [Browser fixture](browser-playback-final.log) · [Application binaries](voice-executables.sha256)

The Native kernel, catalog and lockfile boundary matches all 41 protected Iteration 7 paths. Iteration 7 release hashes and integrated capture manifest verified. Build retries, timeout logs and stage exit codes remain separate from final verification results. [Protected source](../source/protected-boundary.json) · [Exit ledger](status.txt) · [RelayDB source](../source/relaydb.json) · [Voice Duplex source](../source/voice-duplex.json)

Disk cleanup removed rebuildable Cargo incremental and compiler files after verification ended. Files available to the volume increased from 3,084,000 KiB to 58,000,000 KiB, a gain of about 52 GiB. Iteration 7's materialization example used a mutable Cargo path that was relinked by the Iteration 8 suite before cleanup. Its prior checksum and benchmark captures remain archived. Iteration 8 uses separately frozen executables. [Current-cache cleanup](disk-cleanup.log) · [Old-cache cleanup](old-build-cache-cleanup.log) · [Historical example check](iteration7-materialized-cache-recheck.log)

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests" \
  python3 scripts/verify_phase9.py /tmp/relaydb-i8-workspace \
  --only format clippy-default tests-default clippy-all-features tests-all-features research-format research-clippy research-tests
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 1 \
  --target-dir target/phase16-iteration3-tests -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal,workflow-event-triggers,reactive-subscriptions,optimizer-statistics,relayql,derived-vector-hw-sha,materialized-queries \
  --lib --test document_query --test native_budget --test native_indexes --test native_purge \
  --test native_shared_wal --test native_storage --test phase10_1_disk --test phase12_persistent_memory \
  --test storage_headroom --test durable_jobs --test durable_workflows --test autonomous_workflows \
  --test declarative_query --test optimizer_statistics --test workflow_triggers -- --test-threads=1
bash scripts/phase16/verify_iteration8_release.sh /tmp/relaydb-i8-interop \
  /tmp/relaydb-i8-packages docs/benchmarks/phase16-parallel-iteration8/source/relaydb.tar.gz
```
