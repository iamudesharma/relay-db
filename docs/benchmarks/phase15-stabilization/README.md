# Phase 15 benchmark and verification evidence

The local results use an Apple Silicon development host. The timed arms used disposable database roots. Other compile and benchmark activity was present during shared-host runs. Release gates require separate dedicated-host qualification. [Production readiness](../../PRODUCTION_READINESS.md)

## Candidate identity

The candidate was built from the source inventory below. The three executable hashes identify the CLI/server, the embedded memory scale probe and the Rust interoperability probe. The wider Phase 12 baseline and V2/V3 archives retain their original fingerprints. [Source inventory](candidate-source/source.json) · [Source archive](candidate-source/source.tar.gz) · [Executable hashes](fingerprints.sha256) · [Compiler](compiler.log) · [Locked candidate build log](verification/candidate-build.log)

```sh
CARGO_TARGET_DIR="$PWD/target/phase15-candidate" cargo build \
  --locked --offline --release --jobs 3 \
  -p relay-cli -p relay-core -p relay-client \
  --features relay-cli/graph,relay-cli/native-shared-wal,relay-cli/studio,relay-client/graph \
  --bin relaydb --example phase15_memory_scale --example phase12_memory
```

## Checks and reproduction

[Workspace and research matrix](workspace/summary.jsonl) · [Foundation and scoped query captures](foundation/README.md) · [SQLite upgrade and restored-record read](verification/upgrade-paired-sqlite.log) · [Native upgrade and restored-record read](verification/upgrade-paired-native.log) · [Process recovery on SQLite](verification/interop-sqlite.log) · [Process recovery on native](verification/interop-native.log) · [Local scheduler on SQLite](verification/expiry-sqlite.log) · [Local scheduler on native](verification/expiry-native.log)

```sh
python3 scripts/verify_phase9.py new-verification-results
sdks/python/.venv/bin/python scripts/phase15/verify_upgrade.py \
  target/phase12-runtime-complete/relaydb target/phase15-frozen/relaydb /path/to/dart
sdks/python/.venv/bin/python scripts/phase15/verify_expiry.py target/phase15-frozen/relaydb sqlite
sdks/python/.venv/bin/python scripts/phase12/verify_memory.py --backend sqlite \
  --relaydb target/phase15-frozen/relaydb --rust-probe target/phase15-frozen/phase12_memory \
  --dart /path/to/dart --crash-after-commit
```

Run the scheduler, recovery and upgrade probes again with native selected. The upgrade driver checks scoped writes, pre-upgrade backup and old-binary refusal against an upgraded catalog, then reads an original record from the restored backup through the old executable. Driver fingerprints are captured alongside each independent check. [First SQLite probe](verification/upgrade.log)

The local macOS archive ran the normal packager, extracted SQLite smoke, portable skill and scoped MCP verification. Stdio and the disposable private-CA HTTPS fixtures used the extracted executable, and the release verifier checked both reports against that executable. `cargo +1.89.0 check --locked --offline --release --jobs 3 -p relay-cli --all-features` also passed. [Archive checksum and verification](release-local/archive.json) · [SDK static checks](verification/sdk-static.log) · [Rust 1.89 CLI check](verification/pinned-toolchain.log)

## Workload evidence

- [Memory scale and held-out quality](../../memory/BENCHMARKS.md)
- [Uniform IVF routing comparison](vector/README.md)
- [Shared GraphRAG corpus and evidence lifecycle](graphrag/README.md)

The frozen baseline runs `scripts/phase12/mixed_memory.py` with `--backend sqlite --reuse --rates 60 --seconds 20 --sustained 1200 --sustained-rate 60`. The candidate uses the same driver and a fresh root on each backend with `--sustained 180`. See the raw process ledgers and per-workload summaries. The documented gate requires 99% completion, zero scheduling misses and context p95 below 50 ms. Service refusals are recorded separately from generator misses, errors and completions during the final drain. Each arm reopens and checks replay, finalized turns and acknowledged memory revisions. [Frozen executable and driver checksums](sqlite-frozen-phase12/fingerprints.sha256) · [Frozen 20-minute result](sqlite-frozen-phase12/sqlite-summary.json) · [Candidate process ledger](mixed-final/processes.log)

The SQLite repeat uses the identical 180-second candidate workload and started after the first paired series, scale measurements and Rust matrix completed. `scripts/phase15/admission_windows.py` reconciles the scheduled sequence with returned requests and host samples one minute at a time. [Repeat capture](sqlite-repeat/sqlite-summary.json) · [Repeat intervals](sqlite-repeat/sqlite-intervals.json)
