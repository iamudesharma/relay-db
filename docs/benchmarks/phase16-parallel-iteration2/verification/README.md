# Iteration 2 verification

The executable hashes identify the local Apple Silicon builds and archives. The
build archive preceded a test-only authenticated HTTP overlay and an additive
TypeScript declaration correction. The verification archive includes both.
The 41 protected Native kernel, catalog and lockfile paths match the previous
transport candidate in both archives. The previous benchmark capture manifest
was checked separately. [Executable hashes](../executables-and-packages.sha256) ·
[Source comparison](storage-source-integrity.json) · [Prior captures](prior-captures.log)

## Build and test commands

```sh
cargo build --locked --offline --jobs 2 --release \
  --target-dir target/phase16-iteration2-dual -p relay-cli \
  --features graph,native-shared-wal,studio,durable-jobs
cargo build --locked --offline --jobs 2 --release --no-default-features \
  --target-dir target/phase16-iteration2-native -p relay-cli \
  --features graph,native-shared-wal,studio,durable-jobs
cargo build --locked --offline --jobs 2 --release \
  --target-dir target/phase16-iteration2-dual -p relay-core \
  --features native-multimodel,native-shared-wal,durable-jobs \
  --example phase15_memory_scale --example phase10_1_disk_vectors \
  --example phase16_document_query --example phase16_jobs
CARGO_TARGET_DIR="$PWD/target/phase16-iteration2-tests" \
  python3 scripts/verify_phase9.py \
  docs/benchmarks/phase16-parallel-iteration2/verification/workspace \
  --only format research-format clippy-default tests-default \
  clippy-all-features tests-all-features research-clippy research-tests
cargo test --locked --offline --jobs 1 \
  --target-dir target/phase16-iteration2-tests -p relay-core \
  --no-default-features --features native-multimodel,native-shared-wal,durable-jobs \
  --lib --test document_query --test native_budget --test native_indexes \
  --test native_purge --test native_shared_wal --test native_storage \
  --test phase10_1_disk --test phase12_persistent_memory --test storage_headroom \
  --test durable_jobs -- --test-threads=1
```

The package audit compares normal and build dependencies, executable symbols,
dynamic libraries, build outputs and live database signatures. It exercises the
extracted packages, startup, authenticated operations, lost-acknowledgement
retry and restore. The interoperability checks use the existing Phase 9 and
Phase 12 SDK drivers with the two new releases. They cover scoped CLI and MCP,
installed skill checks and a prebuilt macOS Studio memory inspector. The pinned
legacy CLI produces the two input formats for the migration check.
[Package audit](native-independence/summary.json) · [Interoperability](interoperability/)

```sh
base=target/phase16-iteration2
evidence=docs/benchmarks/phase16-parallel-iteration2
features=graph,native-shared-wal,studio,durable-jobs
python3 scripts/package_release.py "$base-native/release/relaydb" aarch64-apple-darwin \
  --output "$base-packages/native" --native-only
python3 scripts/package_release.py "$base-dual/release/relaydb" aarch64-apple-darwin \
  --output "$base-packages/dual"
python3 scripts/phase15_2/verify_native_only.py "$evidence/verification/native-independence" \
  --native-target-dir "$base-native" --sqlite-target-dir "$base-dual" \
  --native-features "$features" --sqlite-features "$features" \
  --native-archive "$base-packages/native/relaydb-0.1.0-aarch64-apple-darwin.zip" \
  --sqlite-archive "$base-packages/dual/relaydb-0.1.0-aarch64-apple-darwin.zip" \
  --source-archive "$evidence/source/source.tar.gz"
python3 scripts/phase15_2/verify_legacy_native_archive.py \
  --frozen target/phase15-1-frozen/relaydb \
  --compatibility "$base-dual/release/relaydb" --native "$base-native/release/relaydb"
```

Software crash and restore evidence applies to the tested local filesystems.
Dedicated qualification and device power-loss evidence remain separate gates.
