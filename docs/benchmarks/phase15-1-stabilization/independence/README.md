# SQLite independence evidence

The dependency and symbol checks compare the integrated RelayDB release against the existing standalone native kernel. The functional checks run only on disposable roots. `catalog.db` is still a SQLite database in the Native runtime. [Audit](../../../native/NATIVE_INDEPENDENCE.md)

## Build and link checks

```sh
cargo tree --locked --offline -p relay-cli --no-default-features \
  --features graph,native-shared-wal,studio -e no-dev -i libsqlite3-sys
cargo tree --locked --offline -p relay-storage-native --no-default-features \
  --features shared-wal-research,secondary-index-research -e no-dev
CARGO_TARGET_DIR=target/phase15-1-independence cargo build --release --locked --offline \
  -p relay-storage-native --no-default-features \
  --features shared-wal-research,secondary-index-research --example shared_domain
otool -L target/phase15-frozen/relaydb
nm -a target/phase15-frozen/relaydb | rg ' [Tt] _sqlite3_(open|prepare|step|backup|sourceid|libversion)'
otool -L target/phase15-1-independence/release/examples/shared_domain
nm -a target/phase15-1-independence/release/examples/shared_domain | rg -in 'sqlite3|rusqlite'
target/phase15-1-independence/release/examples/shared_domain 2 2 2 1 1 64
```

The kernel symbol filter returns no matches. The CLI filter emits defined text symbols. `otool` omits the statically linked SQLite library. The low-rate kernel run is a recovery and independence smoke. [Frozen binary hashes](frozen-fingerprints.sha256) · [Kernel binary hash](kernel-release.sha256) · [Kernel build](kernel-release-build.log) · [Kernel reopen](kernel-clean-recovery.jsonl)

## Runtime boundary

```sh
sdks/python/.venv/bin/python scripts/phase15_1/probe_native_runtime.py target/phase15-frozen/relaydb
```

This uses the existing Phase 11/12 operations against an authenticated loopback server, with one active tenant and one negative-control tenant. It exercises shared-WAL Native shards and checks data after restart and after restore into a new root. `sqlite_header` checks the first 16 bytes of each file against the standard SQLite signature. The probe prints paths, sizes and file classes and keeps credential values out of output. The previous executable rejects the structured query command on Native. Supply `--expect-structured` for the parity candidate. [Frozen runtime results](frozen-native-runtime.json) · [Probe status](frozen-native-runtime.exit)

## Rust unicode61 parity

```sh
python3 scripts/phase15_1/generate_unicode61.py \
  /path/to/libsqlite3-sys-0.40.0/sqlite3/sqlite3.c \
  crates/relay-core/src/retrieval_text/tokenizer/unicode61.rs
CARGO_TARGET_DIR=target/phase10-runtime-qa cargo test --locked --offline \
  -p relay-core --lib retrieval_text::tokenizer::tests -- --nocapture
```

The pinned source SHA-256 is recorded in the generator and the generated tables. The test invokes bundled FTS5 as an oracle for vocabulary terms and token ordinals. The first attempt used an unsupported `usize` SQL extraction in the oracle. The corrected `i64` extraction passed both tests. [Successful parity log](unicode61-parity.log) · [Initial compiler log](unicode61-parity-initial.log)

The release-mode SciFact replay used the same 5,183 articles, 300 queries and 72 MiB budget as the [archived compact run](../../phase10-1-scalable-retrieval/planner/scifact-72/2-compact.jsonl). It compared full ordered top-ten ID lists per query. [Build](scifact-build.log) · [Raw replay](scifact-rust-unicode61.jsonl) · [Reconciled ranking parity](scifact-parity.json) · [Source, data and binary fingerprints](scifact-fingerprints.sha256)

```sh
CARGO_TARGET_DIR=target/phase10-runtime-qa cargo build --locked --offline --release \
  -p relay-core --features native-multimodel,native-shared-wal --example phase10_fulltext
RELAYDB_TEXT_BUDGET_MIB=72 target/phase10-runtime-qa/release/examples/phase10_fulltext \
  relay target/phase10-text/datasets/scifact
```
