# Phase 15 foundational verification

These are deterministic software tests on the shared macOS ARM64 development host. The checked storage behavior uses SQLite's default strict profile, plus independent native and native shared WAL when enabled. Run each command from the repository root.

```sh
export CARGO_TARGET_DIR=target/phase15-foundation-qa
cargo test --offline --locked -p relay-core --lib -j 4
cargo test --offline --locked -p relay-core --all-features --lib -j 4
cargo check --offline --locked -p relay-cli --all-features -j 4
cargo clippy --offline --locked -p relay-cli -p relay-core -p relay-server --all-targets --all-features -j 4 -- -D warnings
```

The queued-deadline test blocks a writer and then expires a second request. It verifies absence of the expired document and event, as well as reuse of the original key for a different successful transaction. The cancellation case drops a request before the same queue boundary. The post-entry test times out a writer that has begun execution, then releases it and validates both documents after reopen. The capacity test reserves payload bytes from one shard and verifies that a small serialized request with a large retained allocation is refused on another shard. Voice work still obtains its separate capacity. [Transaction timeout and admission contracts](../../../TRANSACTIONS.md)

The SQLite tests exercise balanced WAL/NORMAL only on the selected writer connection, confirm default and maintenance FULL connections, verify atomic rollback on a SQLite page-limit fault, and verify an interrupted schema change and clean retry. The page-limit case reproduces `SQLITE_FULL`. Device-wide exhaustion and power-loss qualification are separate gates. [Default core tests](core-default.log) · [All-feature core tests](core-all-features.log) · [CLI build check](cli-graph-check.log) · [Strict Clippy](clippy.log)

The default and all-feature core runs passed 24 and 53 tests respectively. The all-feature CLI build check and strict all-target Clippy for the three members passed. Earlier integration attempts caught in-progress search semaphore, SQLite connection mutability and benchmark harness changes. [Integration compile](compile-during-parallel-integration.log) · [Integration Clippy](clippy-during-parallel-integration.log)
