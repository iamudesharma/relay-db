# Phase 8.4 verification

| Check | Observed result |
| --- | --- |
| Default workspace tests | [130 passed, two ignored subprocess fixtures](workspace-default.txt) |
| All-feature workspace tests | [207 passed, three ignored subprocess fixtures](workspace-all-features.txt) |
| Standalone research | [Eight passed, one ignored subprocess fixture](research-tests.txt) |
| Experimental runtime feature selections | [Native-only, 17 passed](native-only.txt) · [Shared WAL, five passed](shared-runtime.txt) · [Multi-model, one passed](multimodel.txt) |
| Formatting and strict Clippy | [Workspace status](workspace-checks-status.txt) · [Default Clippy](clippy-default.txt) · [All-feature Clippy](clippy-all-features.txt) · [Standalone status](standalone-status.txt) |
| Release builds | [Workspace](release.txt) · [Benchmark and research executables](final-examples-release.txt) |
| Archived source and binaries | [Source archive restoration and hashes](source-archive.txt) · [Exact executable hashes](final-executables.txt) |

The direct test logs show compact and reference shared-WAL recovery after process exit, torn and missing data pages, failed barriers, corrupted envelopes, partial writes, retained segment frontiers, checkpoint ordering, and reference-model recovery. The bounded pipeline test holds the first shard's sync and checks dependent writes on a different shard against the correct staged and historical states. The new checkpoint and recycler tests confirm that pinned overflow pages and rolling outbox history survive reuse pressure. Runtime tests cover backup and restore, replay, retry idempotency, index and model operations, and tenant isolation. The ignored fixtures are invoked by the parent tests that supervise their crash boundaries.

WAL staging tests check the compact allocation charge through coordinator append, full-image fallback under budget pressure, and raw commit frames with no page images. The grouping tests check measured occupancy hysteresis, deadline bounds and shared payload cap. [Focused raw staging regression](budget-regression-focused.txt) · [Combined all-feature run](workspace-all-features.txt)

The [Darwin replay](../darwin-sync-probe.jsonl) again dispatches native `File::sync_all` through `F_FULLFSYNC`. The production SQLite probe uses `fsync`, and the stronger control uses `F_FULLFSYNC` for eligible database and WAL operations. These checks establish the exercised call boundaries on the local platform. Physical power-loss qualification remains open.

```sh
cargo fmt --all -- --check
cargo clippy --locked --offline --workspace --all-targets -- -D warnings
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
cargo test --locked --offline --workspace
cargo test --locked --offline --workspace --all-features
cargo build --locked --offline --release
cargo fmt --all --manifest-path experiments/native-storage/Cargo.toml -- --check
cargo test --locked --offline --manifest-path experiments/native-storage/Cargo.toml --all-targets
cargo clippy --locked --offline --manifest-path experiments/native-storage/Cargo.toml --all-targets -- -D warnings
cargo test --locked --offline -p relay-core --features native-storage --lib --test native_compact_events
cargo test --locked --offline -p relay-core --features native-shared-wal --test native_shared_wal
cargo test --locked --offline -p relay-core --features native-multimodel --test native_models
```
