# Phase 8.2 verification

On November 30, 2026, the frozen qualification source passed both workspace configurations on the Apple M1 Pro development host. The native adapter is opt-in. The feature-enabled CLI, native catalog recovery, index and model APIs, voice, scheduler group ordering, overflow reclamation and checkpoint fault matrix ran in the all-features suite.

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` and the equivalent command for the standalone experiment manifest | Passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | [Passed](clippy.txt) |
| `cargo clippy --workspace --all-targets --all-features -- -D warnings` | [Passed](clippy-features.txt) |
| `cargo test --workspace` | [116 passed, 2 ignored](default.txt) |
| `cargo test --workspace --all-features` | [155 passed, 2 ignored](features.txt) |
| `cargo build --release` | [Passed](release.txt) |
| `cargo test --manifest-path experiments/native-storage/Cargo.toml --all-targets` | [6 passed, 1 ignored](harness.txt) |
| `cargo clippy --manifest-path experiments/native-storage/Cargo.toml --example storage_lab -- -D warnings` | [Passed](harness-clippy.txt) |
| `cargo test -p relay-storage-native --features secondary-index-research` | [56 passed](secondary.txt) |
| `cargo test -p relay-storage-native --features shared-wal-research` | [62 passed](shared.txt) |
| `cargo test -p relay-core --features native-storage` | [75 passed, 2 ignored](native.txt) |
| `cargo test -p relay-core --features native-multimodel` | [76 passed, 2 ignored](models.txt) |

Cargo dependencies were locked and cached. Workspace server tests used local loopback sockets. The two ignored workspace entries are subprocess fixtures `unclean_exit_child` and `uncommitted_writer_child`. Their parent recovery tests start and terminate them explicitly. The standalone experiment uses the same arrangement for `writer_child`. The totals from different configurations overlap.

The two-file fault model exercises retained and lost writes on an ambiguous sync, including checkpoint recovery. Real physical power loss, non-Apple storage controllers and Linux/Windows runtime qualification remain open. [Fault boundaries](../../../native/FAULT_MODEL.md) · [Checkpoint sequence](../../../native/CHECKPOINTS.md) · [Audited source delta](../source/audited.patch.gz)
