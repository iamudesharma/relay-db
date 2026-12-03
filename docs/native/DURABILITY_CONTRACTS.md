# Native durability contracts

RelayDB acknowledges a native transaction after its complete commit frame and its prerequisite page images have passed the configured durable barrier. The shard publishes the new root after that barrier. In a shared domain, the barrier covers the actual appended bytes for every member, and each shard publishes and acknowledges its own outcomes. A failed append or barrier can leave a complete commit behind. Recovery resolves the result, and an idempotency key lets the application retry a timed-out write safely.

| Boundary | Contract |
| --- | --- |
| Process crash | Recover all acknowledged transactions. Replay checksummed, complete commits in sequence. A complete unacknowledged commit can survive an ambiguous reply. A transaction's records publish together. |
| Operating-system crash | The same recovery rules apply when the OS and filesystem honor successful sync ordering and preserve durable namespace operations. The WAL remains until the data and metadata checkpoint is durable. Torn or corrupt complete frames fail closed. |
| Physical power loss | Survival depends on the entire filesystem, driver, controller and device honoring the flush and ordering contract. The tested macOS calls request different flush strengths. Physical interruption remains a deployment qualification gate. |
| SQLite balanced | Shard writers can explicitly select SQLite WAL with `synchronous=NORMAL`. Recent acknowledgements can be lost on an OS crash or power loss. Catalog and maintenance writes still use `FULL`. Native retains its barrier-before-ack contract. [Runtime profiles](../TRANSACTIONS.md) |

## macOS probe

The standalone probe exercised the SQLite 3.54.1 amalgamation bundled by `libsqlite3-sys 0.40.0` and the Rust 1.96.0 standard library linked into the same arm64 executable. A process-local interposer counted calls entering the original Darwin `fsync` and `fcntl(F_FULLFSYNC)` stubs. It forwarded the original arguments and return values. The trace covers setup, the three SQLite write transactions, a TRUNCATE checkpoint and close. It measures software dispatch on the tested APFS host. [Raw probe and source fingerprints](../benchmarks/phase8-3-native/darwin-sync-probe.jsonl)

| Probe mode | SQL synchronous | Full-sync pragmas | `fsync` | `fcntl(F_FULLFSYNC)` |
| --- | --- | --- | ---: | ---: |
| Rust `File::sync_all` | — | — | 0 | 1 |
| Rust `File::sync_data` | — | — | 0 | 1 |
| SQLite production-style | FULL | both off | 11 | 0 |
| SQLite device-barrier control | FULL | both on | 5 | 6 |
| SQLite relaxed diagnostic | NORMAL | both off | 8 | 0 |

`PRAGMA synchronous=FULL` controls when SQLite requests a barrier. `SQLITE_SYNC_FULL` is a separate flag at the VFS boundary. The bundled `full_fsync` uses the VFS flag to try `F_FULLFSYNC` on macOS and calls `fsync` when no full flush was requested or the full flush fails. The capture includes startup and shutdown calls. Native's file VFS delegates to `File::sync_all` and propagates a sync error. The stronger SQLite setting controls a measured platform difference, while backend algorithms, fallback, scopes and physical media behavior can still differ. [SQLite WAL mode](https://sqlite.org/wal.html) · [SQLite pragmas](https://sqlite.org/pragma.html) · [Pinned Rust implementation](https://github.com/rust-lang/rust/blob/ac68faa20c58cbccd01ee7208bf3b6e93a7d7f96/library/std/src/sys/fs/unix.rs#L1303-L1352) · [Apple fcntl(2)](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fcntl.2.html)

On Linux the native path uses positioned buffered I/O and Rust's file synchronization. `fsync` covers file data and relevant metadata. `fdatasync` may omit unrelated metadata but must commit metadata needed to retrieve the data. File and directory synchronization serve separate purposes when creating or replacing a name. Linux syscall traces and dedicated performance measurements require a Linux host. [Linux fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html)

## Reproduction on Apple Silicon

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example sync_contract
trace="$(mktemp -d)"
xcrun clang -arch arm64 -dynamiclib -std=c11 -O2 -Wall -Wextra -Werror \
    experiments/native-storage/sync_trace/darwin_arm64.c \
    experiments/native-storage/sync_trace/darwin_arm64.S -o "$trace/sync.dylib"
for mode in rust-all rust-data sqlite-production sqlite-device sqlite-normal; do
    DYLD_INSERT_LIBRARIES="$trace/sync.dylib" \
        experiments/native-storage/target/release/examples/sync_contract "$mode"
done
```
