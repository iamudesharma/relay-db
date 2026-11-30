# Native I/O

The VFS trait is synchronous and requires exact positioned reads and writes,
length, truncation and a file synchronization barrier. The standard backend
uses Unix `FileExt` or Windows `seek_read` / `seek_write`. It retries
interruption and short transfers, reports EOF or write-zero, and checks
offset arithmetic before I/O. Commits run on a dedicated shard thread.
Direct reads may do blocking I/O and belong on storage workers.

The file-based engine takes an advisory exclusive lock on its data handle
before opening its WAL. Snapshots retain that handle even after the engine
enters shutdown. A caller supplying raw VFS handles owns exclusivity.
Synchronization uses Rust's `File::sync_all` and assumes a cooperating
filesystem and device. File-creation directory barriers, preallocation and
platform-specific profiling remain open. [Fault model](FAULT_MODEL.md).

## Phase 8.1 Apple flush check

The installed Rust 1.95.0 standard-library source maps both `File::sync_all`
and `File::sync_data` to `fcntl(F_FULLFSYNC)` on Apple targets. The optimized
ARM64 lab binary also aliases both symbols at the same address. The raw
baseline configures SQLite's `fullfsync` and `checkpoint_fullfsync` and redb
immediate two-phase writes. The embedded SQLite fixture keeps production
settings. These checks inspect implementation and linkage. Linux, Windows,
system-call tracing and physical power interruption remain separate tests.
[Rust Unix filesystem source](https://doc.rust-lang.org/src/std/sys/fs/unix.rs.html) ·
[SQLite fullfsync pragma](https://www.sqlite.org/pragma.html#pragma_fullfsync).
