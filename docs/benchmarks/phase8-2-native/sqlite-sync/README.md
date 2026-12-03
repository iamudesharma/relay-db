# SQLite VFS sync measurements

The embedded `storage_lab mixed runtime*` benchmark registers a process-local SQLite VFS before opening the catalog or any physical shard. SQLite commit hooks, WAL hooks and SQL trace callbacks observe logical events. A WAL checkpoint can synchronize both the WAL and the database, so the benchmark measures each call to the underlying file's `xSync` method directly. Registration and instrumentation live in the standalone research executable. [Implementation](../../../../experiments/native-storage/examples/storage_lab/sqlite_sync.rs)

The first snapshot follows fixture creation or copying, database opening and baseline metric collection. The second follows queue shutdown and joining all admitted requests. Both snapshots precede ordinary database shutdown. `result.sqlite_vfs_sync` contains the differences in completed calls, elapsed nanoseconds, failures and the mode flags SQLite passed. The four rows cover the main database, WAL, rollback journals and other files, as identified by SQLite's open flags. The total is the elementwise sum. Concurrent calls can overlap, so accumulated duration can exceed wall time. [Measurement boundaries](../../../../experiments/native-storage/examples/storage_lab/runtime.rs)

In the SQLite arm, counters cover catalog and shard connections. In the native arm, the same counters cover SQLite files such as the catalog, while `native_vfs_per_shard` covers the native data and WAL files. A zero is meaningful only with an instrumented capture. Earlier binaries expose no SQLite xSync measurement. Each call is one SQLite file synchronization request. The operating system and device determine its physical effect. Directory synchronization performed inside a separate VFS method, such as a file deletion, falls outside this count.

The matched `audited-runtime` suite uses four shards, identical seed, 80% reads, 32-record writes, 1,300 offered requests/s and 60 seconds per arm. It runs the normal SQLite connection, native engine and SQLite with device-barrier settings consecutively. The latter enables `fullfsync` and `checkpoint_fullfsync` on each SQLite shard writer. `SQLITE_SYNC_FULL` and `SQLITE_SYNC_NORMAL` record the mode requested at the VFS boundary. `SQLITE_SYNC_DATAONLY` can accompany either mode. The report reconciles every raw counter with its per-file-class breakdown. The JSONL environment row identifies the source and executable digests. [Report](../REPORT.md) · [Suite](../../../../scripts/benchmark_phase82.py)

```sh
cargo test --offline --locked --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
python3 scripts/benchmark_phase82.py experiments/native-storage/target/release/examples/storage_lab audited-runtime.jsonl --suite audited-runtime
```

Set `RELAY_BENCH_FIXTURES` to the shared closed fixture directory when reproducing the cached-fixture run. Each arm copies the fixture into private temporary storage. The integration test exercises rollback journaling, WAL FULL synchronization, an overlapping reader snapshot, a database checkpoint, read-only access, reopening and an injected synchronization error. [Test results](verification.txt)
