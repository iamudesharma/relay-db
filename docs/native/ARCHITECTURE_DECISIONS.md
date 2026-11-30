# Native architecture decisions

Keep the Phase 8 worktree's 4 KiB copy-on-write B+tree with full-page WAL and a
single writer per physical shard. This combines the preferred page-oriented
WAL design with immutable versions for snapshots. Retain format v1 for the
recovery-hardening milestone. Format v1 remains experimental.

| Candidate | Evaluation for RelayDB |
| --- | --- |
| A. Mutable B+tree with WAL | Sequential durable commits and bounded ordered lookups fit the workload. Mutable pages require an additional snapshot version mechanism and carefully coordinated checkpoints. |
| B. Copy-on-write B+tree with durable root publication | Stable roots simplify read visibility. The Phase 7.1 redb profile found a median 8.12 ms in sync calls for a 32-record write under its strict configuration. Copying paths and reclaiming versions add write and memory costs. |
| C. Log-structured merge tree | Buffered writes and group commit fit ingestion. Compaction, read amplification and stalls add scheduling risks to a voice workload with concurrent history reads. |
| D. Full-page WAL plus versioned B+tree | Adopt this existing implementation. It amortizes barriers across independently recoverable transactions, keeps prefix and range access ordered, and supports redo without undo. Full-page WAL and path copies make write amplification a primary benchmark metric. |

The Phase 7.2 SQLite runtime is the comparison to beat. At 1,300 offered
requests/s on four shards over 300 seconds, it delivered 1,040 read QPS,
8,320 write rows/s, 0.31 ms read p99 and 14.70 ms write p99 with zero refusals.
Its fast closed-loop cases used separately measured concurrency and batching.
The earlier raw native experiment is useful for choosing experiments. Its raw
key/value cases do not establish an advantage over the Phase 7.2 runtime.

SQLite illustrates page layout, WAL read marks and checkpoint progress,
freelist handling, and the value of a narrow OS interface. RelayDB keeps
immutable roots within a shard process and logs full images for redo.
[SQLite pager architecture](https://sqlite.org/arch.html) ·
[WAL and snapshots](https://sqlite.org/wal.html) ·
[WAL-index format](https://sqlite.org/walformat.html) ·
[Pages and freelist](https://sqlite.org/fileformat.html) ·
[VFS](https://sqlite.org/vfs.html) ·
[Atomic commit assumptions](https://sqlite.org/atomiccommit.html).

redb illustrates copy-on-write trees, commit slots, transaction-scoped page
ownership and caching. RelayDB's independent WAL commit records can share a
durability barrier. [redb 5.0 design](https://github.com/cberner/redb/blob/v5.0.0/docs/design.md) ·
[redb 5.0 source and API](https://docs.rs/crate/redb/5.0.0).

PostgreSQL illustrates coordinating WAL flushes across independently ordered
transactions. Native RelayDB publishes after the barrier and keeps
asynchronous acknowledgement out of this milestone.
[PostgreSQL WAL](https://www.postgresql.org/docs/current/wal-intro.html) ·
[Flush and checkpoint configuration](https://www.postgresql.org/docs/current/wal-configuration.html) ·
[Asynchronous commit](https://www.postgresql.org/docs/current/wal-async-commit.html).

RocksDB's grouped writes inform admission and queue draining. Its tuning
guide makes the costs of compaction, write stalls and amplification explicit.
[RocksDB WAL performance](https://github.com/facebook/rocksdb/wiki/WAL-Performance) ·
[RocksDB tuning](https://github.com/facebook/rocksdb/wiki/RocksDB-Tuning-Guide).

TigerBeetle's deterministic simulation motivates reproducible I/O fault
schedules, independent checksums and bounded resource use.
[TigerBeetle architecture](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/ARCHITECTURE.md) ·
[Deterministic simulator](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md).

These are architectural references. No external engine code is vendored into
the native crate. RelayDB is MIT. SQLite's public-domain code and the licensed
redb research dependency remain outside the kernel's persistence path.
