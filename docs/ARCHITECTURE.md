# ADR 001 · Embedded-first sharded database

Accepted for Phase 1.

RelayDB owns a directory. A versioned SQLite catalog maps tenants to numbered
shards and stores hashed API keys. Each physical shard owns a separate SQLite
WAL database. Shards are opened when the runtime starts. The catalog remains the
source of truth across restarts. Increasing the configured shard count adds
capacity without changing existing mappings. Initial placement picks the shard
with the fewest assigned tenants, breaking ties by shard ID.

Storage runs on dedicated threads. The catalog and each shard writer have a
bounded queue. Each shard has a configurable pool of read-only connections with
bounded queues. Full queues return an overload error to callers. Application
clients use a tenant-bound session issued by authentication. Only the trusted
local database owner can allocate tenants or run shard-wide parameterized SQL.

The storage interface uses RelayDB commands and result types. The SQLite adapter
translates these into prepared statements. The interface includes atomic write
batches, point reads, paged scans, and a privileged SQL capability. An HTTP or
WebSocket adapter can dispatch authenticated commands without opening storage
connections.

SQLite WAL provides independent write transactions across files and concurrent
readers within each file. A single database file simplifies administration but
serializes all writes. A custom engine would add durability and recovery work
before testing the routing model. Start with bundled SQLite and verify its
runtime version includes the WAL-reset fix. Tokio bounded channels join async
callers to synchronous storage workers without blocking the executor.

- [rusqlite](https://github.com/rusqlite/rusqlite), MIT
- [Tokio bounded channels](https://docs.rs/tokio/latest/tokio/sync/mpsc/), MIT
- [SQLite WAL and WAL-reset fix](https://sqlite.org/wal.html), public domain

Risks include missing shard files, interrupted shard provisioning, unexpected
process termination, queue saturation, and unbounded SQL work. Publish a shard
to the catalog only after its schema is initialized. Startup checks cataloged
shards and refuses missing files. Use WAL with synchronous FULL, bounded input
and results, and a SQLite instruction budget for administrative queries.
