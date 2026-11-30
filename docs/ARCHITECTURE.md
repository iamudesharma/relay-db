# ADR 001 · Embedded-first sharded database

Accepted for Phase 1.

RelayDB owns a directory. A versioned SQLite catalog maps tenant-scoped logical partitions to physical
shards and stores hashed API keys. Each physical shard owns a separate SQLite
WAL database. Shards are opened when the runtime starts. The catalog remains the
source of truth across restarts. Increasing the configured shard count adds
capacity without changing existing mappings. Initial placement picks the shard
with the fewest assigned partitions, breaking ties by shard ID.

Storage runs on dedicated threads. The catalog and each shard writer have a
bounded queue. Each shard has a configurable pool of read-only connections with
bounded queues. Full queues return an overload error to callers. Application
clients use a partition-bound session issued by authentication. Only the trusted
local database owner can provision tenant partitions or run shard-wide parameterized SQL.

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

The follow-up architecture review is recorded in [correctness contracts](CORRECTNESS_CONTRACTS.md).

The loopback server uses a shared versioned protocol for HTTP and WebSocket.
Each shard appends outbox records atomically and maintains a bounded replay ring.
Realtime and bulk writes use distinct lanes. RAM-only state has separate admission and fan-out.

## Proposed partition storage policy

Keep a versioned backend and durability class on each catalog partition route.
A route identifies its authoritative physical shard and engine. Resolving the
route once gives reads, writes, replay, and retry handling the same authority
for a record. Keep SQLite as the default durable engine for transactional and
write-heavy collections. A redb-backed partition would be opt-in for bounded
key and ordered-index queries after it passes runtime and operational parity.
RAM-backed state uses the existing ephemeral APIs with bounded resources,
versioning and TTL, and has no durable receipt or restart replay.

Leave the application protocol unified and expose engine-specific capabilities
on the resolved scope. Bind authorization to the logical partition before
resolving storage. The transaction admission path must resolve all targets
and reject a request spanning engines or physical transaction scopes before
any work is queued. A transaction currently takes one authenticated partition,
which already enforces the scope boundary. Enabling a second durable engine
would require catalog layout versioning, explicit unsupported-operation errors,
and tests that demonstrate zero side effects on rejection. No placement rule
should change the engine of an existing record during request dispatch.

A possible future read projection would advance a persisted source-generation
cursor over the authoritative transactional outbox. Apply each change and its
event identity atomically in the destination, then persist the cursor. Retries
after an interrupted cursor write would reapply idempotently. A retention gap
or source generation change requires a verified scoped rebuild from a snapshot
and replay from its boundary before the projection can serve queries again.
Projected reads would be eventually consistent and expose their watermark.
Read-after-write and authoritative reads would use the original engine. See
[Phase 7.1](PHASE7_OPTIMIZATION.md) for the adoption evidence and remaining gates.
