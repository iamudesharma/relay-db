# Storage engine

RelayDB's runtime is Rust. The initial physical engine is SQLite in C, bundled
with the pinned rusqlite dependency. Public request, response and top-level
error types are engine-neutral. Internally a SQLite adapter implements read
and write interfaces. The catalog uses SQLite directly.

Each shard starts one writer and a configurable pool of readers. Each
connection uses a 512 KiB SQLite page-cache target and a 64-statement prepared
cache. Realtime queues accept 16 jobs by default, with eight additional slots
for bulk and per-tenant limits in each lane. A voice lane is served first so
session transitions bypass document and bulk traffic. The scheduler runs up to
four realtime jobs before servicing queued bulk. The writer coalesces up to 16
already-queued document transactions, or 1 MiB of estimated payload, into one
durable SQLite transaction. Every request in the group is acknowledged only
after that commit. If one request fails, the group is rolled back and replayed
one request at a time, preserving request-level atomicity.

Across all shards, serialized write jobs use a 16 MiB admission budget, at
most 8 MiB of it for bulk, plus a 4 MiB reservation for voice work. A write job
accepts at most 32 mutations with up to 128 KiB of combined document bodies,
and individual bodies are capped at 32 KiB. Each reader queues two jobs and a
caller reserves a slot with a 10 ms bounded wait before an overload error.
Reads may request up to 100 records. Administrative SQL has a result payload
limit and a VM instruction budget.

Authentication resolves a token through a bounded 4,096-entry route cache that
carries the same revocation flag as active grants and is cleared on revoke,
tenant purge, or partition move.

SQLite's built-in WAL auto-checkpoint runs independently for each file. Shard schema v6 adds leases, playback alignment, context versions, memory,
optional snapshots and tool receipts to durable voice session and turn storage.
The durable outbox retains the change labels added in v4. Catalog schema v3
stores grants, signing keys and subscription checkpoints. It stores JSON text and indexes the composite tenant, partition, collection
and record key. Startup verifies the SQLite WAL fix and exercises JSONB, FTS5,
authorizer and backup support. The [checklist](../TODO.md) tracks conversion to
JSONB, hot relational columns and additional indexes.

## Backup and restore

Backup closes local workers while retaining the exclusive data-directory lock.
The SQLite Backup API creates standalone snapshots for the catalog and each
shard while RelayDB writes are stopped. The CLI works offline and requires new
destination directories. Restore validates file checksums, SQLite integrity,
catalog references and shard identity before marking the result usable.
Snapshots archive all tenants and their credential digests. Restrict access to
them as you would the live data directory. Checksums detect corruption.
Authenticating the archive across an untrusted distribution channel requires
separate signing or authenticated storage.

Coordinated backups during live writes and fault testing across power loss are
tracked separately. [SQLite backup API](https://sqlite.org/backup.html).


Shard schema v7 adds scoped memory records and an FTS5 index. Shard schema
v8 adds per-partition stream generations, event retention and a ledger for
compatible online migrations. Shard schema v9 tracks retained-event counts so
pruning scans only evicted events. Catalog schema v4 adds placement weights,
administrative audit and journals for partition moves and tenant purge.
[Phase 5 storage operations](PHASE5.md).
[Phase 7.2 runtime optimizations](PHASE7_2.md).


Phase 7 evaluates native Rust engines and documents a separate redb prototype.
The [engine decision and measurements](PHASE7.md) explain the remaining
requirements for a native backend. SQLite remains the production engine.

Phase 8 starts a parallel native Rust kernel in `relay-storage-native`: a
checksummed page store, append-only WAL, native group commit, copy-on-write
B+tree, concurrent read snapshots, checkpointing and snapshot-safe page
reclamation. It is experimental and opt-in through the `native-storage`
feature; the [native kernel contracts, tests and measurements](NATIVE_STORAGE.md)
track its remaining correctness and integration gates.
