# AI memory and administration

## Memory

The `memory` command uses the authenticated tenant, partition and collection.
A reader can fetch or search memory and a writer can also upsert or delete it.
Collection grants apply to all four actions. Use caller-supplied embeddings
with one dimension count per nonempty collection. Deleting the last entry
allows a new dimension count. Metadata filtering uses exact equality on the
optional `tag`.

| Operation | Bounds and behavior |
| --- | --- |
| `get` | 1–16 IDs in request order. Missing IDs are omitted. Returns Float32 embeddings. |
| `upsert` | 1–16 entries atomically, up to 4 KiB of text per entry, with nonzero finite embeddings of 1–512 dimensions. |
| `delete` | 1–16 IDs atomically. Removes the corresponding FTS5 entries. |
| `search` | Top 1–16 of at most 1,024 entries per collection, with a literal FTS5 phrase, a vector, or both. |

Vector-only search ranks by exact cosine similarity, dot product or negative
Euclidean distance. The hybrid score adds a reciprocal vector rank and a
fixed bonus for a phrase match. Equal scores are ordered by ID. The scope
token is indexed and the query also checks the tenant and partition on the
source table. The score uses no corpus-wide lexical statistics.

Search reads use an independent connection per loaded shard and two shared
admission slots across the process. Memory writes use the bulk queue, with
the existing per-tenant queue admission and process-wide byte budget.
Each request is capped at 256 KiB. The FTS5 phrase uses SQLite's
`unicode61` tokenizer. [SQLite FTS5](https://sqlite.org/fts5.html).

```sh
relaydb --data-dir ./data memory <<'JSON'
{"action":"upsert","collection":"facts","entries":[{"id":"f1","text":"delivery window","tag":"orders","embedding":[1.0,0.5]}]}
JSON
relaydb --data-dir ./data memory <<'JSON'
{"action":"search","collection":"facts","text":"delivery window","embedding":[1.0,0.5],"tag":"orders","distance":"cosine","limit":5}
JSON
```

Set `RELAYDB_API_KEY` in the environment for the example. An HTTP or WebSocket
protocol v1 request wraps the same JSON as `{"op":"memory","request":{...}}`.
The C++ benchmark compares alternate representations and SIMD. Production
memory storage and scoring use Float32 inputs with 64-bit accumulators.
[Benchmark methodology and measurements](BENCHMARKS.md#phase-5-vector-retrieval).

## Shards and maintenance

- The runtime verifies each shard's layout at startup and loads its worker
  threads and reader connections on the first lease. Server idle unloading
  defaults to 60 seconds and preserves the active voice fence and cumulative
  queue metrics. Embedders can call `reap_idle_shards` or `unload_shard`.
- A drain closes admission and waits for leased and queued work. A timeout
  while waiting for leases reopens admission. A shutdown that already began
  finishes closing the workers before a new load can start. An owner drain
  resets a failed load so the next lease can retry.
- Shard expansion preserves current routes. New partitions go to the shard
  with the lowest partition count divided by its weight. Use queue depth,
  wait histograms, admission rejections and placement counts to identify
  pressure before moving a partition.
- A move drains the runtime, journals the old route, copies and verifies
  records, changes the catalog route atomically, and removes the stale copy.
  On restart, the catalog route determines which copy to discard. Existing
  credentials can reconnect. Old cursors return `RESYNC_REQUIRED`; reload a
  snapshot and obtain a fresh cursor. Event IDs and relative order survive
  the move. Active voice sessions receive a new generation and ownership
  must be reacquired.
- `PASSIVE` checkpoints can run during application work. `RESTART` and
  `TRUNCATE` wait for quiescence and return a report per database file.
  [SQLite WAL checkpoint modes](https://sqlite.org/pragma.html#pragma_wal_checkpoint).
- A coordinated backup quiesces admission and drains workers before taking
  SQLite snapshots. The archive is verified against a manifest of SHA-256
  hashes, catalog routes and SQLite integrity checks. Restore uses a new
  directory and rotates signing and stream identity. Embedded callers can
  continue using the same database handle after `backup_coordinated`.
  [SQLite Online Backup API](https://sqlite.org/backup.html).
- `migrate_online` applies the compatible conversation replay index while
  the process stays up. It pauses application admission for DDL and records
  progress per shard. The operation is retryable and can be rerun after
  adding shards. Version upgrades required by a new binary run at startup.
- Trusted runtime maintenance returns protocol `MAINTENANCE` and HTTP 503
  for requests that arrive during the protected interval. Application
  credentials have no access to administrative methods.

## Owner commands and configuration

The local CLI opens the data directory exclusively. Stop the standalone
server before running owner commands. An embedded host can call the same
administrative methods on its live database handle.

| Command | Purpose |
| --- | --- |
| `status` / `doctor` | Report placement counts, weights, worker state and queue metrics, or run SQLite integrity and foreign-key checks. |
| `shard-weight SHARD WEIGHT` | Set placement weight from 1 to 100 for future assignments. |
| `partition-move TENANT PARTITION TARGET` | Move one partition to an existing shard. Repeat per partition for a distributed tenant. |
| `checkpoint --tier passive\|restart\|truncate` | Checkpoint the catalog and every shard. |
| `migrate` | Apply the compatible conversation replay index. |
| `event-retention TENANT PARTITION COUNT` | Prune and maintain the most recent 1–4,096 change events. The default is 4,096. |
| `tenant-purge TENANT --confirm` | Remove live durable scope data, credentials, checkpoints and ephemeral state. Interrupted purges resume at startup. |
| `audit --after ID --limit N` | Page through local administrative activity. |
| `backup DESTINATION` / `restore SOURCE` | Create or restore a verified archive. |

Purging is logical deletion. Manage backup lifetimes separately from live
retention. Some deleted bytes can remain in SQLite free space, WAL files
or filesystem snapshots. The purge retains an anonymous audit entry.
The audit is stored in the local catalog and includes placement changes,
partition moves, credential issuance and revocation, retention, compatible
migrations and backup requests. It is writable by the local data-directory owner.

The `tenant_documents` wire command accepts a collection, document ID and
up to eight partition IDs. It returns a versioned document or null for each
partition in request order. It requires the tenant-reader role and respects
collection grants. Each shard performs an independent read, so writes may
occur between reads.

The CLI accepts a JSON configuration file via `--config` or
`RELAYDB_CONFIG`. CLI flags take precedence over environment variables, then
file values, then defaults. The following file shows supported fields.

```json
{
  "data_dir": "./data",
  "initial_shards": 2,
  "readers_per_shard": 2,
  "queue_capacity": 16,
  "idle_unload_seconds": 60,
  "listen": "127.0.0.1:7400",
  "max_connections": 128
}
```

| Field | Environment | CLI |
| --- | --- | --- |
| `data_dir` | `RELAYDB_DATA_DIR` | `--data-dir` |
| `initial_shards` | `RELAYDB_INITIAL_SHARDS` | `init --shards` |
| `readers_per_shard` | `RELAYDB_READERS_PER_SHARD` | `--readers-per-shard` |
| `queue_capacity` | `RELAYDB_QUEUE_CAPACITY` | `--queue-capacity` |
| `idle_unload_seconds` | `RELAYDB_IDLE_UNLOAD_SECONDS` | `--idle-unload-seconds` |
| `listen` | `RELAYDB_LISTEN` | `serve --listen` |
| `max_connections` | `RELAYDB_MAX_CONNECTIONS` | `serve --max-connections` |

A zero idle timeout disables automatic unloading. Other supported limits
include 1–64 shards, 1–8 base readers per shard, 1–128 queue slots and up
to 4,096 loopback connections.
