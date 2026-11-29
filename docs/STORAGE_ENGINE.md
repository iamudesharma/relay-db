# Storage engine

The engine boundary defines read and write operations independently of worker
threads. The SQLite implementation owns connections and translates operations
into parameterized statements. The catalog currently uses SQLite directly.

Each shard starts one writer and a configurable pool of readers. Each
connection uses a 512 KiB SQLite page-cache target. Writer queues accept 16 jobs
by default. A write job accepts at most 32 mutations with up to 128 KiB of
combined document bodies, and individual bodies are capped at 32 KiB. Each
reader queues two jobs. Queue saturation returns an overload error. Reads may
request up to 100 records. An administrator's SQL query has a result payload
limit and a VM instruction budget.

SQLite's built-in WAL auto-checkpoint runs independently for each file.
Schema version 1 uses a composite primary key for tenant, collection and
record ID. The adapter verifies SQLite 3.51.3 or newer before enabling WAL.
