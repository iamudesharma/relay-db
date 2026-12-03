# Native storage limits

- SQLite is the production backend. Native layout selection is explicit. The embedded native adapter implements documents, declared indexes, voice and memory. SQL queries and SQLite-specific maintenance require a SQLite layout.
- The admission budget covers native resources and estimated runtime work. Process RSS also includes the allocator, executor, catalog and caller-owned data. [Memory accounting](GLOBAL_MEMORY_BUDGET.md)
- Individual native values support up to 64 KiB. Long snapshots can exhaust the retirement budget and produce explicit write backpressure. Checkpointing currently runs on the committer.
- The catalog archive covers a drained native runtime root. Shared-domain experiments have separate segment retention requirements. [Backup and restore](BACKUP_RESTORE.md)
- Shared WAL, graph and vector foundations are experimental. Cross-shard atomic transactions, openCypher, HNSW and automatic promotion fall outside the supported contract.
- Hardware power-loss behavior and Linux/Windows performance qualification remain open. Complete-frame corruption and missing authoritative WAL data require intervention.
