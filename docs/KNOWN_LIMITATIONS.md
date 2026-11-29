# Known limitations

- Phase 1 runs locally through the embedded library and CLI.
- One runtime owns the data directory, and each shard has one active writer.
- Transactions are tenant-scoped write batches. Read/write transactions and
  idempotency keys are future work.
- Process exit recovery is covered by a test. Power loss, disk-full handling,
  backup and restore, and platform-specific fault cases need separate testing.
- Shards are loaded eagerly. Per-tenant scheduling, aggregate memory budgets,
  quotas, disk thresholds and operational metrics are future work.
- A single-node installation has no machine-level high availability.
