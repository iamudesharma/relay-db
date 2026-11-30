# Physical shards

A native engine owns a single file pair and committer. Independent instances
can commit concurrently. The experimental adapter scopes keys by tenant and
partition, so multiple logical partitions can share one physical shard.
Shared catalog routing, process-wide memory accounting and scheduler
integration remain open for the native runtime. Cross-shard writes have
no atomicity contract.

Separate shard WALs do not imply independent SSD bandwidth. The Phase 7.2
SQLite and legacy raw native results motivate a controlled shard-count and
saturation sweep before considering a shared durability coordinator.
