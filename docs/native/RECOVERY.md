# Recovery

Open chooses the newest checksum-valid metadata copy. It parses the WAL
before replay, validates complete frames and applies contiguous newer
commits in order. Full images redo data writes, and allocation and
retirement deltas restore free-page membership. An incomplete final frame
may be truncated within the sequential-append fault model. Complete
checksum failures stop recovery and preserve the WAL for diagnosis.
A nonempty WAL beside an empty data file fails open.

A failed write or sync can leave complete transactions in the WAL. Reopen
can make them visible, and an idempotency receipt is the application retry
mechanism. Recovery validates the log using a reusable frame, retains
budgeted offsets for outstanding page images, and replays each committed
transaction directly from those offsets. Only committed images extend the
allocator. Recovery checkpoints the replayed state before resetting the WAL.
Physical power-loss and deployment-scale restart times remain release gates.
[Memory and interruption regressions](../benchmarks/phase8-2-native/durability/memory-reopen.json)

With the experimental shared durability mode, recovery first validates the catalog layout and the persisted bindings between shard data and its authoritative WAL domain. Segment checksums, complete envelopes and shard-local sequences determine replay. A shared-domain sync failure requires reopen for that domain. Successful shard publication is independent, even when several shards share the same durable barrier. The retained log supplies redo until each corresponding shard has completed its data and metadata barriers. [Shared WAL recovery](SHARED_WAL_ARCHITECTURE.md) · [Segment retention](WAL_SEGMENTS.md)

The shared backup regressions pause a prepared commit under an authenticated lease and check that coordinated backup waits for the acknowledged value. A process exits during format-3 restore after the first shard. The test verifies that the incomplete destination refuses to open, then quarantines it and retries from the original archive. Both tenants recover on their recorded physical shards. [Backup ordering test](../../crates/relay-core/src/database.rs) · [Restore interruption test](../../crates/relay-core/src/backup.rs)
