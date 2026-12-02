# Checkpoints

The shard committer performs checkpoints for explicit requests and WAL size
or transaction-count thresholds. Recovery uses the same pager operation
after replaying a complete commit. A normal checkpoint has three durability
barriers, in order.

1. Flush dirty tree and overflow pages, write the replacement freelist and
   synchronize the page file. These images share one file. The sync also
   runs when the freelist is empty. The replacement chain uses reusable
   IDs or new pages, preserving the prior checkpoint's chain and pages
   still referenced by readers.
2. Write both checksummed metadata slots and synchronize the page file.
   Each slot names the root, sequence, new freelist and allocator high-water
   mark. If the file has an unreachable tail above that mark, truncate and
   synchronize it before proceeding.
3. Reset the WAL and synchronize the reset. The complete pre-checkpoint
   WAL remains available until the root and freelist are durable. During
   recovery a torn WAL tail can require a separate truncate and sync before
   the checkpoint.

The serialized committer owns publication. A snapshot can still read its
original pages during checkpointing. The persisted freelist includes
retired pages pinned by a reader because process-local snapshots disappear
on reopen. The running allocator releases those pages only when the last
eligible reader drops its snapshot. An I/O error poisons the writer until
reopen. A memory reservation refusal before freelist allocation is retryable.

## Verification

A two-file VFS trace records tree, freelist and metadata writes, barriers
and WAL truncation. In the 21-version fixture a reader pins 20 retired page
IDs. The previous checkpoint used three page-file syncs and one WAL sync.
The combined barrier uses two page-file syncs and one WAL sync. The
single-version fixture with an empty freelist uses two page-file syncs
and one WAL sync in both versions. The check reads the pinned value,
releases the snapshot and verifies reuse accounting and the latest value
after reopening. [Checkpoint ordering test](../../crates/relay-storage-native/tests/power_model.rs)

The crash matrix interrupts each of the three normal barriers and the
conditional tail-truncation barrier. It tests both foreground and recovery
checkpoints, starting with a prior durable root and freelist. Each failed
sync either loses its pending writes or persists them before reporting
failure. All 16 cases reopen with the last acknowledged sequence and all
32 keys intact. [Power-loss model](../../crates/relay-storage-native/tests/power_model.rs) · [Pinned-page recovery tests](../../crates/relay-storage-native/tests/checkpoint_pins.rs)
