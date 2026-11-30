# Shared WAL research

The `shared-wal-research` feature adds an isolated tagged-log coordinator.
Frames carry a physical shard ID, shard-local transaction sequence, byte
offset and independent header and payload checksums. Submitting a group
appends every frame to the same log and acknowledges offsets after its actual
sync. A write or sync error poisons the coordinator. Reopen verifies complete
frames, preserves independent shard-local ordering and can recover a complete
unacknowledged prefix. This provides no cross-shard atomicity.

The research log has finite group and log sizes. It has no live B+tree
publication or reclamation. A production design needs per-shard durable
checkpoint frontiers, retention governed by the oldest frontier, and a
recovery protocol spanning all attached shards. The benchmark groups opaque
4 KiB records in one, several or eight shard streams per file. It measures
the synchronization mechanism, without full shard engine work.

Phase 8.2 wires the runtime to shard-local group commit. WALs remain
independent across active shards. The isolated shared-log feature does
not provide runtime shard publication or catalog-wide recovery.
