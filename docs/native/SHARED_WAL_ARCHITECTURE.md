# Shared native WAL runtime

The experimental `relay-core/native-shared-wal` feature connects the existing embedded scheduler to physical shared durability domains. An authenticated tenant still reaches its assigned physical shard through the catalog. Every shard retains its own page file, B+tree, point-in-time snapshots, ordered committer, secondary indexes, outbox and idempotency receipts. The coordinator sees bounded, checksummed envelopes from completed shard-local preparation. It appends them to one segment in that domain and synchronizes it before releasing the shard committers to publish their roots and complete their requests.

## Identity and frontiers

| Identity or frontier | Meaning |
| --- | --- |
| Catalog physical shard ID | Stable routing identity in the catalog and the native shard record. |
| Domain-local shard ID | One-based index into the ordered group membership persisted in `native-layout`. Segment envelopes use this ID. |
| Storage generation | Native shard generation used by event cursors. Logical restore rotates it. |
| Engine transaction ID and commit sequence | The native WAL identifies each logical transaction and the order observed within its shard. |
| Domain log position | Segment number and byte offset ordered within one physical domain, with a shard-local envelope number. |
| Durability | A successful segment synchronization covers every complete envelope released by that barrier. |
| Publication | Each shard publishes its own ordered root after synchronization. Readers may see one shard advance before another. |
| Checkpoint and retention | A shard's progress follows synchronized data and metadata. A segment can be retired after every shard represented in it has reached its end frontier. |

Shard committers prepare callbacks against their local committed or staged predecessors. A rejected predicate, version check or index update leaves its logical transaction unapplied while other eligible transactions may commit. A shared barrier can cover transactions from several shards and several transactions per shard. It confers neither global publication order nor cross-shard transaction atomicity. The tenant API continues to execute each transaction within one partition.

## Recovery and failure scope

Complete commit envelopes are eligible for shard-local ordered replay. A failed append or synchronization can leave a complete unacknowledged transaction on storage. The failed domain rejects further synchronization until reopen. Other domains retain independent coordinators and failure states. The original idempotency key resolves an ambiguous application retry under the existing semantics.

The catalog marker records the full group inventory and ordering. Reopen requires the same layout, a matching inventory, and the authoritative files of every cataloged domain. A missing segment, mismatched shard binding or invalid metadata rejects startup. When copying a closed root, keep its catalog and native files together. The runtime exposes no online group reconfiguration, physical shard deletion or shard reuse in this mode. Use logical export into a fresh root for layout migration. [Durability groups](DURABILITY_GROUPS.md) · [Kernel recovery](RECOVERY.md)

## Coordinated backups

The backup gate drains previously admitted work and the runtime's shard workers. Shared engines stay owned by their domains as the backup reads the quiescent committed roots. A failed coordinator requires reopening before backup. The format-3 backup contains the standalone SQLite catalog, one verified logical native archive per physical shard, and the ordered durability layout. It carries source commit sequences and shard generations. A restore creates new domains and durable segments and imports only verified archive values. It checks the archive's physical identity and generation, rotates event generations and the signing key, and publishes the destination last. Source WAL segments are unnecessary once the logical archive is complete. Directory quarantine remains available after an interrupted backup or restore. [Backup contract](BACKUP_RESTORE.md)
