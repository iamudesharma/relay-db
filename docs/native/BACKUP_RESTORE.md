# Backup and restore

## Catalog-coordinated runtime backup

`Database::backup_coordinated` supports a complete native-layout catalog as well as the existing SQLite layout. It acquires the runtime’s exclusive maintenance gate, drains the catalog worker and all admitted shard work, unloads the shards and holds the data-directory lock during capture. The catalog routing snapshot and all shard archives therefore represent a common quiescent boundary for writes through that runtime. Direct filesystem modification or bypassing the runtime’s ownership contract falls outside that guarantee.

Current Native roots create format 4 archives. The manifest binds the SHA-256, source sequence and record count of the logical `catalog.archive` to the shard inventory. It also records each shard archive’s SHA-256, ID, generation, source sequence and record count. The optional durability marker describes shared WAL membership. The catalog archive preserves routes, grants, credential hashes, subscriber state and maintenance metadata. The native shard archives materialize primary and overflow values, indexes, authoritative vectors, receipts, outbox events and durable voice and memory keys. Reconstruction uses the logical archives and does not need the source WAL.

`Database::restore_backup` reserves a new destination and writes a durable incomplete marker. It checks each staged file against its manifest digest, validates the catalog against its declared format and checks the physical inventory. Native restore revalidates each logical archive’s checksum, sequence, record count and shard identity. Ordinary restore preserves existing API-key grants and rotates the catalog signer and shard generations. Obtain new signed sessions and event cursors after restore. The layout marker and directories are synchronized before the incomplete marker is cleared.

Format 1 is the SQLite catalog and shard format. Formats 2 and 3 contain a SQLite catalog with independent or shared native shards, respectively. A compatibility build can restore those formats for use with the legacy release. Use explicit offline conversion for a current Native root. A Native-only build restores format 4 archives and requires the shared WAL feature for archives with that durability layout.

If backup or restore is interrupted, opening the incomplete destination fails. A trusted owner can call `Database::quarantine_interrupted_backup(path)` to acquire the directory lock and move that entire incomplete directory to a unique sibling quarantine. The call returns the preserved path. A fresh call to backup or restore can then use the original destination. Completed destinations are ineligible and active operations hold the directory lock. Local filesystem semantics must support the archive’s same-directory hard link and synchronized publication.

## Single native shard

`Engine::backup_to` streams sorted logical records from an immutable snapshot, checks its CRC, count and footer, rereads the completed file, and synchronizes its parent directory. `Engine::restore_new` streams into a fresh staging database, checkpoints it, then publishes an exclusive hard link to a new path. The kernel can assign new physical commit sequences during logical reconstruction. The catalog manifest preserves the source sequence for audit.

## Verification

```sh
cargo test -p relay-core --features native-storage --test backup
cargo test -p relay-core --features native-storage --test voice native_catalog_restore
```

The two-shard round trip checks routing under the original credentials, large documents, versions, idempotent retry, durable event identity and replay, cursor invalidation and signing-key rotation. Corruption leaves an inaccessible incomplete destination. Quarantine and retry succeed from a known-good archive. The voice test restores a committed turn, context, agent configuration, memory and fencing behavior.

The mixed-model restore test also verifies the backfilled secondary index, graph edge and adjacency and a 3,072-dimensional vector through their normal read APIs. Swapping two checksum-valid archives and their manifest digests still fails the restored shard-ID check. [Mixed-model restore test](../../crates/relay-core/tests/native_models.rs) · [Catalog tests](../../crates/relay-core/tests/backup.rs)

Select Native storage explicitly in a dual-backend CLI. Restore reads the format from the manifest.

```sh
cargo build --locked --release -p relay-cli --features native-storage
target/release/relaydb --native-storage --data-dir "$LIVE_ROOT" backup "$ARCHIVE"
target/release/relaydb --data-dir "$FRESH_ROOT" restore "$ARCHIVE"
```

For a legacy Native root, stop the old runtime and take a fresh format 2 or 3 archive with the original release. Convert it with a current dual-backend CLI. Include `native-shared-wal` in the build for a format 3 archive. The new root preserves the archive’s WAL layout, signing key, event stream identity, credential revocations and subscription state. Both roots carry the same runtime identities, so keep the old root offline while the converted root serves traffic. Complete or resolve any unsupported SQLite partition-move intent before conversion. Supported pending tenant purges resume during Native startup.

```sh
target/release/relaydb --native-storage --data-dir "$FRESH_ROOT" convert-backup "$LEGACY_ARCHIVE"
```

Cross-backend archive conversion continues to regenerate the signer and event stream identities. Archive restore and conversion use fresh destinations and leave source archives intact. An interrupted destination can be quarantined and retried.

For an interrupted destination, `relaydb quarantine-interrupted "$INCOMPLETE_ROOT"` returns the path of the preserved directory. The subprocess regression terminates after writing one shard during backup and during restore, and verifies both paths can be reused after quarantine.

Backup uses the live catalog engine and charges native shard archive scans to the runtime’s global native memory budget. Restore verifies the catalog and processes the shard archives sequentially in a fresh destination. [Interrupted-process recovery](../benchmarks/phase8-2-native/durability/catalog-abrupt-test.txt) · [Phase 15.2 archive checks](../benchmarks/phase15-2-stabilization/archive/README.md)
