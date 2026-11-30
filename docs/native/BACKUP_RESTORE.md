# Single-shard native backup and restore

`Engine::backup_to` writes sorted logical key/value records from one immutable
snapshot. The archive includes the source sequence and a checksummed record
count. The bytes are reread and verified before success. The destination must
be new. An incomplete archive fails verification.

`Engine::restore_new` verifies the stream, commits into an isolated staging
shard, checkpoints it and publishes its complete data image using an
exclusive hard-link operation to a new path. Application keys and values,
including receipts and events, are unchanged. The restored kernel has new
physical commit sequences. Callers must exclusively manage the target path
and its WAL sidecar during restore. Unix synchronizes publication metadata.
Archive format validation is not cryptographic authentication.

Catalog-aware multi-shard publication and recovery of abandoned staging
directories after process interruption remain open. Use the SQLite runtime's
existing coordinated backup for production roots.

Phase 8.2 did not add catalog-wide backup. Single-shard logical archives
continue to select one committed snapshot. A future shared-WAL backup
must retain all participating shard frontiers through publication.
