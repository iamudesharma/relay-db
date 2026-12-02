# Catalog archive and offline cutover checks

Format 4 uses a native logical catalog archive and native shard archives. Legacy formats 2 and 3 contain a SQLite catalog and independent or shared native shards. The compatibility build converts these archives into a fresh root while preserving signer, event stream, credential and subscriber identities. Ordinary restore and cross-engine conversion rotate signer and stream identities. [Archive and cutover contract](../../../native/BACKUP_RESTORE.md)

## Focused tests

```sh
cargo test --locked -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal --lib backup::tests
cargo test --locked -p relay-core --all-features --lib backup::tests
cargo test --locked -p relay-core --all-features --test backup --test layout_conversion
```

Three native-only unit tests passed for catalog corruption, interrupted archive creation and restore, and shared WAL restore. Five dual-build unit tests passed, including cross-engine interruption and legacy catalog cutover with an active event cursor, one-time resume state, a revoked credential, an idempotency receipt and a tenant purge journal that resumes at startup. Eleven dual-build integration tests passed across the backup and layout conversion fixtures. [Native-only unit log](native-only-unit.log) · [Dual unit log](dual-unit.log) · [Dual integration log](dual-integration.log)

## Frozen CLI fixture

```sh
python3 -B scripts/phase15_2/verify_legacy_native_archive.py \
  --frozen target/phase15-1-frozen/relaydb \
  --compatibility target/phase15-2-dual/release/relaydb \
  --native target/phase15-2-native-only/release/relaydb
```

Both two-shard fixtures passed with the final pinned release binaries. The frozen Phase 15.1 release created the format 2 independent and format 3 Global archives. Current software required explicit conversion and left the source archives byte-for-byte intact. The Native-only CLI verified the original document and idempotency receipt, rejected the revoked credential, and reopened a restored format 4 archive. The reports record binary hashes, source archive hashes and restored files. Credentials and database records stayed within the temporary fixtures. [Final release capture](final-release-cli.json) · [Earlier release capture](frozen-cli.json)
