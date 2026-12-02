# Phase 15.3 Native-only application verification

The frozen macOS Native-only application and the SQLite-default dual application both passed the Phase 15.2 independence and lost-acknowledgement fixtures. Native ran from the extracted local `aarch64-apple-darwin` ZIP. The extracted executable matched the audited release binary. The Native build had no matching dependencies, defined symbols, dynamic libraries or release artifacts for SQLite. Its startup, live, reopened, archive and restored inventories had no SQLite database or sidecar names or SQLite format markers. The SQLite-default control showed bundled SQLite dependencies and symbols and retained the strict profile. [Result and binary fingerprints](summary.json) · [Native package](native-package.json) · [Native link audit](native-link-audit.json) · [SQLite control link audit](sqlite-link-audit.json)

Native verified tenant isolation, structured queries, documents, durable voice turns, ANN, lexical retrieval, graph, GraphRAG context, memory, and replay. The format 4 backup and restored root each retained the acknowledged document, voice turn, corrected memory version and two replay events. Restore fenced the original replay cursor. Native and SQLite each recovered two documents and two events after `SIGKILL` with the original acknowledgement unread. Retrying the original mutation returned the committed receipt without duplication. A different mutation with the same receipt key returned `IDEMPOTENCY_CONFLICT`. [Native workflows and restore](native-runtime.json) · [SQLite control](sqlite-runtime.json) · [Native lost acknowledgement](native-lost-ack.json) · [SQLite lost acknowledgement](sqlite-lost-ack.json) · [Native backup manifest](native-backup-manifest.json)

The pinned Phase 15.1 executable generated separate legacy independent-WAL format 2 and global-WAL format 3 archives. Native-only explicitly rejected the legacy roots and archives before conversion. The final dual release converted each archive to format 4 without changing the source archive bytes. The final Native-only executable opened the converted and restored roots, verified the original document and receipt, and rejected the revoked credential. The restored trees contained Native files and no SQLite format marker. [Both conversion cases and fixture hashes](legacy-conversion.json)

These checks reproduce the application fixture scope. Dedicated workloads, power-loss validation and general deployment rollback retain their separate acceptance requirements. [Earlier application proof](../../phase15-2-stabilization/README.md) · [Native production requirements](../../../native/PRODUCTION_READINESS.md)

```sh
sdks/python/.venv/bin/python scripts/phase15_2/verify_native_only.py \
  docs/benchmarks/phase15-3-stabilization/native-independence-repeat \
  --native-target-dir target/phase15-3-native \
  --sqlite-target-dir target/phase15-3-dual \
  --sqlite-features graph,native-shared-wal,studio \
  --native-archive target/phase15-3-package/native/relaydb-0.1.0-aarch64-apple-darwin.zip \
  --source-archive docs/benchmarks/phase15-3-stabilization/source/source.tar.gz
sdks/python/.venv/bin/python scripts/phase15_2/verify_legacy_native_archive.py \
  --frozen target/phase15-1-frozen/relaydb \
  --compatibility target/phase15-3-dual/release/relaydb \
  --native target/phase15-3-native/release/relaydb
```
