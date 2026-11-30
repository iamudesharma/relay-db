# Known limitations

- RelayDB runs locally through its embedded library, CLI and loopback server, with
  one runtime per directory and one writer per shard.
- Transactions are partition-scoped write batches. Tenant-wide event and
  document fan-out uses independently scoped reads across selected partitions.
  Read/write transactions remain planned.
- Idempotency receipts persist until tenant purge. Owners can configure
  retained event counts per partition. Tenant purge deletes live records
  logically. Archive expiry and physical erasure require separate procedures.
- The storage adapter currently writes JSON text and uses strict WAL/FULL.
  Additional durability profiles and JSONB storage remain planned.
- The shard writer coalesces up to 16 queued document transactions into one
  durable commit. A failed request replays the whole coalesced batch one
  request at a time, so failure handling costs more than the steady state.
  The token-route cache is process-local and clears on revoke, purge, or
  partition move. Voice transitions have a separate 4 MiB admission
  reservation in addition to the 16 MiB document budget.
- Coordinated backup and restore are tested with a paused admission window.
  Fault tests cover process death, corruption and SQLite disk-full rollback.
  Proactive disk-space admission, device power-loss testing and Windows
  runtime proof remain open.
- Workers load lazily. Administrative partition moves and compatible online
  DDL pause application admission. The standalone server exposes local
  owner commands through its CLI while stopped.
- A single-node installation has no machine-level high availability.

- HTTP and WebSocket signaling run on loopback. Server-side acknowledgements
  for aggregate fan-out and broad SQL live queries remain outside the protocol.

- Voice coordination accepts caller-supplied timing and embeddings. Production
  provider connectors, RTP media transport and device playback testing
  require their own verification. The optional WebRTC adapter carries data.

- Vector retrieval uses bounded exact scans of Float32 embeddings and the FTS5
  phrase tokenizer. Quantized encodings are evaluated in the benchmark.
