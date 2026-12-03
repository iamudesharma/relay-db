# Phase 15.1 Native tenant purge verification

Run from the workspace root. The fixtures use disposable SQLite catalogs, independent native shards and shared global WAL shards. They measure behavior under software faults and make no claim about device power interruption or media erasure.

```sh
cargo test --locked --offline --jobs 2 -p relay-core --all-features \
  --lib native_purge -- --test-threads=1
cargo test --locked --offline --jobs 2 -p relay-core --all-features \
  --test native_purge --test layout_conversion -- --test-threads=1
cargo test --locked --offline --jobs 2 -p relay-core --test phase5 -- --test-threads=1
```

The direct adapter tests fail a WAL barrier between native purge batches, reopen the shard and verify that the retry removes the remaining records. They also count and check removal of both hashed secondary-index generations. The runtime tests verify fail-closed authentication and restart, another tenant's unaffected replay, an old cursor rejected after same-shard reprovisioning, partition data, private and shared memory, graph and vector definitions, lexical index state, published GraphRAG evidence and voice-session cancellation. They compare pre-purge and post-purge archives and include an intentional child process exit after the durable intent. The SQLite Phase 5 regression checks the unchanged purge path and migration diagnostics. [Adapter faults](native-faults.log) · [Runtime and conversion](native-all-features.log) · [SQLite Phase 5](sqlite-phase5.log)

The initial compile log records an import-path error corrected before testing. The initial integration log predates the added unclean-exit fixture. [Compile attempt](first-compile.log) · [Initial integration](native-first-integration.log)
