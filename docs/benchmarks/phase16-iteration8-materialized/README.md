# Incremental materialized counts

The experimental `materialized-queries` Rust API now offers an explicit `Tenant::refresh_materialized_query` operation. It supports COUNT, covered COUNT and grouped COUNT without a numeric value field. The previous full rebuild remains available. SUM, MIN, MAX and AVG use that path because removing a previous row or regrouping can change the existing ordered floating-point result.

An initial refresh retains one bounded projection per live primary ID in the covered range, including rows that fail the filter. The normal query supplies the aggregate and a pinned event position. The membership scan must finish at the same partition head. A separate private record stores the projected membership and its watermark, so ordinary inspection reads only the aggregate.

Maintenance uses one contiguous retained partition page of at most 64 events and resolves each changed ID once. It reads that ID's authoritative record or absence, checks the head again, and replaces both persisted records in one silent compare-and-swap transaction. Counts are rolled up from compact membership with no need to decode unchanged source documents. For an incrementally maintained result, `scanned` is the size of the covered primary-key interval, while the refresh path records the work for that call. A later source mutation keeps the installed result stale until the next refresh. The existing query result model continues to distinguish current, stale, incomplete and rebuilding states. The refresh path reports full rebuild selection, incremental work, unchanged state or a source advancing before publication.

The existing 4,096-row cap, 16 result groups and maintenance permit still apply. Tracking also limits the identifier bytes to 16 KiB, exact group key encodings to 32 and the serialized sidecar to 24 KiB. An unrepresentable membership, unsupported definition, old materialization, truncated replay page or replay retention gap selects full rebuild. Unrelated partition events count against the internal replay work budget. The response reports only covered collection events and document lookups. Tenant purge removes both private records. A replaced definition cannot reuse the old sidecar because the persisted claim and source bind each membership to its result.

## Correctness

The final focused selection passed five dual-backend and four Native-only tests. It checks filter entry and exit, group movement, removal of the first representative of equivalent numeric keys, idempotent source retries, unchanged-refresh version stability, reopen, tenant purge, group overflow, a competing rebuild, a source commit before publication, the 64-event work bound and a real retention gap after 4,128 events. Pre-existing authorization, archive conversion and abandoned rebuild tests also passed. Focused strict Clippy passed. The focused Native-only dependency graph is SQLite-free. Early compiler and lint diagnostics remain in their original logs. [Dual tests](dual-sealed.log) · [Native-only tests](native-only-sealed.log) · [Clippy](clippy-final.log) · [Native dependencies](native-dependencies.log) · [Exit ledger](status.txt)

## Reproduction

```sh
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
cargo test --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --lib materialized_query::tests -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-core --no-default-features \
  --features materialized-queries,native-shared-wal --lib materialized_query::tests -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --lib --example phase16_incremental_aggregate -- -D warnings
cargo build --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --example phase16_incremental_aggregate
"$CARGO_TARGET_DIR"/debug/examples/phase16_incremental_aggregate sqlite
"$CARGO_TARGET_DIR"/debug/examples/phase16_incremental_aggregate native
```

The fixture alternates engine arm order and uses an independent fresh root for live, full rebuild and incremental maintenance. Each arm starts with 1,024 voice-status rows and makes 24 single-ID updates. The first four samples warm up the process. A foreground GET runs concurrently with each refresh or live aggregate. Every counted result is checked against live execution. Stored read measurements follow refresh, and growth describes whole database-root live files, including WAL and checkpoints.

The fixture executable is frozen in a separate target path. Its hash matched before and after measurement. [Executable hash](executable.sha256) · [Source hashes](source.sha256)

## Matched results

| Engine and arm | Mutation p95 | Refresh p95 | Lookup p95 | Concurrent GET p95 | Root growth |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite live | 0.747 ms | — | 4.965 ms | 0.212 ms | 712,760 B |
| SQLite full rebuild | 0.714 ms | 6.872 ms | 0.358 ms | 0.167 ms | 1,503,800 B |
| SQLite incremental | 0.939 ms | 7.139 ms | 0.512 ms | 0.325 ms | 1,108,280 B |
| Native live | 6.057 ms | — | 6.084 ms | 0.082 ms | 522,936 B |
| Native full rebuild | 6.599 ms | 18.184 ms | 0.253 ms | 0.089 ms | 1,519,224 B |
| Native incremental | 5.604 ms | 13.471 ms | 0.272 ms | 0.076 ms | 1,517,400 B |

All 144 update results matched live aggregation. Every incremental maintenance call read one authoritative document after the mutation. The Native incremental arm reduced refresh p95 by 26%. SQLite refresh and concurrent GET p95 increased in this sample. The incremental bootstrap took 18.591 ms on SQLite and 28.097 ms on Native. Peak process RSS across all three arms was 13.38 MiB on SQLite and 11.39 MiB on Native. Results are local embedded debug measurements over 20 scored samples per arm. Filesystem growth includes retained WAL state and differs from total bytes written. The host recorded 1,246 additional swap-in pages and no additional swap-out pages. [Summary](summary.json) · [SQLite samples](retry/sqlite.jsonl) · [Native samples](retry/native.jsonl) · [Host before](retry/host-before.log) · [Host after](retry/host-after.log)

The initial `time -l` wrapper exited 1 because its resource summary called a sandbox-restricted system query. Both logs reached their last case. The direct-child retry preserved separate child exit codes and process usage through Python. Both children and the retry wrapper exited zero. [Original exit codes](timing.status) · [Retry exit codes](retry/timing.status) · [Outer exits](launcher.status) · [SQLite child](retry/sqlite.process.json) · [Native child](retry/native.process.json)
