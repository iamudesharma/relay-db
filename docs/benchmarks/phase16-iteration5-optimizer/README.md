# Persistent optimizer statistics checks

The embedded parity fixture seeds 128 documents. The first declared interval contains 112 records. The second interval contains 12 and satisfies the same residual aggregate. The deterministic alternate probe stops at nine postings, so it cannot prove the 12-posting interval complete. After a bounded refresh and reopening, the fresh estimate places the second interval first. Both engines return identical scoped aggregate values.

| Engine | Baseline hydrated | Fresh-statistics hydrated | Baseline postings | Fresh-statistics postings |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 112 | 12 | 121 | 21 |
| Native | 112 | 12 | 121 | 21 |

These are observed work counts from the deterministic fixture. The test harness timings are outside the performance comparison. Raw captures include actual query-plan counters, durable generation and the selected engine. Warm index latency, sustained refresh interference, large-collection representation and broader cost planning remain open. [Statistics contract](../../OPTIMIZER_STATISTICS.md)

The tests exercise sparse operator declarations, composite prefix counts, durable reopen, a neighboring tenant, denied reader refresh, denied cross-collection refresh, tenant purge, agreement after concurrent refresh and write, stale deletion, and active index identity replacement. A bounded unit fixture visits exactly 4,096 rows plus lookahead and withholds totals from the incomplete sample. Same-backend backup and restore preserve the statistics record. Both cross-backend conversions preserve the authoritative document and discard the advisory record. The initial dual log contains a transient feature-declaration warning from parallel development. The final check logs record the focused outcomes.

```sh
target=target/phase16-iteration3-tests
features=optimizer-statistics,native-shared-wal
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 2 --target-dir "$target" \
  -p relay-core --features "$features" --lib --test optimizer_statistics -- --test-threads=1 --nocapture
CARGO_INCREMENTAL=0 cargo test --locked --offline --jobs 2 --target-dir "$target" \
  -p relay-core --no-default-features --features "$features" --lib --test optimizer_statistics -- --test-threads=1 --nocapture
CARGO_INCREMENTAL=0 cargo clippy --locked --offline --jobs 2 --target-dir "$target" \
  -p relay-core --features "$features" --test optimizer_statistics --lib -- -D warnings
```

[Dual archive, sparse coverage, and authorization checks](core-sparse-dual.log) · [Native-only sparse and purge checks](core-sparse-native.log) · [Bounded sample and dual library suite](core-dual-final.log) · [Native-only library suite](core-native.log) · [Strict Clippy](clippy.log)
