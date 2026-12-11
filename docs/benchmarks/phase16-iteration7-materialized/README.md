# Bounded materialized document aggregates

The opt-in `materialized-queries` core feature stores one explicit aggregate definition per tenant, partition and collection. Its Rust API uses the existing authenticated tenant handle. Writers define or rebuild the aggregate and authorized readers inspect it. The initial workload groups voice-call records by status and aggregates duration over the selected channel.

## Storage and freshness contract

Supported definitions use the existing typed scalar predicates with full, grouped or covered-count aggregation. The scan cap is 4,096 rows, the group cap is 16, and encoded definitions and results are limited to 8 KiB and 12 KiB respectively. The existing planner, native memory accounting and request deadlines apply. Builds use the existing maintenance permit and write lane.

Registration and results are versioned documents in a private collection namespace. Replacing a definition requires its observed version. Rebuilding claims a 30-second durable lease before reading. One shard snapshot supplies the aggregate and its exact event stream cursor. A compare-and-swap fences publication against a replaced or reclaimed claim. An interrupted rebuild can be claimed again after expiry. Ordinary document APIs reject the private namespace.

An inspect operation checks the current partition event head against the stored source. That check conservatively treats any public partition event as invalidation. Only `current` includes aggregate data. `stale` identifies a missing rebuild, changed source or expired lease. `incomplete` describes a bounded query or result-size failure. `rebuilding` carries the remaining retry interval. Internal materialization writes stay silent so they leave the source watermark intact.

Reopen, archive restore and backend conversion retain the underlying definition. A restored or converted stream identity can invalidate the stored aggregate and force a rebuild. This first capability uses explicit full rebuilds. Incremental aggregation, automatic maintenance, multiple definitions per collection and network handles remain open.

The durable event feed exposes mutation identities rather than both old and new projected values. A future incremental grouped update would need a complete retained membership and a publication watermark to attribute every delta, including deletes and corrections.

## Verification

Three focused dual tests ran on SQLite and Native. Two of those tests ran again with SQLite disabled. They cover collection and tenant authorization, reserved namespace isolation, incomplete results, versioned definitions, runtime reopen, a deterministic source change before publication and recovery of an expired rebuild claim. The dual archive test also converts in both directions and checks a new stream identity fences the old result. The first archive assertion expected a SQLite restore to retain the old generation. SQLite rotated it, so the assertion was corrected to require a stale result on a changed restored cursor. The failure capture and corrected retry are both retained. [Early archive assertion](dual-final.log) · [Final dual checks](dual-retry.log) · [Native-only checks](native-only.log) · [Focused Clippy](clippy.log) · [Dependency check](native-dependency-check.log)

## Measured fixture

The matched embedded fixture creates 1,024 documents, builds a grouped aggregate and alternates inspection and live aggregation over the same source. The fixture checks every returned aggregate for equality. It recorded 36 pairs per engine and used the first six for warmup. A final durable source deletion suppressed the old result, and a rebuild published the corrected aggregate. The encoded aggregate result occupied 572 bytes on each engine. [SQLite raw samples](sqlite.jsonl) · [Native raw samples](native.jsonl) · [Summary](summary.json)

| Engine | Live p50 | Live p95 | Stored p50 | Stored p95 | Define | Rebuild |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 4.337 ms | 4.578 ms | 0.291 ms | 0.425 ms | 0.813 ms | 6.101 ms |
| Native, Global durability | 5.641 ms | 5.798 ms | 0.188 ms | 0.257 ms | 4.610 ms | 17.403 ms |

This was a serial local debug-build comparison. The host load average was 8.84 over one minute and the host VM recorded 66 additional swap-in pages during the pair of runs, with unchanged swap-out counts. The fixture measures warm lookup and one explicit rebuild per engine. Concurrent rebuild impact and production latency remain open. [Host before](host-before.log) · [Host after](host-after.log) · [Exit codes](timing.status) · [Executable checksum](executable.sha256)

## Reproduction

```sh
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
cargo test --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --lib materialized_query::tests -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-core --no-default-features \
  --features materialized-queries,native-shared-wal --lib materialized_query::tests -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --lib --example phase16_materialized_query -- -D warnings
cargo build --locked --offline --jobs 1 -p relay-core \
  --all-features --example phase16_materialized_query
target/phase16-iteration3-tests/debug/examples/phase16_materialized_query sqlite
target/phase16-iteration3-tests/debug/examples/phase16_materialized_query native
```
