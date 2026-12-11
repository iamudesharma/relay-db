# Adaptive aggregate refresh

The opt-in Rust refresh selects among unchanged, exact bounded replay and the
existing authoritative rebuild. SQLite grouped numeric queries with at least
16 changed IDs and one changed ID per 64 previously scanned documents take the
full path and skip loading and reseeding the saved projection. The next sparse
mutation can rebuild the projection once. Native retains the incremental path
when supported. Missing replay, missing projections and unsupported exact
arithmetic still trigger a rebuild. The existing deadline, maintenance permit,
source-head check and durable publication fence apply to both paths.
[Query engine contract](../../PHASE16_QUERY_ENGINE.md#experimental-adaptive-materialization)

The focused regression verifies dense and sparse path selection, the unchanged
path with and without a saved projection, reopening, recovery of the replay
projection, and equivalence to live aggregation on both backends. It also
checks the existing refresh selection on the same dense mutation. All eight
focused tests passed. The suite includes pre-existing cases for archive
restore, access controls, replay retention, concurrent source writes and
competing publication. [Test log](focused-tests.log)

## Matched local execution

All 384 sampled views matched live execution. The four arms ran serially with
the embedded release example. Latencies use nearest-rank p95 on 20 timed
samples per mode after four warmups. SQLite ran WAL/FULL and Native used global
WAL. The larger corpus used the same 1,024-ID interval as the smaller corpus.

| Backend | Corpus | Changed IDs | Full refresh (ms) | Fixed incremental (ms) | Adaptive (ms) | Adaptive path | Adaptive stored read (ms) | Whole-child peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| SQLite | 1,024 | 1 | 1.960 | 1.754 | 1.584 | Incremental | 0.110 | 10.44 |
| Native | 1,024 | 1 | 11.675 | 6.399 | 6.882 | Incremental | 0.068 | 9.17 |
| Native | 10,000 | 16 | 14.534 | 7.191 | 8.485 | Incremental | 0.142 | 17.11 |
| SQLite | 10,000 | 16 | 1.841 | 1.658 | 2.096 | Full rebuild | 0.104 | 10.97 |

All 80 timed adaptive refreshes selected the predicted route. Native's
incremental path was faster than its whole-interval refresh at both sampled
mutation ratios. SQLite's dense crossover from Iteration 9 did not reproduce.
The extra replay needed to select the full path is part of adaptive latency.
This is one local window per fixture and covers a stationary mutation ratio
within each arm. One-minute load averages were 9.14–10.99 and the host reported
approximately 20.7 GiB of swap in use. The host snapshots listed no known
compiler or benchmark process. These are local measurements under pressure.
The experimental rule needs a repeated crossover before any broader adoption.
SQLite's default path still uses the existing fixed refresh.
[Per-operation samples and host records](timing/) · [Summary](timing/summary.json)
· [Process exits](verification-status.txt)

## Reproduce

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  cargo test --locked --offline --jobs 1 -p relay-core \
  --features materialized-queries,native-shared-wal --lib materialized_query \
  -- --test-threads=1
cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration10-materialization-build -p relay-core \
  --features materialized-queries,native-shared-wal --example phase16_incremental_aggregate
```

Freeze the executable in a distinct path before timing. The driver runs the
existing live, forced full and incremental arms, plus the opt-in adaptive arm.
Both corpus sizes use a 1,024-ID interval and check each sample against a live
query. Each mode collects 24 samples, four of which are warmups. Run the driver
without concurrent builds or timed workloads, using a new output directory.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/bench_numeric_materialization.py \
  target/phase16-iteration10-materialization-executables/phase16_incremental_aggregate_adaptive \
  <new-output-directory> --adaptive
```

The prior fixed-path samples remain archived. The interval and replay caps
remain 4,096 source rows and 64 events. Projection storage remains bounded at
24 KiB. [Iteration 9 evidence](../phase16-iteration9-checkpoints-numeric/README.md)
· [Build output](release-build.log) · [Build inputs](sources.sha256)
· [Frozen executable](executable.sha256)
