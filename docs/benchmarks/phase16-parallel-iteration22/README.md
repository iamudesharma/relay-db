# Long Native WAL syncs

## Trace

Iteration 21 recorded two physical WAL syncs above 128 ms in its
20-minute run. They completed in the 227.939–228.939 s and
607.939–608.939 s counter intervals. Both intervals had completed
checkpoint work and zero rotations. Checkpoints completed in roughly
90% of all sampled seconds, so those intervals alone give little evidence
about which operation delayed either sync.
[Iteration 21 window audit](../phase16-parallel-iteration21/sustained-report.json)

A four-minute diagnostic run used the frozen Iteration 21 executable.
Its full write trace reached the record limit at 161.756 s. Within that
prefix, physical WAL sync p99 was 9.417 ms with no checkpoint phase
observed at sync start, 16.737 ms during checkpoint data sync alone and
23.717 ms during metadata sync alone. The two longest captured physical
syncs had no checkpoint overlap. The generator, timeline and receipt
verification completed all four minutes.
[Diagnostic reduction](probes/diagnostic/compact.wal-stalls.json)

The new `--trace-wal-stalls` mode records every physical WAL sync longer
than 16 ms and every 64th barrier as a duration-independent control.
It also records checkpoint phases and the interval in which the successor
worker creates and syncs a WAL segment. The reducer distinguishes I/O
already active at sync start from activity starting later, reconciles the
recorded tail against the fixture's barrier histogram and maps exact
intervals to HTTP windows. The existing full trace mode remains available
for request-level probes.
[WAL stall reducer](../../../scripts/phase16/analyze_native_wal_stalls_i22.py)

The three-minute sparse reference reconciled all 28,125 barriers against
the fixture counters, with zero trace drops and all 439 expected population
samples. During the offer window, 43 physical syncs exceeded 16 ms.
Twenty-four overlapped checkpoint activity and two overlapped a successor
worker. The longest was 57.201 ms at 31.807 s with no measured I/O phase
overlap. Three stalls at 115.564–115.891 s began during checkpoint data
sync and each took more than 35 ms. The longest successor-overlapping
sync lasted 30.881 ms. These intervals identify recurring contention and
leave the longest unexposed calls unattributed.
[Sparse reference](probes/reference/compact.wal-stalls.json)

## Checkpoint change

The opt-in Native shared background profile now schedules its default
soft checkpoint at 24 MiB of logical WAL per shard, up from 16 MiB. This
uses the existing 4,096-page dirty cache and preserves checkpoint
transaction limits, hard pressure, both ordered barriers, and prefix
publication. Explicit hard WAL caps and custom soft byte settings keep
their configured soft threshold. The profile keeps the two-millisecond
adaptive grouping policy and the physical WAL durability primitive.
[Profile configuration](../../../crates/relay-core/src/database.rs)

## Matched three-minute probes

Both arms used compact shared WAL with adaptive grouping and background
checkpoints enabled. Each offered 234,000 requests at 1,300 requests/s
over four shards. Bounded pressure writeback was excluded.

| Metric | 16 MiB reference | 24 MiB candidate |
| --- | ---: | ---: |
| HTTP write p99 | 39.315 ms | 35.529 ms |
| Ten-second windows reaching 50 ms p99 | 2 / 18 | 1 / 18 |
| Completed checkpoints | 311 | 210 |
| Physical WAL syncs above 16 ms | 43 | 36 |
| Above-16-ms syncs overlapping a checkpoint | 24 | 10 |
| Above-16-ms syncs overlapping successor creation | 2 | 0 |
| Above-16-ms syncs with no measured overlap | 17 | 26 |
| Longest physical WAL sync | 57.201 ms | 24.623 ms |
| Max sampled dirty pages on one shard | 2,136 | 3,028 |
| Foreground pressure writeback | 0 ms | 0 ms |
| Generator scheduling misses | 23 | 4 |
| Server overload responses | 6 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

Both clocks qualified and both trace totals matched the fixture's barrier
and histogram deltas exactly. Fewer checkpoints coincided with fewer long
syncs overlapping checkpoints. Long syncs without measured overlap still
occurred in the candidate. The two arms ran serially on a shared host.
[Reference capture](probes/reference/) · [Candidate capture](probes/candidate/)

## Sustained workload

The guarded build offered 1,560,000 requests over 1,200 active-clock
seconds at 1,300 requests/s. Four shards served 32 tenants with 80% point
reads and 20% durable 32-record overwrites. Compact WAL, adaptive grouping,
and background checkpoints were enabled. Bounded pressure writeback was
excluded. The qualified clock captured 1,200 server samples without a
discontinuity.

| 20-minute metric | Iteration 21 | Iteration 22 |
| --- | ---: | ---: |
| HTTP write p99 | 47.809 ms | **35.836 ms** |
| HTTP read p99 | 3.024 ms | 1.305 ms |
| Ten-second windows reaching 50 ms write p99 | 29 / 120 | 11 / 120 |
| Worst ten-second write p99 | 265.826 ms | 81.357 ms |
| Successful writes reaching 50 ms | 2,650 | 949 |
| Completed checkpoints | 2,126 | 1,423 |
| Physical WAL commit barriers | 158,765 | 193,731 |
| Physical WAL sync time divided by 1,200 s | 78.96% | 75.95% |
| Physical WAL syncs longer than 16 ms | 551 | 240 |
| Physical WAL syncs longer than 50 ms | 5 | 0 |
| Max sampled dirty pages on one shard | 2,121 | 2,998 |
| Foreground pressure writeback | 0 ms | 0 ms |
| Successful responses in window | 1,558,497 | 1,559,230 |
| Successful responses during drain | 6 | 2 |
| Generator scheduling misses | 1,481 | 768 |
| Client queue drops | 0 | 0 |
| Server overload responses | 16 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The aggregate result cleared the strict 50 ms target by 14.164 ms, with
311,846 successful in-window writes in the p99 sample. Checkpoints fell
by 33.1%. The guarded run issued more WAL commit barriers while spending
less total time in physical sync. The comparison uses the archived
Iteration 21 shared-host result. The separate generator control completed
38,922 of 39,000 offers and recorded 78 scheduling misses.
[Sustained comparison](sustained-comparison.json) · [Raw capture](sustained/)

## Ten-second window misses

Windows group writes by scheduled offer time and measure latency for
successful responses within the 20-minute offer window.

| Active-clock window | HTTP write p99 | WAL syncs above 16 ms overlapping the window |
| --- | ---: | ---: |
| 140–150 s | 60.723 ms | 29 |
| 290–300 s | 58.166 ms | 18 |
| 440–450 s | 77.378 ms | 23 |
| 590–600 s | 71.727 ms | 21 |
| 700–710 s | 59.760 ms | 16 |
| 860–870 s | 71.898 ms | 20 |
| 880–890 s | 53.629 ms | 0 |
| 1,010–1,020 s | 51.892 ms | 12 |
| 1,020–1,030 s | 55.244 ms | 11 |
| 1,040–1,050 s | 77.665 ms | 2 |
| 1,180–1,190 s | 81.357 ms | 17 |

The 1,180–1,190 s window completed all its offers. The longest physical
sync started at 1,186.880 s and lasted 47.063 ms. It began during
checkpoint metadata sync, with 14.589 ms of overlap. Across the full
run, 107 of the 240 above-16-ms syncs overlapped checkpoints, six
overlapped successor preparation, and 127 had no measured overlap. The
880–890 s window had 72 scheduling misses and 19 writer acknowledgements
above 50 ms.

The reducer accounted for 193,731 barriers through drain, including all
3,027 control samples and all 240 above-16-ms syncs. Every retained tail
bucket matched the fixture histogram, with zero trace drops.
[All HTTP windows](sustained-report.json) · [Exact WAL intervals](sustained/compact.wal-stalls.json)

## Receipt replay

All four checkpoint frontiers advanced. On reopen, the fixture verified
sampled versioned rows and event heads. All 32 sampled acknowledged
requests replayed with their original idempotency keys and produced zero
additional events.

## Reproduction

Run the generator control and sustained fixture serially from the
repository root. The active clock times all offered arrivals. The fixture
drains successful requests, closes the database, reopens it and replays
the sampled receipt keys.

```sh
cargo build --locked --release -p relay-server --example phase16_capacity \
  --features benchmark-rate-policy,benchmark-native-trace,native-shared-wal,native-background-checkpoints
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i22.XXXXXX")
fixture=target/release/examples/phase16_capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
python3 -B scripts/phase16/capacity.py "$out/compact" native 1300 1200 \
  --records 32 --binary "$fixture" --policy 100 --shards 4 --group-us 0 \
  --adaptive-groups --wal-mode compact --timeline --trace-wal-stalls --verify-reopen
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/window-report.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/window-report.json"
```

The reference and candidate probes each use a frozen build and 180 seconds
of the same traffic. The sustained fixture was rebuilt after adding the
guard for explicit hard WAL caps. The stopped pre-guard run is preserved
as a partial capture.
[Frozen inputs](inputs/sustained-inputs.sha256) ·
[Fixture features](inputs/trace-features.txt) · [Partial run](sustained-preguard/)

## Verification

The archived diagnostic, reference, candidate and sustained WAL reports
reproduced from their captures. All eight reducer tests and 76 targeted
Native tests passed, including checkpoint prefix publication and crash
recovery at ordered barriers.

Formatting, strict Clippy for the trace fixture and both workspace
feature sets, and the locked workspace release build passed. The default
workspace suite passed 264 tests with three ignored. The serial all-feature
suite passed 516 tests with ten ignored.
[Capture checks](verification/capture-checks.log) ·
[Verification status](verification/status.txt) · [Archive hashes](captures.sha256)
