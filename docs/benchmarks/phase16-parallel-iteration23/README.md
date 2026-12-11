# Application-owned quotas and adaptive Native group commit

## Tenant request policy and physical shards

The normal server previously counted every authenticated request against
a limit of 100 per tenant per second. The default server now leaves
business request quotas to the application or gateway. The loopback
benchmark fixture retains explicitly selected historical quotas for
comparison. Authentication, partition authorization, connection
admission and bounded storage queues still apply.
[Server policy](../../../crates/relay-server/src/lib.rs) · [Physical sharding](../../SHARDING.md)

A tenant represents one organization. The fixture placed 32 active user
partitions and credentials for one organization across four physical shards.
Each arm offered 1,300 requests/s for 15 seconds with 80% point reads and
20% durable 32-record transactions.

| Backend and fixture policy | Offered | Successful | Rate refusals | Generator scheduling misses | Reopened receipts |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native with the historical 100/s policy | 19,500 | 1,500 | 18,000 | 0 | 32 / 32 |
| Native with no request quota | 19,500 | 19,475 | 0 | 25 | 32 / 32 |
| SQLite with no request quota | 19,500 | 19,500 | 0 | 0 | 32 / 32 |

All three clocks qualified. Two of the 19,475 successful Native requests
in the unthrottled arm finished during drain. The old quota caused zero
rate refusals in Iteration 22's 32-tenant sustained workload, so removing
it addresses traffic concentrated in one organization independently of
the Native storage tail.
[Single-organization captures](organization/) ·
[Iteration 22 comparison](../phase16-parallel-iteration22/sustained-comparison.json)

## Native group commit

PostgreSQL group commit lets several transactions share one durable WAL
flush. SQLite WAL permits concurrent readers and one writer per database
file. RelayDB's physical shards have independent writers, with a shared
Native WAL coordinator when configured for shared durability.
[PostgreSQL WAL configuration](https://www.postgresql.org/docs/17/wal-configuration.html) ·
[SQLite write-ahead logging](https://www.sqlite.org/wal.html)

In the Iteration 22 sustained capture, 40,049 of 95,092 singleton
dispatches had an eligible request from another shard within the next
millisecond. The old adaptive controller compared measured physical sync
occupancy with its 78% activation and 70% release thresholds. Batching
reduces that measured occupancy, so it could disable the bounded wait
while the underlying request rate still supported grouping.

The new zero-fixed-dwell controller also estimates the device time needed
if each completed shard envelope had used its own barrier. Every 500 ms
it multiplies physical sync time by shard-envelope count and divides by
barrier count. It enables the projected-demand signal at 100% of the
window and keeps it until demand falls below 90%. The existing occupancy
signal still applies. The maximum singleton wait remains two milliseconds,
and the coordinator still acknowledges writes after the shared durable
barrier.
[Adaptive policy](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Matched two-minute probes

Both arms removed the request quota and used four Native shards, 32 active
tenant partitions, and the same 1,300 requests/s mixed workload. Compact WAL,
adaptive grouping and background checkpoints were enabled. Both clocks
qualified and the sparse traces reconciled every physical commit barrier
against the fixture counts with zero trace capacity drops.

| Two-minute metric | Occupancy controller | Occupancy plus projected demand |
| --- | ---: | ---: |
| HTTP write p95 | 18.447 ms | 18.135 ms |
| HTTP write p99 | 33.687 ms | 35.134 ms |
| Ten-second windows at or above 50 ms write p99 | 1 / 12 | 1 / 12 |
| Samples with adaptive grouping active | 91 / 120 | 120 / 120 |
| Physical WAL commit barriers | 19,709 | 18,440 |
| Single-shard WAL barriers | 10,012 | 7,449 |
| Two-shard WAL barriers | 9,646 | 10,953 |
| Physical WAL sync time divided by 120 s | 75.86% | 71.58% |
| Generator scheduling misses | 0 | 15 |
| Receipt replay | 32 / 32 | 32 / 32 |

The new controller grouped more submissions per barrier and reduced time
spent in physical sync. The two-minute p99 was 1.447 ms higher. The worst
ten-second p99 was 58.351 ms in the reference and 62.026 ms in the
candidate.
[Matched comparison](probe-comparison.json)

## Sustained run without a quota

The frozen candidate offered 1,560,000 requests over 1,200 active-clock
seconds at 1,300 requests/s. It used four physical shards, 32 tenant
partitions, 80% point reads and 20% durable 32-record overwrites. Compact
WAL, adaptive grouping and background checkpoints were enabled. The
separate generator control completed all 39,000 offers. Both sustained
clocks in the comparison qualified with 1,200 server samples each.

| Sustained metric | Iteration 22 | Iteration 23 |
| --- | ---: | ---: |
| HTTP write p95 | 19.279 ms | 18.255 ms |
| HTTP write p99 | 35.836 ms | **34.996 ms** |
| Ten-second windows at or above 50 ms write p99 | 11 / 120 | 12 / 120 |
| Worst ten-second write p99 | 81.357 ms | 355.973 ms |
| Samples with adaptive grouping active | 950 / 1,200 | 1,198 / 1,200 |
| Physical WAL commit barriers | 193,731 | 182,666 |
| Single-shard commit barriers | 95,092 | 72,069 |
| Physical WAL sync time divided by 1,200 s | 75.95% | 71.30% |
| Physical syncs longer than 50 ms | 0 | 4 |
| Completed checkpoints | 1,423 | 1,422 |
| Foreground pressure writeback | 0 ms | 0 ms |
| Responses successful in the offer window | 1,559,230 | 1,558,779 |
| Successful responses during drain | 2 | 2 |
| Generator scheduling misses | 768 | 1,197 |
| Storage overload responses | 0 | 22 |
| Rate refusals | 0 | 0 |
| Receipt replay after reopening | 32 / 32 | 32 / 32 |

The candidate issued 5.7% fewer barriers than the archived Iteration 22
run. The aggregate write p99 passed the strict 50 ms target on 311,741
successful writes. Twelve individual windows missed it. The sparse trace
accounted for all 182,666 barriers through drain, with every physical sync
above 16 ms reconciled against the fixture histogram and zero trace drops.
All four checkpoint frontiers advanced. Reissuing the sampled original
keys preserved the record versions and event heads and appended zero events.
[Sustained comparison](sustained-comparison.json) · [Raw capture](sustained/)

## Ten-second window misses

Windows use scheduled offer time and successful replies within the run.

| Active-clock window | HTTP write p99 |
| --- | ---: |
| 130–140 s | 71.557 ms |
| 190–200 s | 75.684 ms |
| 300–310 s | 63.022 ms |
| 460–470 s | 56.153 ms |
| 470–480 s | 51.849 ms |
| 560–570 s | 355.973 ms |
| 590–600 s | 309.064 ms |
| 640–650 s | 59.018 ms |
| 700–710 s | 89.000 ms |
| 820–830 s | 66.480 ms |
| 990–1,000 s | 75.109 ms |
| 1,170–1,180 s | 60.456 ms |

The longest physical WAL sync lasted 407.828 ms and started at 568.913 s
with zero measured checkpoint or successor overlap. That ten-second
window had 16 overloads. The 590–600 s window had 600 generator scheduling
misses, six overloads and a 98.080 ms physical sync. All four physical
syncs above 50 ms had zero measured checkpoint or successor overlap.
[All HTTP windows](sustained-report.json) · [Exact WAL intervals](sustained/compact.wal-stalls.json)

## Reproduction

Use the locked trace fixture and run the generator and sustained workload
serially from the repository root. `--policy 0` selects no quota. The
same mixed workload can use `--single-organization` to place all 32 active
partitions under one organization. The matched controller arms use their
separately frozen input manifests.

```sh
cargo build --locked --release -p relay-server --example phase16_capacity \
  --features benchmark-rate-policy,benchmark-native-trace,native-shared-wal,native-background-checkpoints
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i23.XXXXXX")
fixture=target/release/examples/phase16_capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
python3 -B scripts/phase16/capacity.py "$out/compact" native 1300 1200 \
  --records 32 --binary "$fixture" --policy 0 --shards 4 --group-us 0 \
  --adaptive-groups --wal-mode compact --timeline --trace-wal-stalls --verify-reopen
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/windows.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/windows.json"
```

[Frozen reference](inputs/reference-inputs.sha256) ·
[Frozen candidate](inputs/candidate-inputs.sha256) · [Fixture features](inputs/fixture-features.txt)

## Verification

The three quota-check captures reconciled every offer. The window and WAL
reports for the two probes and the sustained run reproduced byte for byte
from the archive. The updated window reducer also reproduced the original
Iteration 22 output. All eight reducer tests and 77 targeted Native tests
passed, including the projected-demand controller and checkpoint recovery.

Formatting, strict Clippy for the trace fixture and both workspace feature
sets, and the locked workspace release build passed. The default workspace
suite passed 265 tests with three ignored, including the new test sending
128 authenticated requests over HTTP and WebSocket followed by a forbidden
collection request. The initial all-feature run failed a standalone
checkpoint memory-pressure assertion. It passed in isolation and in the
full retry, which passed 518 tests with ten ignored. The first failure is
consistent with temporary commit staging reservations dropping between
the test's budget sample and its checkpoint call.
[Capture checks](verification/capture-checks.log) ·
[Verification status](verification/status.txt) · [Archive hashes](captures.sha256)
