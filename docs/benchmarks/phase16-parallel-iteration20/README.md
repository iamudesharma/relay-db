# Checkpoint-sized dirty cache for Native WAL

## Foreground pressure trace

Iteration 19 associated the largest write bursts with foreground
pressure writeback. This iteration used the existing detailed writeback
trace to separate old dirty-page flushes, direct writes of staged pages,
positioned calls and cache locks. The traced probes used the 1,300
requests/s, four-shard workload for 90 seconds with compact global WAL,
adaptive grouping and zero fixed dwell. The trace fixture included
sampled receipt replay.
[Baseline sustained trace](../phase16-parallel-iteration19/README.md#windows-that-missed) ·
[Writeback trace reducer](../../../scripts/phase16/analyze_native_writeback_i17.py)

The 1,024-slot reference produced 309 pressure flushes. The median flush
wrote 1,003 pages. Positioned I/O took 1.379 of the 1.695 cumulative
seconds of foreground flush work. The largest captured flush wrote 999
pages to free two slots. It took 36.197 ms, including 35.419 ms in 888
positioned calls and 0.003 ms waiting for the cache lock. No checkpoint
overlapped that flush.

The cache-only probe eliminated foreground pressure and reduced data-file
writes from 1,493.5 MB to 1,278.7 MB. Checkpoint p95 rose from 72.133 to
110.259 ms and HTTP write p99 rose from 69.209 to 80.639 ms. That result
motivated testing the existing background checkpoint barriers.

| Traced 90-second metric | Reference | Larger cache | Larger cache and background checkpoint |
| --- | ---: | ---: | ---: |
| Dirty slots per shard | 1,024 | 4,096 | 4,096 |
| Foreground pressure flushes | 309 | 0 | 0 |
| Positioned writes in pressure flushes | 234,021 | 0 | 0 |
| Data-file bytes | 1,493,512,192 | 1,278,660,608 | 1,278,291,968 |
| HTTP write p99 | 69.209 ms | 80.639 ms | 47.214 ms |
| Top-1% median writer queue | 59.018 ms | 77.599 ms | 25.343 ms |
| Generator scheduling misses | 28 | 32 | 140 |
| Server overload responses | 3 | 14 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 | 32 / 32 |

All 153 checkpoint records in the third probe used the background path.
Their 132.583 ms p95 includes the overlapping worker time. The median
explicit checkpoint wait on the slowest one percent of writes was zero.
Clocks qualified and the trace dropped zero records in all three probes.
The reference and cache-only probes had 31 and 26 ambiguous HTTP-to-group
joins respectively. The third probe matched all 23,369 eligible writes.
[Probe comparison](probe-comparison.json) · [Traced captures](probes/)

## Background checkpoint profile

The experimental `native-background-checkpoints` feature sizes the default
Native dirty cache from the default local WAL checkpoint threshold. The
16 MiB threshold gives 4,096 dirty page slots at 4 KiB per page. The
reference reserves 1,024 slots. The existing budget charges the page
image and slot overhead before opening each shard, adding 49.875 MiB
across four shards. This gives WAL-backed images more room to retire
before a foreground flush. On a soft shared-WAL checkpoint, the shard
flushes the live cut and the background worker runs the ordered data and
metadata barriers. Fitting writes can publish from WAL into the dirty
cache while the checkpoint worker runs. Independent WAL uses synchronous
checkpoints. The larger reservation is charged to the configured budget
for each shard.
[Native options](../../../crates/relay-core/src/database.rs) ·
[Cache reservation](../../../crates/relay-storage-native/src/engine.rs)

## Sustained workload

The 20-minute arm repeats Iteration 19's authenticated mix at 1,300 offers/s
with 32 tenants across four shards. It uses 80% point reads and 20% durable
32-record writes. The compact global WAL uses adaptive grouping and zero
fixed dwell. The frozen fixture enables the background checkpoint profile.
The build excludes both bounded writeback and detailed per-write tracing.
The benchmark ran on an Apple M1 Pro with internal APFS storage.

P99 is the nearest rank of scheduled offer to response for successful
writes completed within the 1,200-second active-clock window. The strict
target is below 50 ms. The capture counts generator misses, driver queue
drops, server outcomes and successful drain separately. The fixture
reopens the disposable database and verifies the versions and event heads
of 32 sampled acknowledged writes before replaying their original keys.

| Twenty-minute metric | Iteration 19 | Iteration 20 |
| --- | ---: | ---: |
| Write p50 | 10.451 ms | 11.162 ms |
| Write p95 | 36.189 ms | 30.047 ms |
| Write p99 | 89.724 ms | **51.032 ms** |
| Strict sub-50 ms write target | Missed | Missed |
| Ten-second windows at or above 50 ms | 100 / 120 | 23 / 120 |
| Foreground pressure writeback | 63.348 shard-seconds | 0 |
| Data-file bytes written | 20.130 GB | 17.321 GB |
| Successful responses within 1,200 s | 1,556,689 | 1,557,649 |
| Successful responses during drain | 3 | 27 |
| Generator scheduling misses | 1,446 | 1,580 |
| Client queue drops | 1,520 | 534 |
| Server overload responses | 342 | 210 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The frozen candidate lowered full-run write p99 by 43.1% across these
two local shared-host runs. The target gap was 1.032 ms. All 1,560,000
offers reconciled, with 311,350 successful writes in the p99 sample.
The driver completed all 39,000 control offers. The active clock covered
1,200.167 seconds through drain, with 1,200 in-window server samples and
no clock discontinuities. Adaptive grouping waited 141,566 times.

The final counter delta for foreground pressure writeback was zero on all
four shards, and all checkpoint frontiers advanced. The new profile's
peak Native reservation was 194,457,518 bytes of the configured 1 GiB
budget. Data-file bytes fell by 14.0%. Both the cache size and background
barriers remain opt-in through the profile feature.
[Sustained comparison](sustained-comparison.json) · [Raw captures](sustained/)

## Remaining tail

The worst window was 340–350 s with 1,132.225 ms write p99. The sampled
realtime queue reached 16 while the window recorded 188 client drops and
138 server overloads. The 344.929–349.929 s resource samples accumulated
4.011 shard-seconds of checkpoint time and zero pressure writeback.

At 1,190–1,200 s, write p99 was 728.401 ms. A shard recorded 695.325 ms
in a shared WAL submission for a 698.859 ms group. Shared submission
includes queueing, grouping and durable append time. Those two windows
accounted for all 534 client queue drops. The samples identify remaining
checkpoint and WAL activity at window resolution.
[Window-by-window reduction](sustained-report.json)

## Reproduction

Build the sustained fixture with the profile enabled and run the control
and workload serially from the repository root.

```sh
cargo build --locked --release -p relay-server --example phase16_capacity \
  --features benchmark-rate-policy,native-shared-wal,native-background-checkpoints
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i20.XXXXXX")
fixture=target/release/examples/phase16_capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
python3 -B scripts/phase16/capacity.py "$out/compact" native 1300 1200 \
  --records 32 --binary "$fixture" --policy 100 --shards 4 \
  --group-us 0 --adaptive-groups --wal-mode compact --timeline --verify-reopen
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact"
```

[Frozen executable and input hashes](inputs/sustained-inputs.sha256) ·
[Fixture feature tree](inputs/fixture-features.txt)

## Verification

The archived captures reproduced all three probe reductions and the
sustained reduction. Both targeted background checkpoint tests passed.
They cover an exact checkpoint prefix while newer commits finish and
process exits at both barriers with later acknowledgement replay.

Formatting, strict Clippy with both feature sets, and the locked workspace
release build passed. The default suite passed 264 tests with three
ignored. The all-feature suite passed 516 tests with ten ignored.
[Capture checks](verification/capture-checks.log) ·
[Verification status](verification/status.txt) · [Archive hashes](captures.sha256)
