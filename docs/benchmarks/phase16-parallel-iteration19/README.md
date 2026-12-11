# Twenty-minute compact Native WAL run

## Workload

The frozen Iteration 18 release fixture served a fresh seeded database
for 1,200 seconds at 1,300 authenticated HTTP offers per second. The
1,560,000 offers cover 32 tenants on four Native shards. The mix is 80%
point reads and 20% durable 32-record writes. The driver uses 64 connections,
a queue of 256 and the standard 100 requests/s per-tenant limit.

The arm uses compact global WAL, adaptive grouping and zero fixed dwell.
The frozen fixture's Cargo feature tree excludes bounded writeback. A
30-second generator-only control delivered all 39,000 offers. The server
and driver use the same monotonic clock. The shared host was an Apple M1
Pro with internal APFS storage.
[Iteration 18 configuration](../phase16-parallel-iteration18/README.md) ·
[Fixture feature tree](inputs/fixture-features.txt)

## Measurement and trace

The strict write p99 target is below 50 ms. Latency runs from scheduled
offer through successful response. The full-run percentile uses every
successful write that completes within 1,200 seconds. Each ten-second
window bins writes by scheduled offer time and applies the same full-run
completion cutoff. Generator misses, client queue drops, server errors
and successful drain responses are counted separately.

For every window at or above 50 ms, the reducer takes all successful
writes at or above 50 ms and splits their recorded time into generator
lateness, client queue wait and dispatch-to-response time. The last phase
includes client request construction and response processing, transport,
and server work. It also reports the largest writes, their due seconds,
and rejected or missed offers by due second.

The same report aligns physical WAL sync histograms, writer queues,
rotation counts and checkpoint counters with the active clock. WAL and
writer deltas between the first and last in-window samples cover about
nine seconds per window. The report also includes neighboring one-second
counter intervals through the last slow completion. Shard checkpoint and
pressure-writeback counters use their own five-second intervals, including
those that cross a window boundary. A newly
observed record-long shard group is bracketed by adjacent samples. Its
shared WAL submission includes group formation, queueing and durable sync.
Sampling supports attribution at the window level.
[Window reducer](../../../scripts/phase16/analyze_native_sustained_i19.py)

## Twenty-minute result

| Metric | Compact Native WAL |
| --- | ---: |
| Write p50 / p95 / p99 | 10.451 / 36.189 / **89.724 ms** |
| Strict sub-50 ms write target | Missed |
| Successes within the offer window | 1,556,689 |
| Successful writes used for p99 | 311,097 |
| Successful responses during drain | 3 |
| Generator scheduling misses | 1,446 |
| Client queue drops | 1,520 |
| Server overload responses | 342 |
| Ten-second windows at or above 50 ms | 100 / 120 |

All 1,560,000 offers reconciled. The active clock covered 1,200.012 seconds
through drain, with no clock discontinuities. The timeline captured 1,200
in-window samples. Its largest adjacent gap was 1.016 seconds.

Write p99 by consecutive five-minute offer segment was 70.760, 158.653,
69.763 and 91.842 ms. The WAL appended 4.936 GB in 179,261 commit barriers.
Adaptive grouping waited 155,044 times. The domain recorded 294 segment
rotations and 294 reclaims and finished with 15.040 MB retained.
[Raw captures](captures/) · [Five-minute segments](five-minute-segments.json)

## Windows that missed

Of the 9,163 writes at or above 50 ms in missed windows, 8,877 already took
at least 50 ms after worker dispatch. Sixty-one missed windows had zero
generator scheduling misses. The median window recorded 147 writer waits
over 10 ms among misses and 70.5 among passing windows, using the counter
intervals between the first and last in-window samples. Physical barriers
over 24 ms appeared in 37 missed windows and zero passing windows in those
same intervals.

| Offer window | Write p99 | Scheduling misses | Client drops | Overloads | Peak sampled realtime queue |
| --- | ---: | ---: | ---: | ---: | ---: |
| 180–190 s | 793.955 ms | 0 | 174 | 78 | 16 |
| 420–430 s | 636.277 ms | 0 | 0 | 64 | 12 |
| 500–510 s | 1,285.665 ms | 49 | 1,242 | 67 | 16 |
| 1,030–1,040 s | 129.315 ms | 0 | 0 | 0 | 5 |
| 1,150–1,160 s | 600.324 ms | 5 | 59 | 57 | 16 |

- At 500–510 s, the slowest successful write spent 0.132 ms in generator
  lateness, 807.770 ms in the client queue and 1,012.344 ms after dispatch.
  The surrounding 499.929–504.929 s counters recorded **4.148 shard-seconds
  of foreground pressure writeback** across all four shards. Three shards
  posted record write groups above one second in the same sample interval.
  The 1,102.689 ms group on shard two recorded 19.129 ms of shared WAL
  submission and zero data-file sync time.
- At 180–190, 420–430 and 1,150–1,160 s, the corresponding five-second
  resource intervals recorded 2.653, 2.058 and 3.030 shard-seconds of
  pressure writeback. Each window also recorded server overloads.
- At 1,030–1,040 s, all offers completed. All 294 writes reaching 50 ms
  took at least 50 ms after dispatch. Eight physical barriers exceeded
  24 ms and 442 shard writer waits exceeded 10 ms in the sampled interval.

The largest bursts coincide with foreground pressure writeback and queue
buildup across shards. Other missed windows show long physical syncs and
queue buildup. The snapshots attribute work by interval and leave the
underlying device or host cause open. Sampled one-minute host load varied
from 4.09 before the run to 16.55 at the highest observed point.
[All 100 missed windows](missed-windows.csv) · [Full window traces](report.json) ·
[Host observations](captures/host-observations.jsonl)

## Receipt replay

The fixture closes and reopens the database and checks stored record
versions and event heads for sampled acknowledged writes. It reissues
each original keyed transaction and verifies that event heads stay at
the same positions. The replay check runs after latency measurement.
All **32 of 32** sampled receipts replayed and all four shard checkpoint
frontiers advanced. The fixture exited successfully.

## Reproduction

Run the control and the Native arm serially from the repository root.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i19.XXXXXX")
fixture=target/phase16-iteration18/capacity
python3 -B scripts/phase16/capacity.py "$out/generator" generator 1300 30 --records 32
python3 -B scripts/phase16/capacity.py "$out/compact" native 1300 1200 \
  --records 32 --binary "$fixture" --policy 100 --shards 4 \
  --group-us 0 --adaptive-groups --wal-mode compact --timeline --verify-reopen
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact"
```

## Verification

The reducer reproduced all 120 window results from the archived capture.
It also reproduced the Iteration 18 compact p99 and its three missed
windows. Formatting, strict Clippy in both feature sets, and the locked
workspace release build passed. The default suite passed 264 tests with
three ignored. The all-feature suite passed 516 tests with ten ignored.
[Capture checks](verification/capture-checks.log) ·
[Build and test status](verification/status.txt) · [Archive hashes](captures.sha256)
