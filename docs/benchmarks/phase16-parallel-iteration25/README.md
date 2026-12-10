# Adaptive WAL collection during write-tail bursts

## Trace of the eight missed windows

Iteration 24 had 623 successful writes at or above 50 ms in its eight
missed ten-second windows. Of those, 616 still took at least 50 ms after
client dispatch, 575 overlapped a physical WAL sync longer than 16 ms,
and 407 overlapped two or more. All 15 sampled one-second intervals that
reached 90% physical sync occupancy were centered in those eight windows.
Adaptive grouping was already active and 1,183 of the 1,225 barriers
carried exactly two shards. The scoped APFS capture recorded zero mount
or seal events. The archive joins timing intervals. The sparse trace has
no request IDs for a direct request-to-barrier join.
[Historical window reduction](historical/)

| Iteration 24 window | Write p99 | Writes ≥50 ms | Of those, overlapped ≥1 sync >16 ms | Of those, overlapped ≥2 syncs >16 ms | Sampled writer waits >10 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 90–100 s | 62.380 ms | 79 | 59 | 34 | 306 |
| 250–260 s | 63.781 ms | 67 | 65 | 50 | 285 |
| 400–410 s | 67.164 ms | 70 | 65 | 49 | 297 |
| 570–580 s | 56.964 ms | 63 | 57 | 29 | 207 |
| 740–750 s | 73.512 ms | 99 | 98 | 68 | 352 |
| 910–920 s | 69.780 ms | 104 | 98 | 59 | 166 |
| 1,060–1,070 s | 69.452 ms | 88 | 82 | 70 | 221 |
| 1,120–1,130 s | 63.051 ms | 53 | 51 | 48 | 311 |

At 740–750 s, all 99 writes at or above 50 ms kept at least 50 ms of
latency after dispatch. They were offered in seconds 742, 743 and 744,
in counts of 9, 63 and 27. Median generator lateness was 86 µs and client
queueing was 25 µs. The window recorded 352 writer waits above 10 ms and
24 physical syncs longer than 16 ms. Twelve of the 24 had no observed
checkpoint or successor overlap. A foreground rotation took 32.872 ms
and overlapped 16 slow requests. The slowest request took 109.132 ms. It
was sent after that rotation and overlapped four recorded long syncs for
90.729 ms in total.
[Iteration 24 window audit](../phase16-parallel-iteration24/README.md#every-window-check)

## Bounded collection change

The earlier coordinator blocked only while forming a singleton. It
dispatched a pair once it ran out of immediately ready envelopes, even
with time left in the two-millisecond adaptive window. In 47 of 57
adjacent retained cases, another eligible shard reached the queue before
that deadline. Five of the six observable cases in the worst window had
this opportunity, and in two cases both members of the following pair
arrived before the deadline. Consecutive retained events are enriched
for long syncs. These counts describe eligible arrivals in that subset
of the trace.
[Adjacent barrier evidence](historical/adjacent-groups.json)

With adaptive grouping active and fixed dwell set to zero, the coordinator
can now keep collecting for up to four shard submissions before the same
absolute two-millisecond deadline. Other ready work still joins without
additional waiting when the byte and shard limits permit it. Voice and
checkpoint handling keep their existing priority and ordering, and
acknowledgements follow the physical WAL barrier.
[Coordinator](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Probe affected by a host update

The first candidate probe used 15.1% fewer barriers than the reference.
Its 50–60 s window also contained a **395.778 ms** physical WAL sync and
13 overloads. The sync began at 16:00:26.238144 UTC, 0.271 ms after a
macOS Software Update APFS mount on the database's container began, and
finished before that mount completed. The capture is preserved separately.
The candidate probe was repeated with the same binary after the updater
quiet interval.
[First candidate capture](probes/candidate-host-overlap/) ·
[APFS timing evidence](probes/candidate-host-overlap/apfs-wal-report.json)

## Matched two-minute comparison

Both quiet host captures recorded zero same-container APFS mount or seal
events and qualified their clocks. Each offered 156,000 requests over 120
seconds at 1,300 requests/s. Compact WAL, adaptive grouping and background
checkpoints were enabled. The tenant quota and bounded pressure writeback
were off.

| Metric | Earlier collection | Wider adaptive collection |
| --- | ---: | ---: |
| HTTP write p50 | 9.550 ms | 10.506 ms |
| HTTP write p99 | 25.084 ms | 25.685 ms |
| Ten-second window misses at 50 ms | 0 / 12 | 0 / 12 |
| Physical WAL commit barriers | 18,187 | 16,238 |
| Single-shard barriers | 6,765 | 4,513 |
| Two-shard barriers | 11,380 | 10,440 |
| Three-shard barriers | 42 | 1,244 |
| Four-shard barriers | 0 | 41 |
| Physical WAL sync time divided by 120 s | 69.92% | 62.63% |
| Coordinator collection wait time | 28.073 s | 36.630 s |
| Generator scheduling misses | 0 | 28 |
| Storage overloads | 0 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The clean candidate used 10.7% fewer physical barriers. It spent more
time collecting groups and less time in physical sync. The aggregate
and window latencies show the tradeoff on the quiet short workloads.
[Matched comparison](probe-comparison.json)

## Sustained unthrottled rerun

Both runs offered 1,560,000 requests at 1,300 requests/s for 1,200 active
seconds. Each run scheduled 312,000 writes of 32 records, mixed with 80%
point reads across 32 tenant partitions and four physical shards. Compact
WAL, adaptive grouping and background checkpoints were enabled. Fixed
dwell was zero, and tenant quotas and bounded pressure writeback were off.
Both clocks qualified. The candidate's 30-second generator-only control
completed all 39,000 offers on time. The sustained host capture recorded
zero scoped APFS mount or seal events.
[Sustained comparison](sustained-comparison.json) · [Host and WAL audit](sustained/apfs-wal-report.json)

| Metric | Iteration 24 | Iteration 25 |
| --- | ---: | ---: |
| HTTP write p50 | 9.492 ms | 10.752 ms |
| HTTP write p99 | 33.077 ms | 30.637 ms |
| Ten-second windows reaching 50 ms | 8 / 120 | 7 / 120 |
| Worst ten-second write p99 | 73.512 ms | 205.404 ms |
| Write p99 at 740–750 s | 73.512 ms | 51.671 ms |
| Successful writes taking at least 50 ms | 749 | 604 |
| Physical WAL commit barriers | 183,536 | 157,804 |
| Three- or four-shard barriers | 351 | 14,643 |
| Physical WAL sync time divided by 1,200 s | 71.13% | 61.73% |
| Coordinator collection wait time | 268.167 s | 374.809 s |
| Physical WAL syncs above 16 ms | 205 | 162 |
| Longest physical WAL sync | 55.259 ms | 142.699 ms |
| Background checkpoint notices | 1,424 | 1,423 |
| Successful responses, including drain | 1,559,637 | 1,559,453 |
| Generator scheduling misses | 363 | 528 |
| Storage overloads | 0 | 19 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The candidate reduced the barrier count by 14.0%, physical sync time by
13.2%, and full-run write p99 by 7.4%. Write p50 increased 1.260 ms. The
19 overloads comprised 16 reads and three writes. The generator missed
420 reads and 108 writes. The run recorded zero tenant rate refusals.
[Offer accounting](sustained-report.json)

## Every-window check

Latency measures scheduled offer to response for writes completed during
the active run. Each write was assigned to a window by its scheduled
offer time. Three successful writes completed during drain and are
counted in the outcomes. All 120 ten-second windows had successful
writes and were checked against the strict target of p99 less than
50 ms. These seven missed.

| Active-clock window | Write p99 | Successful writes ≥50 ms | Retained physical syncs >16 ms overlapping the window |
| --- | ---: | ---: | ---: |
| 570–580 s | 56.017 ms | 40 | 17 |
| 660–670 s | 128.128 ms | 59 | 5 |
| 680–690 s | 51.807 ms | 27 | 2 |
| 690–700 s | 205.404 ms | 82 | 8 |
| 700–710 s | 108.582 ms | 55 | 4 |
| 730–740 s | 107.699 ms | 55 | 0 |
| 740–750 s | 51.671 ms | 32 | 12 |

Six of the eight earlier missed windows passed. At 740–750 s, the number
of writes taking at least 50 ms fell from 99 to 32, long physical syncs
from 24 to 12, and sampled writer waits above 10 ms from 352 to 235. All
13,000 offers succeeded in that window. Two slow writes overlapped
multiple long syncs, down from 68 in Iteration 24.
[All 120 windows](sustained-report.json) · [Physical sync intervals](sustained/compact.wal-stalls.json)

At 690–700 s, 74 of 82 slow writes still took at least 50 ms after
dispatch. Seventy-one overlapped a physical WAL sync above 50 ms. The
slowest write took 332.958 ms and overlapped 324.707 ms across four
consecutive physical syncs. The longest of those syncs took 142.699 ms.
The slowest write was dispatched 0.169 ms after its scheduled offer.
The trace shows no checkpoint, successor or foreground rotation overlap
for the three longest syncs in the burst. The trace could not attribute
the time inside those calls to the filesystem, device, or scheduler.

At 730–740 s, all 55 slow writes overlapped a background checkpoint and
the trace captured zero physical WAL syncs above 16 ms. A 270.396 ms
write overlapped a 248.192 ms shard 2 checkpoint with 209.589 ms inside
dirty-page flush, including 201.881 ms in 2,058 positioned writes.
The join matches time intervals on the shared clock. It has no individual
write-to-checkpoint identifier.
[Residual window analysis](residual/residual.json)

## Receipt replay

All four checkpoint frontiers advanced. The fixture closed and reopened
the database, verified the sampled versioned rows and event heads, and
replayed all 32 receipts using their original idempotency keys. Each
receipt reported a committed transaction and replay appended zero events.
[Fixture capture](sustained/compact.json)

## Reproduction

Run from the repository root with a fresh capture directory and the frozen
Iteration 25 fixture. The macOS runner accesses the local host log store.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i25.XXXXXX")
fixture=target/phase16-iteration25/capacity-candidate
caffeinate -is bash scripts/phase16/run_host_controlled_i24.sh "$out" "$fixture"
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/windows.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/windows.json" > "$out/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$out/compact" "$out/compact.apfs.json"
```

The [residual-window reducer](residual/analyze_residual.py) reads the
archived files when invoked from the repository root without arguments.
[Frozen fixture and source hashes](inputs/candidate-inputs.sha256)

## Verification

The archived HTTP-window, WAL-stall and APFS reports reproduced byte for
byte for all four timed captures. Both historical reductions and the
residual window report also reproduced exactly. The sustained trace
accounted for all 157,804 barriers and reported zero dropped records.

Formatting, strict workspace Clippy with both feature sets, trace-fixture
Clippy and the locked release build passed. The default workspace suite
passed 265 tests with three ignored. The serial all-feature suite passed
519 tests with ten ignored. All 78 focused Native tests and all 15 host
and reducer tests passed.
[Verification status](verification/status.txt) · [Capture checks](verification/capture-checks.log) · [Archive hashes](captures.sha256)
