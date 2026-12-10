# Iteration 33 Native tail-latency investigation

## Iteration 32 write misses

| Window | From scheduled offer | From client worker start | Successful writes still ≥50 ms from worker start |
| --- | ---: | ---: | ---: |
| 110–120 s | 58.441 ms | 58.339 ms | 41 of 41 |
| 250–260 s | 53.021 ms | 52.069 ms | 33 of 35 |
| 390–400 s | 53.535 ms | 52.722 ms | 34 of 36 |
| 750–760 s | 78.754 ms | 62.483 ms | 50 of 87 |
| 770–780 s | 60.346 ms | 54.101 ms | 42 of 65 |
| 1080–1090 s | 56.965 ms | 56.857 ms | 43 of 43 |

The client worker marks its start before request encoding and socket
send. Its observed response timing includes the rest of the client
path and the server. Removing all measured time before worker start
leaves all six windows above 50 ms.

In the worst window, the client recorded a 130.293 ms gap between
issued offers and a 132.964 ms gap between completions across reads and
writes. Five already dispatched point reads took roughly 130 ms. Native
recorded a timeline sample and completed a shard 4 commit in the same
interval. The window lost 514 offers to generator scheduling, and its
longest post-worker write took 139.315 ms. No retained physical WAL
sync overlapped either of the two longest writes. The largest retained
sync in the window was 27.051 ms and began after they completed.
No host swap-out sample bracket overlapped this window. The client
progress gap is verified. Its trigger remains unknown.
[Sustained write trace](../phase16-parallel-iteration32/sustained/window-report.json)

The longest sampled Native groups in 110–120, 250–260, 390–400, and
1080–1090 s spent 73.371, 54.745, 64.394, and 73.620 ms in shared WAL
submission through acknowledgement. Each staged in at most 0.185 ms.
The 770–780 s window combined generator lateness and Native work,
with retained staging up to 16.216 ms and a 42.579 ms WAL submission
span. These phase observations leave the long waits between those
groups and the client responses only partly attributed.
[Retained WAL and checkpoints](../phase16-parallel-iteration32/sustained/compact.wal-stalls.json)

## Verified recorder change

A separate 75-second run with the stock driver and frozen Native
binary used per-write timing and GC callbacks. It completed all 97,500
offers. All 19,500 writes carried per-write timing, and its longest
write completed in 47.539 ms, including 46.978 ms of writer service.
The largest GC callback during offers was 2.521 ms. The historical
130 ms gap was absent from the short run.
[Short diagnostic capture](frozen-diagnostic/compact.json)

On the same machine, a controlled test with 979,000 results retained,
matching the approximate age of the historical burst, measured the
cost of the stock result buffer. The candidate packs the same data
into a fixed-width byte buffer. Seven full collections per store
showed median wall time of 11.366 ms with the tuple store and 0.526 ms
with the packed store. Process peak RSS fell from 298,106,880 to
81,707,008 bytes in that test. This verifies an avoidable synchronous
client cost. The archived 130 ms pause remains unattributed.

The packed recorder round-tripped all 1,560,000 Iteration 32 result
rows field for field. Separate samples preserved a non-dispatched
queue drop and a dispatched 503. The archived Iteration 32 driver
and frozen Native binary remain byte-identical.
[Heap evidence](verification/heap-tuple.json) · [Packed heap](verification/heap-packed.json) · [Round-trip check](verification/observation-check.log) · [Driver diff](inputs/driver.patch)

## Matched local rerun

The 20-minute candidate run uses the same frozen Iteration 31 binary
and local Mac, with 1,560,000 offers scheduled at 1,300 requests/s,
80% point reads and 20% writes of 32 records, four physical shards,
and 32 tenant partitions. Tenant rate enforcement and bounded
pressure writeback are off. Compact shared WAL, adaptive grouping,
background checkpoints, and zero fixed dwell are held fixed. The
read timing policy matches Iteration 32. The new GC callback records
collections lasting at least 0.5 ms with the shared active clock.

## Write p99 results

Overall write p99 was **26.732 ms**, compared with 30.846 ms in
Iteration 32. **115 of 120** write windows stayed below 50 ms. All six
previous misses passed. In the 750–760 s window, write p99 was 22.693 ms
and all 13,000 scheduled offers succeeded. The longest observed gaps in
issuing and completing requests in that window were 8.240 and 10.220 ms.

| New miss | Scheduled-offer write p99 | Client-worker write p99 |
| --- | ---: | ---: |
| 30–40 s | 52.362 ms | 44.161 ms |
| 280–290 s | 53.563 ms | 53.409 ms |
| 450–460 s | 56.126 ms | 55.972 ms |
| 620–630 s | 53.384 ms | 51.329 ms |
| 630–640 s | 50.523 ms | 38.814 ms |

All 13,000 offers succeeded in the new worst window, 450–460 s. All
36 successful writes at or above 50 ms stayed there after client worker
start. A retained 83.884 ms commit group spent only 0.207 ms staging.
The longest retained physical sync in the window was 31.388 ms.

The packed driver's measured peak RSS during the run was 97,140,736
bytes, down from 275,480,576 in Iteration 32. Driver CPU use was 205.978
seconds, down from 240.365. The only GC callback lasting at least 0.5 ms
during the scheduled offers lasted 0.643 ms at 623.710 s. The older
capture has no GC timing. Host paging differed across the two runs,
limiting attribution of the p99 change to the recorder.
[All 120 windows](sustained/window-check.csv) · [Matched settings and counters](comparison.json) · [Phase overlaps](residual.json)

## Request outcomes and host conditions

Of 1,560,000 scheduled offers, 1,559,560 succeeded including three during
drain. The generator missed 427 scheduled offers. Thirteen point reads
returned 503, and every response reported a reader admission timeout
before any reader executed the call. Measured reader queue waits were
10.942–15.995 ms. The refusals were clustered near 623, 636, and 771 s.
Timing covered all 1,247,657 returned point reads. There were zero
write 503s, driver queue drops, and tenant rate refusals.
No retained physical WAL sync or traced checkpoint overlapped any of the
13 refusal wire intervals.
[Outcome and read admission audit](sustained/iteration33-audit.json)

The first CPU preflight passed with at least 84.20% idle and no new
swap-outs. The separate generator control completed 38,999 of 39,000
offers. The timed arm recorded 37,932 new host swap-outs, about 0.58 GiB.
The scoped APFS log was complete with zero lifecycle events. The clock
qualified. The arm failed quiet-host qualification due to paging.
[Host audit](sustained/host-audit.json)

## Receipt replay

The fixture reopened successfully and replayed **32 of 32** sampled
acknowledged writes. Sampled versioned rows and event heads matched
after reopen. All replays returned committed and appended zero events.
[Frozen fixture result](sustained/compact.json)

## Verification and reproduction

Formatting, strict Clippy, both workspace test suites, and the locked
release build passed. The default suite passed 269 tests and the
all-feature suite passed 525. The archived timed reductions reproduced
byte for byte from the raw captures.
[Checks](verification/status.txt) · [Archive manifest](captures.sha256)

The [inputs](inputs/) preserve the candidate recorder, the runner, the
stock diagnostic wrapper, and their fingerprints. Run the launcher from
its original `target/phase16-iteration33/run-quiet.sh` path with a fresh
output directory and `target/phase16-iteration31/capacity-candidate` as
the executable. Run the archived reducer from the repository root with
the capture directory and the Iteration 32 audit path
`docs/benchmarks/phase16-parallel-iteration32/inputs/audit.py`.
