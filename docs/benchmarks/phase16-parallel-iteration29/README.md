# Iteration 29 matched Native benchmark

## Host and run outcomes

Both December 9 runs passed the quiet-host preflight and qualified their
clocks. The runs were serial on the same macOS host. Both generator-only
controls completed all 39,000 offers. There were zero new host swap-outs
during either timed arm and zero events in either scoped APFS capture.
Host-wide paging differed between runs. Iteration 27 recorded 1,352
swap-ins and 18,422 page-outs, and Iteration 28 recorded 7,608 swap-ins
and 18 page-outs. This is one fixed-order pair on a shared host.

| Outcome | Iteration 27 | Iteration 28 |
| --- | ---: | ---: |
| CPU idle in quiet-host preflight | 87.8% | 78.4% |
| Scheduled offers | 1,560,000 | 1,560,000 |
| Successful responses during active load | 1,559,707 | 1,559,682 |
| Successful responses during drain | 2 | 2 |
| Generator scheduling misses | 291 | 306 |
| Driver queue drops | 0 | 0 |
| Native `OVERLOADED` responses | 0 | 10 |
| Tenant rate refusals | 0 | 0 |
| Overall write p99 | 25.277 ms | 23.778 ms |

See the [host audit](host-audit.json) for the paging intervals, generator
outcomes, sample coverage, and capture scope.

## 50 ms write p99 by window

Iteration 28 passed all 120 ten-second windows. Its highest write p99 was
48.225 ms at 360–370 s. Iteration 27 passed 116 of 120 windows. The table
lists every miss in either arm. Times are offsets from the scheduled
start of each run.

| Window | Iteration 27 p99 | Iteration 28 p99 | Iteration 27 writes still ≥50 ms from dispatch |
| --- | ---: | ---: | ---: |
| 160–170 s | 55.837 ms | 22.268 ms | 36 of 36 |
| 380–390 s | 51.921 ms | 26.486 ms | 28 of 28 |
| 540–550 s | 66.584 ms | 21.246 ms | 42 of 42 |
| 750–760 s | 57.363 ms | 24.389 ms | 38 of 39 |

Across the full run, 231 successful writes took at least 50 ms in
Iteration 27 and 130 did in Iteration 28. See the
[120-window comparison](window-check.csv) and the [reconciled report](comparison.json).

## Recurring stalls

All four Iteration 27 misses also exceeded 50 ms when measured from HTTP
dispatch. The first two missed windows had 5 and 17 WAL syncs above
16 ms. Their longest syncs, 40.948 ms and 25.094 ms, overlapped checkpoint
data sync for their entire duration. The slowest write at 380–390 s
overlapped a separate 57.058 ms checkpoint data sync and an 18.250 ms
WAL sync. These are time overlaps. The trace has no request-to-commit
identifier.

The 540–550 s window contained the pair's only physical WAL sync above
50 ms. It lasted 50.517 ms at 547.949 s. The window's slowest write spent
148.422 ms after dispatch, of which 141.158 ms overlapped retained WAL
sync intervals. No checkpoint overlapped that request. At 750–760 s the
slowest write spent 197.368 ms after dispatch with 56.295 ms of retained
sync overlap and a traced 48.974 ms WAL group-formation interval.
Sparse coverage prevents attributing the rest. The generator separately
missed 186 offers in that window.

Physical WAL syncs above 16 ms fell from 118 to 82. Checkpoint data sync
overlapped 50 of those stalls in Iteration 27 and 33 in Iteration 28.
Iteration 28's longest physical sync was 49.772 ms at 24.240 s. In its
worst p99 window at 360–370 s, physical WAL sync reached 37.999 ms and
checkpoint data sync reached 55.946 ms. Both arms finished 1,424
background checkpoints. The longest dirty flush was 28.075 ms in
Iteration 27 and 28.374 ms in Iteration 28. The historical bursts at
470–480 s, 760–770 s, and 1120–1130 s stayed below 50 ms in both arms.
The earlier 404 ms post-dispatch delay, near-second WAL sync, and
multi-second dirty flush were absent from this pair. The longest
successful active-load write measured 199.577 ms in Iteration 27 and
141.648 ms in Iteration 28.

Iteration 28's largest retained pre-WAL staging interval was 11.638 ms.
Its longest retained commit group was 86.629 ms at 740.225 s, including
81.448 ms in WAL submission and acknowledgement. In the 1120–1130 s
historical window, the longest post-dispatch write shown by the residual
report was about 32 ms in both arms.

All ten Iteration 28 overloads were point reads with HTTP 503. One was
offered at 24.360 s and nine between 740.212 s and 740.253 s. The second
burst included 29.100 ms and 43.363 ms physical WAL syncs. Its slowest
successful write spent 132.102 ms after dispatch, with at least 46.987 ms
outside physical sync and no overlapping checkpoint. The capture has no
per-read queue timing that identifies the source of the 503s. Writer
admission and budget rejection counters stayed at zero.

See the [request and phase overlaps](residual.json) and the per-arm WAL
reports for [Iteration 27](iteration27/compact.wal-stalls.json) and
[Iteration 28](iteration28/compact.wal-stalls.json). Only the Iteration 28
binary retains individual slow commit groups. The counts and extrema for
physical syncs and dirty flushes use comparable instrumentation in both.

## Workload and controls

The comparison uses the frozen Iteration 27 executable followed by the
frozen Iteration 28 executable. Each arm schedules 1,560,000 arrivals over
1,200 active seconds at 1,300 requests/s. The workload is 80% point reads
and 20% 32-record writes across four physical shards and 32 tenant
partitions. Both arms use compact shared WAL, adaptive grouping,
background checkpoints, and zero fixed dwell. Tenant rate enforcement and
bounded pressure writeback are disabled.

Each arm waits for a ten-second sample with at least 60% CPU idle and no
new system swap-outs, then uses the same 30-second generator-only control,
scoped APFS preflight, and receipt replay. Host paging and one-minute
load are sampled every ten seconds. Write p99 is measured on successful
writes completed during active load. Each write belongs to the window of
its scheduled offer. A ten-second window passes when write p99 is strictly
below 50 ms. Successful drain responses and generator and storage
outcomes have separate accounting.

The interrupted December 7 Iteration 27 attempt stopped before a full
HTTP trace or receipt result was written. Its partial timeline and control
are preserved [separately](interrupted-iteration27-2026-12-07/) from the
resumed matched pair.

The [capture manifest](captures.sha256) covers the timed arms, the
interrupted attempt, the reports, and the [input records](inputs/).
The input records include hashes for the frozen binaries and repository
analysis sources, plus the runner and pair-specific reducers. The runner
copies expect to be placed in `target/phase16-iteration29/` and invoked
from the repository root. The reducers in `inputs/` run from the
repository root against the two archived arm directories.

## Receipt replay

Both executables reopened the database and replayed 32 of 32 sampled
acknowledged writes, one per shard and tenant partition pair. The fixture
checks the versioned rows and event head after reopen, then submits the
same idempotency keys and mutations. All replays returned committed and
appended zero events. Both fixtures exited successfully. The counts are
in the [Iteration 27 capture](iteration27/compact.json) and the
[Iteration 28 capture](iteration28/compact.json).
