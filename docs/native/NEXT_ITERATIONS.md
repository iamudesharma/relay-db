# Native storage development plan

SQLite WAL/FULL is RelayDB's production backend. Native development uses
disposable roots and frozen executables. Changes must preserve acknowledge
after sync, shard-local order, retry receipts, snapshot visibility, memory
admission and recovery of existing WAL formats. Production qualification has
separate gates. [Native readiness](PRODUCTION_READINESS.md)

## Iteration 15 · Reduce work before each WAL barrier

The five-minute compact WAL run reached 72.046 ms write p99 against
94.794 ms for default WAL. Its slowest ten-second window still had a 12 ms
sync p99 bucket, two rotations and a sampled realtime queue depth of two.
The next experiment isolates one cost before the barrier. A singleton WAL
append with an existing shard frontier validates its sequence and updates
that entry after synchronization. It can skip copying the full shard
frontier map. New shards and multi-frame batches continue to validate
against a staged map, including repeated frames for one shard.
[Iteration 14 baseline](../benchmarks/phase16-parallel-iteration14/NATIVE.md)

Use a no-device VFS probe to count allocations for singleton appends with
one, four and 32 registered shards. Include a four-frame control. Run a
matched authenticated compact-WAL workload to check whether the isolated
savings carry through to user-visible latency. Repeat the comparison if
generator drops or host suspension prevent a useful measurement.

## Iteration 16 · Attribute the remaining write tail

1. Align server and generator samples on a shared monotonic clock. Record
   host pause intervals independently and keep pre-existing captures
   reproducible. Prove window assignment with a suspend-sized clock jump.
2. Expose the existing shard execution and checkpoint counters in the
   capacity timeline first. Keep shard totals and coordinator totals
   separate. Then sample per-group time from selection through preparation,
   staging, append, sync, checkpoint interference and publication. Include
   a small uniform control sample alongside slow group traces. Bound the
   sampling cost and correlate it with receipt replay and queue admission.
3. Repeat the original four-shard, 1,300 requests/s, 32-record mix. Include
   low-rate one-record and breakpoint controls. Use the attributed hotspot
   to select one candidate for the next iteration.

The local trace identified sustained pressure at the physical WAL barrier.
The opt-in adaptive policy now groups from coordinator observation when
fixed dwell is zero. The trace also isolated a 234 ms pre-WAL writeback
stall, a separate candidate for the checkpoint and dirty-cache work below.
[Iteration 16 trace and paired results](../benchmarks/phase16-parallel-iteration16/README.md)

## Iteration 17 · Isolate foreground page writeback

Split the pre-WAL interval into flushing old dirty pages and writing new
staged pages. Count pages, cache headroom, pager lock time and time in
positioned writes so the 234 ms and 146 ms stalls can be reproduced and
attributed. Hold adaptive WAL grouping fixed. Test one existing writeback
control at a time against the same workload. Include pinned readers and
retained WAL pressure, and record checkpoint frontier movement and replay
after interruption. If checkpoint barriers account for the stall, test
the background checkpoint control separately.

Matched traces reproduced a 182 ms foreground flush of old dirty pages.
The bounded pressure batch reduced pre-WAL stalls, while end-to-end p99
rose in the local pairs. It is available as an experimental Cargo feature.
[Iteration 17 capture and comparison](../benchmarks/phase16-parallel-iteration17/README.md)

## Iteration 18 · Qualify a stable Native candidate

Pair continuous compact and reference runs for at least five minutes at
the original rate. Preserve the strict target of write p99 below 50 ms,
report all generator misses and refusals separately, and replay sampled
receipts after reopening. Advance to the longer local screen once short
repeats are stable. Dedicated Linux and physical power-loss qualification
require their own runs, with replay, pinned snapshots and archive recovery.

The local five-minute pair with adaptive grouping enabled and bounded
writeback disabled reached 47.869 ms compact write p99 and 78.080 ms
reference write p99. Both arms replayed 32 of 32 sampled receipts. The
compact arm crossed 50 ms in three of its 30 ten-second windows.
[Iteration 18 report](../benchmarks/phase16-parallel-iteration18/README.md)

## Iteration 19 · Sustained compact WAL run

The inherited compact policy reached 89.724 ms write p99 over 20 minutes
at 1,300 requests/s, with 100 of 120 ten-second windows at or above 50 ms.
The worst window coincided with pressure writeback across all four shards
and 1,242 client queue drops. Replay recovered all 32 sampled receipts.
The sustained latency gate remains open.
[Iteration 19 report](../benchmarks/phase16-parallel-iteration19/README.md)

## Iteration 20 · Foreground pressure writeback

The reference probe spent 1.379 of 1.695 seconds of pressure flush work
in positioned writes. A checkpoint-sized dirty cache removed that work.
The cache-only probe raised the checkpoint tail, so the opt-in profile
adds the existing background checkpoint barriers. The 20-minute rerun
reached 51.032 ms write p99 with zero foreground pressure writeback and
32 of 32 receipts replayed.
[Iteration 20 report](../benchmarks/phase16-parallel-iteration20/README.md)

## Iteration 21 · Checkpoint and WAL contention

The checkpoint phase trace measured long dirty-page writes during
foreground preparation. In the slowest reference requests, the writer
queue overlapped more with earlier physical WAL sync than with preparation
on the same shard. A two-millisecond wait for active adaptive singleton
groups improved grouping. With the background checkpoint profile active,
the local 20-minute run reached 47.809 ms write p99, and 29 of 120
ten-second windows were at or above 50 ms. All 32 sampled receipts replayed
and all four checkpoint frontiers advanced.
[Iteration 21 report](../benchmarks/phase16-parallel-iteration21/README.md)

## Iteration 22 · Long physical WAL syncs

Sparse tracing covers the exact duration of every retained long WAL
sync and its overlap with checkpoint or successor work. In paired probes,
raising the default soft threshold from 16 to 24 MiB in the shared
background profile reduced checkpoint barriers and the long WAL syncs
that overlapped them. The guarded 20-minute run reached 35.836 ms write
p99 and zero physical WAL syncs above 50 ms. Eleven ten-second HTTP
windows reached 50 ms write p99. All 32 sampled receipts replayed.
[Iteration 22 report](../benchmarks/phase16-parallel-iteration22/README.md)

## Iteration 23 · Adaptive group commit under unthrottled load

The zero-fixed-dwell adaptive policy estimates unbatched WAL demand from
completed sync time, barriers and shard envelopes. It remains active when
grouping lowers measured physical sync occupancy and projected demand stays
high. The unthrottled 20-minute run lowered barrier count by 5.7% and
reached 34.996 ms write p99. Twelve ten-second windows were at or above
50 ms, including a 407.828 ms physical sync with no measured checkpoint or
successor overlap. All 32 sampled receipts replayed.
[Iteration 23 report](../benchmarks/phase16-parallel-iteration23/README.md)

## Iteration 24 · APFS interference during a physical WAL sync

Kernel logs place the preceding 407.828 ms sync inside a Software Update
mount on the database's APFS container. A same-binary rerun used a quiet
host preflight and captured scoped logs after timing. It reached 33.077 ms
aggregate write p99 with eight of 120 windows at or above 50 ms. The
longest physical sync was 55.259 ms and all 32 sampled receipts replayed.
[Iteration 24 report](../benchmarks/phase16-parallel-iteration24/README.md)

## Iteration 25 · Collect more shards within the adaptive deadline

Physical WAL sync dominated the eight missed windows. The coordinator
now waits for up to four shard submissions within the existing two-ms
deadline when adaptive grouping is active with zero fixed dwell. The
20-minute unthrottled rerun at 1,300 requests/s used 14.0% fewer barriers
and finished at 30.637 ms write p99. Seven windows reached 50 ms. The
longest physical sync was 142.699 ms, with no traced checkpoint,
successor work or same-container APFS mount overlapping the sync. All
32 sampled receipts replayed.
[Iteration 25 report](../benchmarks/phase16-parallel-iteration25/README.md)

## Iteration 26 · Background dirty-page flush

The prior 730–740 s burst included 201.881 ms across 2,058 positioned
writes on one shard committer. The background worker now flushes captured
dirty images before the existing data and metadata barriers. In the
20-minute run at 1,300 requests/s, preparation p99 reached 0.227 ms and
both targeted windows passed. The candidate recorded eleven missed
windows and 34.390 ms aggregate write p99. The worst window reached
759.500 ms during a physical WAL stall and prolonged worker flushes.
All 32 sampled receipts replayed.
[Iteration 26 report](../benchmarks/phase16-parallel-iteration26/README.md)

## Iteration 27 · Bounded background checkpoint write turns

During the prior 401.819 ms WAL sync, two background flush workers spent
at least 393.710 ms in measured positioned-write calls concurrently. A
FIFO turn now admits one background batch of up to 32 pages per shared
WAL domain at a time. The 20-minute unthrottled run at 1,300 requests/s
reached 28.810 ms write p99 with five missed windows. All physical syncs
were below 50 ms. The prior hotspot reached 52.779 ms and all 32
sampled receipts replayed.
[Iteration 27 report](../benchmarks/phase16-parallel-iteration27/README.md)

## Iteration 28 · Reuse Native page read buffers

The previous 1120 s burst spent at least 224.305 ms of its worst
403.663 ms post-dispatch delay outside physical WAL syncs. Native staging
rose to 3,086.133 ms across four shards in five seconds. The pager now
reads into exclusive recycled buffers when available and copies page
images outside the cache mutex. The sustained run recorded 2,474,895
read payload reuses and passed the original window at 24.708 ms.
Overall p99 was 145.938 ms with 62 missed windows and 90,145 generator
misses. All 32 sampled receipts replayed.
[Iteration 28 report](../benchmarks/phase16-parallel-iteration28/README.md)
