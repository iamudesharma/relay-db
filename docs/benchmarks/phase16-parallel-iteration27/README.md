# Coordinating background checkpoint writes in a shared WAL domain

## Iteration 26 burst at 1160–1170 s

Write p99 reached 759.500 ms. Of 606 writes taking at least 50 ms, 586
still took at least 50 ms after dispatch. The client reached all 64
worker slots about 138 ms before the longest WAL sync began and later
filled its 256-entry queue. The window recorded 383 driver queue drops
before dispatch and 22 write overload responses. It recorded zero
generator scheduling misses.
[Burst reduction](../phase16-parallel-iteration26/residual/late-burst.json)

| Interval | Active-clock start | Duration | Calls | Cumulative positioned-write time | Largest positioned write |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shard 3 checkpoint dirty flush | 1,160.886660 s | 2,154.403 ms | 2,054 | 2,150.111 ms | 11.611 ms |
| Shard 2 checkpoint dirty flush | 1,160.901486 s | 2,107.172 ms | 2,078 | 2,103.355 ms | 11.587 ms |
| WAL barrier 155,247 | 1,161.631650 s | 401.819 ms | 1 | | |

Only 3.817 ms and 4.292 ms of the two flushes fell outside their measured
positioned-write calls. Subtracting both gaps from the common span gives
a lower bound of 2,099.063 ms with both workers inside those calls. At
least 393.710 ms of the 401.819 ms WAL sync overlaps both workers' measured
calls. These are elapsed VFS intervals. The archive does not distinguish
filesystem service, device queueing and thread descheduling.

Other parts of the run also had long calls. The trace recorded no
dirty-flush overlap for 15 of the 16 WAL syncs above 50 ms. The late burst
accounted for 2.107 s of the run's 2.352 s with at least two background
dirty flushes active. The scoped host log reported zero APFS mount or
seal events. These measurements isolate concurrent page writes as an
amplifier to test and leave the initial stall trigger unverified.
[Historical timing bound](historical/i26-flush-overlap.json) · [WAL and checkpoint comparison](../phase16-parallel-iteration26/sustained-comparison.json)

## Bounded background write turns

Soft background checkpoints in a multi-shard Native WAL domain now share
one FIFO queue for dirty-page write turns. Each turn covers at most one
existing batch of up to 32 pages. The worker releases the turn before it
publishes the written pages to the cache. WAL appends and sync, cache
locks, and the ordered checkpoint durability barriers run outside the
turn. A failed batch releases its turn on return. The cap applies
per WAL domain, including a domain whose shard files span devices.

The two-shard regression pauses the first checkpoint inside a page write,
observes the second waiting, and acknowledges a later WAL commit while the
turn stays held. Both captured prefixes complete after release and the
later commit replays on reopen. The fixture records turn counts, admission
wait and the largest turn duration in the checkpoint trace.
[Pager](../../../crates/relay-storage-native/src/pager.rs) · [Two-shard regression](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Matched two-minute probes

Each frozen binary offered 156,000 requests over 120 seconds at 1,300
requests/s. The mix was 80% point reads and 20% 32-record writes across 32
tenant partitions and four physical shards. Compact WAL, adaptive
grouping and background checkpoints were enabled. Fixed dwell was zero.
Tenant quotas and bounded pressure writeback were off. Both clocks
qualified and both scoped APFS captures recorded zero mount or seal events.

| Metric | Iteration 26 | Iteration 27 |
| --- | ---: | ---: |
| HTTP write p99 | 31.922 ms | 24.004 ms |
| Worst ten-second write p99 | 53.438 ms | 26.661 ms |
| Ten-second windows at or above 50 ms | 1 / 12 | 0 / 12 |
| Dirty flush p99 | 86.991 ms | 22.716 ms |
| Physical WAL syncs above 16 ms | 23 | 5 |
| Physical WAL syncs above 50 ms | 0 | 0 |
| Generator scheduling misses | 6 | 14 |
| Driver queue drops and storage overloads | 0 | 0 |
| Receipts replayed | 32 / 32 | 32 / 32 |

All 138 candidate flushes with page output used the turn queue. They took
12,297 turns with 0.471 ms of summed acquisition time and a longest turn
of 5.356 ms. Candidate flush spans never overlapped in the short probe.
The test measures the cost of turn admission in ordinary conditions, and
the regression test separately exercises contention.
[Probe comparison](probe-comparison.json)

## Sustained unthrottled rerun

The candidate offered 1,560,000 requests over 1,200 active seconds at
1,300 requests/s with the same workload and flags. The 30-second
generator-only control completed 38,913 of 39,000 offers and recorded 87
scheduling misses. Both sustained clocks qualified. The candidate's
scoped APFS capture recorded zero mount or seal events.

| Metric | Iteration 26 | Iteration 27 |
| --- | ---: | ---: |
| HTTP write p50 | 10.700 ms | 10.833 ms |
| HTTP write p99 | 34.390 ms | 28.810 ms |
| Ten-second windows at or above 50 ms | 11 / 120 | 5 / 120 |
| Worst ten-second write p99 | 759.500 ms | 284.678 ms |
| Write p99 at 1160–1170 s | 759.500 ms | 52.779 ms |
| Successful writes taking at least 50 ms | 1,669 | 543 |
| Background checkpoint dirty flush p99 | 135.782 ms | 48.536 ms |
| Longest background checkpoint dirty flush | 2,154.403 ms | 615.097 ms |
| Complete background checkpoint p99 | 186.829 ms | 114.317 ms |
| Physical WAL commit barriers | 158,888 | 158,181 |
| Total physical WAL sync time | 754.893 s | 754.936 s |
| Physical WAL syncs above 50 ms | 16 | 0 |
| Longest physical WAL sync | 401.819 ms | 46.458 ms |
| Generator scheduling misses | 1,507 | 673 |
| Driver queue drops | 383 | 0 |
| Storage overloads | 30 | 3 |
| Successful responses, including drain | 1,558,080 | 1,559,324 |
| Receipt replays | 32 / 32 | 32 / 32 |

All 1,423 candidate background flushes with page output used the turn
queue. The trace recorded 123,203 turns, 657.224 ms of summed admission
time, and a longest turn of 31.560 ms. The largest cumulative wait for a
single flush was 220.959 ms. Flush wall spans include admission waits.
Two or more spans overlapped for 686.480 ms in the candidate versus
2,352.316 ms in the reference. The turn test verifies that overlapping
candidate spans cannot issue dirty-page writes simultaneously within a
domain.

Total WAL sync time stayed near 755 s while the observed worst sync and
flush fell. This is one sustained run per binary. The measurements do
not identify the host or storage conditions that trigger individual slow
calls. Both runs recorded zero foreground pressure writeback, and the
candidate recorded zero tenant rate refusals.
[Sustained comparison](sustained-comparison.json) · [Scoped host audit](sustained/apfs-wal-report.json)

## Every-window check

Writes completed during active load are assigned to ten-second windows
by scheduled offer time. Write p99 measures scheduled offer to response.
Three successful writes completed during drain and appear in the offer
accounting. All 120 windows had successful writes and were checked
against the strict target of less than 50 ms.

| Missed window | Write p99 | Successful writes ≥50 ms | Of those, ≥50 ms after dispatch |
| --- | ---: | ---: | ---: |
| 350–360 s | 59.596 ms | 52 | 52 |
| 880–890 s | 59.302 ms | 54 | 53 |
| 1060–1070 s | 75.740 ms | 58 | 58 |
| 1120–1130 s | 284.678 ms | 219 | 214 |
| 1160–1170 s | 52.779 ms | 28 | 26 |

All five also reached 50 ms p99 when measuring from dispatch to response.

The surrounding 1150–1160 s and 1170–1180 s windows passed at
23.727 ms and 30.481 ms. The original 1160–1170 s window still missed.
Its 28 slow writes were all offered in second 1169. It had zero driver
drops and zero storage overloads. The slowest overlapped one 16.540 ms
physical WAL sync and a shard 2 dirty flush with 4.791 µs of summed turn
wait.

The new worst window had 39 generator scheduling misses and all three
storage overloads from the sustained run. Write p99 from dispatch was
231.515 ms. The slowest write took
403.663 ms after dispatch and overlapped 35.358 ms of retained WAL syncs.
It completed before the two longest checkpoint flushes in the window.
Those later flushes lasted 615.097 ms and 493.521 ms, including
199.863 ms and 220.959 ms of accumulated turn wait. Of the 219 slow
writes, 86 overlapped one or both of those flushes. The earlier delay
remains unattributed.
[All 120 HTTP windows](sustained-report.json) · [Physical WAL trace](sustained/compact.wal-stalls.json) · [Remaining burst analysis](residual/residual.json)

## Receipt replay

All four checkpoint frontiers advanced. The fixture closed and reopened
the database, compared sampled versioned rows and event heads and replayed
all 32 receipts with the original idempotency keys. Each returned a
committed receipt and replay appended zero events.
[Fixture capture](sustained/compact.json)

## Reproduction

Run from the repository root with the frozen candidate executable. The
macOS runner requires the local host log store and a fresh capture
directory. It runs a generator-only control before the timed Native arm.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i27.XXXXXX")
fixture=target/phase16-iteration27/capacity-candidate
caffeinate -is bash scripts/phase16/run_host_controlled_i24.sh "$out" "$fixture"
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/window-report.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/window-report.json" > "$out/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$out/compact" \
  "$out/compact.apfs.json" > "$out/apfs-wal-report.json"
python3 -B docs/benchmarks/phase16-parallel-iteration27/compare.py \
  docs/benchmarks/phase16-parallel-iteration26/sustained "$out" \
  --focus-start 1160 --require-candidate-write-turns
```

[Frozen fixture and source hashes](inputs/candidate-inputs.sha256) · [Build command](inputs/candidate-build-command.txt)

## Verification

All nine standard benchmark reports, both comparisons, the historical
overlap bound and the residual-window analysis reproduced byte for byte.
The sustained WAL trace accounted for all 158,181 physical barriers with
zero dropped trace records.

Formatting, strict workspace Clippy with both feature sets, trace-fixture
Clippy and the locked release build passed. The default workspace suite
passed 266 tests with three ignored. All 81 focused Native tests and all
15 host and reducer tests passed. The first all-feature run failed the
existing independent-WAL memory-pressure assertion also recorded in
Iteration 23. It passed in isolation and in the full repeat, which passed
522 tests with ten ignored. The archive preserves both suite logs.
[Verification status](verification/status.txt) · [Capture checks](verification/capture-checks.log) · [Archive hashes](captures.sha256) · [Prior memory-pressure evidence](../phase16-parallel-iteration23/README.md#verification)
