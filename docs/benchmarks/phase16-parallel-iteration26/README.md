# Background dirty-page flush for Native checkpoints

## Iteration 25 WAL burst at 690–700 s

The window reached 205.404 ms write p99. Of the 82 successful writes
taking at least 50 ms, 74 still took at least 50 ms after dispatch and 71
overlapped a physical WAL sync above 50 ms. The slowest write overlapped
324.707 ms of four consecutive physical sync calls between 695.895 and
696.229 s.

| Barrier | Physical sync | Append start to sync start |
| ---: | ---: | ---: |
| 93,080 | 31.102 ms | 0.050 ms |
| 93,081 | 62.245 ms | 0.050 ms |
| 93,082 | 90.118 ms | 0.087 ms |
| 93,083 | 142.699 ms | 0.054 ms |

Those barriers had zero traced checkpoint, successor, rotation or reclaim
overlap. Fifty generator misses occurred in one consecutive tranche during
the second barrier. Already-dispatched writes still waited for the sync
burst. The host capture recorded zero same-container APFS mount or seal
events. The nominal five-second `iostat` bucket at the burst showed the
run's highest `disk0` throughput, 279.14 MiB/s. That host sample has no
per-process or per-call attribution. The WAL trace measures elapsed call
time and could not separate scheduler delay, filesystem service and device
wait.
[WAL overlap and timing](../phase16-parallel-iteration25/residual/residual.json) · [Host I/O samples](../phase16-parallel-iteration25/sustained/compact.host-io.log) · [APFS capture](../phase16-parallel-iteration25/sustained/compact.apfs.json)

## Iteration 25 checkpoint flush at 730–740 s

The window reached 107.699 ms write p99 with zero retained physical WAL
syncs above 16 ms. All 55 successful writes taking at least 50 ms
overlapped a checkpoint. All three overloads mapped to shard 2. That
shard's longest checkpoint started at 736.193 s and took 248.192 ms.
The committer spent 209.589 ms flushing 2,713 pages before its worker
started. The 2,058 positioned writes took 201.881 ms in total, while
waiting for the cache mutex took 0.018 ms. The longest positioned write
took 5.968 ms. This establishes where the committer spent its time.
The shared-clock join records interval overlap for individual requests.
[Checkpoint phase breakdown](../phase16-parallel-iteration25/residual/residual.json)

## Change to the checkpoint critical path

For soft shared-WAL background checkpoints, the shard committer captures
the root and exact shared-WAL position, writes the replacement freelist,
then transfers the dirty-page map to its worker. The worker flushes the
captured images before the ordered data and metadata barriers. Both dirty
maps count toward the existing cache cap. WAL-backed commits can proceed
while they fit the available slots and WAL budget. Foreground disk writes
wait for the worker, and reads prefer the newer dirty image when a page
ID is reused. The checkpoint advances only the captured prefix after the
ordered barriers succeed.

The focused regressions exercised a reused page ID with old and new
images, a later commit while the first background page write was paused,
and replay beyond the captured prefix.
[Checkpoint scheduling](../../native/CHECKPOINT_SCHEDULING.md) · [Pager](../../../crates/relay-storage-native/src/pager.rs) · [Shared WAL tests](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Matched two-minute probes

The frozen Iteration 25 reference and Iteration 26 candidate each offered
156,000 requests at 1,300 requests/s. Each mixed 80% point reads with 20%
32-record writes across 32 tenant partitions and four physical shards.
Compact WAL, adaptive grouping and background checkpoints were enabled.
Fixed dwell was zero. Tenant quotas and bounded pressure writeback were
off. Both active clocks qualified and both host captures recorded zero
same-container APFS mount or seal events.

| Metric | Iteration 25 | Iteration 26 |
| --- | ---: | ---: |
| HTTP write p99 | 30.115 ms | 27.482 ms |
| Worst ten-second write p99 | 48.057 ms | 47.976 ms |
| Ten-second windows at or above 50 ms | 0 / 12 | 0 / 12 |
| Committer checkpoint preparation p99 | 18.461 ms | 0.324 ms |
| Dirty-page flush p99 | 18.449 ms | 18.723 ms |
| Complete checkpoint p99 | 84.695 ms | 82.686 ms |
| Flushes fully on worker before data sync | 0 / 138 | 138 / 138 |
| Positioned dirty-page writes | 227,118 | 227,148 |
| Physical WAL barriers | 15,932 | 15,992 |
| Generator scheduling misses | 7 | 0 |
| Storage overloads | 0 | 0 |
| Receipt replays | 32 / 32 | 32 / 32 |

The trace shows almost the same number of positioned writes in both arms.
The change moved their time off the committer. The candidate's total WAL
sync time was 76.024 s, compared with 75.441 s for the reference.
[Probe accounting](probe-comparison.json)

## Sustained unthrottled rerun

The candidate offered 1,560,000 requests over 1,200 active seconds at
1,300 requests/s with the same workload and flags. The 30-second
generator-only control completed all 39,000 offers, with one completing
during drain. The active clock qualified. The scoped host log recorded
zero APFS mount or seal events.

| Metric | Iteration 25 | Iteration 26 |
| --- | ---: | ---: |
| HTTP write p50 | 10.752 ms | 10.700 ms |
| HTTP write p99 | 30.637 ms | 34.390 ms |
| Ten-second windows at or above 50 ms | 7 / 120 | 11 / 120 |
| Worst ten-second write p99 | 205.404 ms | 759.500 ms |
| Write p99 at 690–700 s | 205.404 ms | 26.029 ms |
| Write p99 at 730–740 s | 107.699 ms | 22.310 ms |
| Committer checkpoint preparation p99 | 46.353 ms | 0.227 ms |
| Maximum committer checkpoint preparation | 209.873 ms | 3.772 ms |
| Dirty-page flush p99 | 46.339 ms | 135.782 ms |
| Complete checkpoint p99 | 97.527 ms | 186.829 ms |
| Dirty flushes fully on worker before data sync | 0 / 1,423 | 1,420 / 1,420 |
| Physical WAL commit barriers | 157,804 | 158,888 |
| Total physical WAL sync time | 740.817 s | 754.893 s |
| Physical WAL syncs above 50 ms | 8 | 16 |
| Longest physical WAL sync | 142.699 ms | 401.819 ms |
| Successful responses, including drain | 1,559,453 | 1,558,080 |
| Generator scheduling misses | 528 | 1,507 |
| Driver queue drops | 0 | 383 |
| Storage overloads | 19 | 30 |
| Receipt replays | 32 / 32 | 32 / 32 |

All 13,000 offers succeeded in both previously targeted windows during the
candidate run. Both windows met the target. The full-run p99, number of
missed windows and worst-window p99 regressed. Tenant rate refusals and
foreground pressure writeback time were both zero. Generator misses, driver
drops and storage overloads are counted separately from HTTP latencies.
[Sustained comparison](sustained-comparison.json) · [Scoped host audit](sustained/apfs-wal-report.json)

## Every-window check

Write p99 measures scheduled offer to response for successful writes that
completed before the end of active load. Writes are assigned to their
windows by scheduled offer time. Three more successful writes completed
during drain and appear in the offer accounting. All 120 ten-second windows
had completed writes. Eleven windows reached or exceeded 50 ms.

| Active-clock window | Write p99 | Successful writes ≥50 ms | Physical WAL syncs >16 ms overlapping window |
| --- | ---: | ---: | ---: |
| 50–60 s | 95.164 ms | 58 | 4 |
| 420–430 s | 173.395 ms | 71 | 7 |
| 430–440 s | 153.223 ms | 97 | 7 |
| 440–450 s | 61.525 ms | 48 | 18 |
| 450–460 s | 83.115 ms | 47 | 10 |
| 460–470 s | 176.447 ms | 75 | 7 |
| 790–800 s | 54.411 ms | 35 | 14 |
| 1,130–1,140 s | 56.645 ms | 33 | 0 |
| 1,150–1,160 s | 468.070 ms | 171 | 14 |
| 1,160–1,170 s | 759.500 ms | 606 | 15 |
| 1,170–1,180 s | 123.039 ms | 198 | 14 |

At 1,160–1,170 s, 586 of the 606 slow successful writes still took at
least 50 ms after dispatch. All 383 driver queue drops and 22 of the 30
storage overloads fell in this window. The longest WAL sync began at
1,161.632 s and spent 401.819 ms inside the physical call. A background
dirty flush on each of shards 2 and 3 overlapped the whole call. The
longest worker flush took 2.154 s, including 2.150 s across 2,054
positioned writes. Its largest individual write took 11.611 ms. Across
the run, this was the only recorded dirty-flush overlap among the 16
physical syncs longer than 50 ms. In this window, 474 slow writes
overlapped at least one of the two worker flushes. Sixty-four overlapped
the single 401.819 ms WAL call. All 64 client workers were occupied about
138 ms before the sync began. The driver subsequently reached its
256-entry queue cap, and all 383 queue drops happened before dispatch.
The 22 storage overloads were write responses for requests sent on both
sides of the sync interval. The time join establishes concurrency. It
cannot identify which subsystem delayed the calls.
[All 120 HTTP windows](sustained-report.json) · [Physical WAL trace reduction](sustained/compact.wal-stalls.json) · [Late-burst reduction](residual/late-burst.json)

## Receipt replay

All four checkpoint frontiers advanced. The fixture closed and reopened
the database, verified the sampled versioned rows and event heads, and
replayed all 32 acknowledged receipts with their original idempotency keys.
Each replay returned a committed receipt and appended zero events.
[Fixture capture](sustained/compact.json)

## Reproduction

Run from the repository root with the frozen executable. The macOS runner
uses the local host log store and a fresh capture directory.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i26.XXXXXX")
fixture=target/phase16-iteration26/capacity-candidate
caffeinate -is bash scripts/phase16/run_host_controlled_i24.sh "$out" "$fixture"
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/window-report.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/window-report.json" > "$out/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$out/compact" \
  "$out/compact.apfs.json" > "$out/apfs-wal-report.json"
python3 -B docs/benchmarks/phase16-parallel-iteration26/compare.py \
  docs/benchmarks/phase16-parallel-iteration25/sustained "$out"
```

[Frozen fixture and source hashes](inputs/candidate-inputs.sha256) · [Build command](inputs/candidate-build-command.txt)

## Verification

The three reports for each of the three timed runs, both workload
comparisons and the late-burst reduction reproduced byte for byte from
the archived captures. The sustained trace accounted for all 158,888
barriers and reported zero dropped Native trace records.

Formatting, strict workspace Clippy with both feature sets, trace-fixture
Clippy and the locked release build passed. The default workspace suite
passed 266 tests with three ignored. The serial all-feature suite passed
521 tests with ten ignored. All 80 focused Native tests and all 15 host
and reducer tests passed.
[Verification status](verification/status.txt) · [Capture checks](verification/capture-checks.log) · [Archive hashes](captures.sha256)
