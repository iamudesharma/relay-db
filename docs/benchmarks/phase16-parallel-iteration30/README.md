# Iteration 30 Native point-read overloads

## Iteration 29 trace

The baseline is the frozen Iteration 28 binary used in the
[Iteration 29 quiet-host comparison](../phase16-parallel-iteration29/README.md).
All ten HTTP 503 responses were point reads. One was offered at 24.360 s.
The other nine were offered from 740.212 s through 740.253 s. Eight of
those nine targeted physical shard 4 and one targeted shard 3. The
responses arrived within 57 µs of one another, 50.732–73.427 ms after
dispatch.

All nine responses were returned about 6.18 ms before the overlapping
43.363 ms WAL sync completed. No checkpoint overlapped either refusal
burst. Fifty offers missed generator scheduling within the interval from
the first refused offer to the last refused response in the 740 s burst.
The capture contains HTTP outcome and Native I/O timing. Per-request
server timing was disabled.
[Archived requests and phase overlaps](../phase16-parallel-iteration29/residual.json)

The diagnostic arm requests the frozen executable's existing
`X-RelayDB-Timing` header on reads. It retains only HTTP 503 timings and
counts header coverage for all reads. This adds diagnostic overhead, so
the official sustained comparison uses the unchanged capacity driver
without timing headers.

## Reproduction and fix

At 1,300 requests/s for 180 seconds the frozen fixture returned no 503s
and supplied timing for all 187,200 dispatched reads. At 3,900 requests/s
for 75 seconds it reproduced eight point-read 503s. Each reported one
reader queue admission refusal, zero reader calls, and zero catalog
refusals. The measured reader queue waits ranged from 10.639 to
13.634 ms. The higher-rate run identifies the refusal path on the frozen
binary. The archived 740 s burst lacks per-request counters for direct
attribution.
[Frozen pressure-arm headers and original burst reconciliation](diagnostics/summary.json)

The old point-read path selects a single worker from the shard's reader
pool and waits up to 10 ms on that worker's mailbox. A worker can stay
full while a peer drains. The focused test holds both mailboxes full,
starts an admission, and releases only the peer. The single-mailbox
admission times out. Pooled admission completes the read on the peer
while the first worker is still full. The test also verifies that when
all queues stay full, admission still reports overload.

Native point reads now try the preferred worker and any available peer,
then wait for the first free slot on that shard under one existing 10 ms
timeout. The worker count, mailbox sizes, and request deadline checks
are preserved. SQLite point reads retain their existing worker admission
path. No rate quota was added.

## Sustained workload

Each timed arm schedules 1,560,000 arrivals over 1,200 active seconds at
1,300 requests/s. The original driver uses 80% point reads and 20%
32-record writes against four Native shards and 32 tenant partitions.
Both arms use compact shared WAL, adaptive grouping, background
checkpoints, zero fixed dwell, and disabled tenant rate enforcement and
bounded pressure writeback. Each arm first runs a 30-second generator
control. Write p99 is taken from successful writes completed during
active load and grouped by the scheduled arrival in 10-second windows.
The target is strictly below 50 ms.

| Arm | Point-read 503s | Write 503s | Overall write p99 | Windows below 50 ms | Worst write p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Frozen Iteration 28, from Iteration 29 | 10 | 0 | 23.778 ms | 120/120 | 48.225 ms |
| Iteration 30, first run | 0 | 8 | 26.854 ms | 117/120 | 613.341 ms |
| Iteration 30, repeat | 3 | 0 | 31.071 ms | 115/120 | 307.660 ms |

Both Iteration 30 runs completed all 13,000 offers in the original
740–750 s window. Write p99 there was 21.536 ms on the first run and
23.892 ms on the repeat. The archived baseline had nine point-read
503s and a 28.319 ms write p99 in that window.

| Candidate arm | Windows that missed 50 ms, with write p99 |
| --- | --- |
| First run | 40–50 s (56.826 ms), 130–140 s (613.341 ms), 1190–1200 s (57.361 ms) |
| Repeat | 440–450 s (64.411 ms), 690–700 s (93.550 ms), 710–720 s (60.752 ms), 910–920 s (117.449 ms), 920–930 s (307.660 ms) |

The [first-run window CSV](window-check.csv) and
[repeat window CSV](window-check-repeat.csv) reconcile all 120 windows
against the frozen baseline. Both clocks qualified and both 30-second
generator controls completed all 39,000 offers. During timed load the
first run recorded 297 generator scheduling misses and 277 driver queue
drops. The repeat recorded 1,917 generator misses and zero queue drops.
There were zero tenant rate refusals in either arm.

## Remaining overloads and paging

Both candidate runs passed the quiet-host preflight, then experienced
host paging during timed load. The samples bracketing the offers added
113,096 swap-outs in the first run (1.73 GiB) and 207,051 in the repeat
(3.16 GiB). The frozen baseline recorded zero swap-outs. The scoped APFS
log showed zero mount or seal events during timed offers in all three
runs. The two updater mount intervals captured in the first arm started
after offers ended. These observations limit cross-run comparisons of
write tail latency. [Host and generator audit](host-audit.json)

The first run's eight write 503s and 277 driver drops landed in 130–140 s.
All eight write 503s overlapped a 657.585 ms physical WAL sync, and the
writer admission rejection counters reconciled all eight by shard.
In the repeat, all three point-read 503s landed around 923 s, in a
window with 1,329 separate generator scheduling misses. Two reads on
shard 2 overlapped a 22.296 ms WAL sync. No retained physical sync
overlapped the third read, on shard 3, and no traced checkpoint
overlapped the three reads. The host samples bracketing those reads
added 108,384 swap-outs. The final runs used plain requests, so their
captures cannot identify the server path that rejected those three reads.
[First run trace](sustained/residual.json) · [Repeat trace](quiet-repeat/residual.json)

## Receipt replay

Both candidate fixtures reopened their databases and replayed all 32
sampled acknowledged writes, one per shard and tenant partition pair.
The fixture checked sampled versioned rows and event heads, then replayed
the original idempotency keys and mutations. All replays returned
committed and appended zero events. Both fixtures exited successfully.
[First run capture](sustained/compact.json) · [Repeat capture](quiet-repeat/compact.json)

## Repository verification

Formatting, strict Clippy for the default workspace, all features, and
the trace fixture, and the locked workspace release build passed. The
default workspace passed 268 tests and the all-feature workspace
passed 524. Both suites included the reader-admission regression.
[Checks](verification/status.txt) · [Test counts](verification/test-counts.txt)

## Reproduction

The [build command](inputs/candidate-build-command.txt),
[source patch](inputs/source.patch), and
[binary and driver manifest](inputs/candidate-and-driver.sha256) identify
the frozen candidate. With the runner restored at its original
`target/phase16-iteration30/run-sustained.sh` path, start a fresh timed
capture from the repository root.

```sh
caffeinate -is bash target/phase16-iteration30/run-sustained.sh \
  target/phase16-iteration30/reproduction \
  target/phase16-iteration30/capacity-candidate
```

The [archive manifest](captures.sha256) covers the two sustained arms,
their reductions, the diagnostics, and the input records.
