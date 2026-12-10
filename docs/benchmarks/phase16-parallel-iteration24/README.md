# The 408 ms Native WAL stall and APFS host interference

## Historical trace

Iteration 23 barrier 88,594 appended 31,270 bytes for shards 4 and 3 in
0.192 ms. Its physical WAL sync then took **407.828 ms**. Interpolating the
adjacent server clock samples places the sync at **11:57:02.856–11:57:03.264
UTC**. The trace records zero overlapping checkpoint or WAL successor
preparation work.

The macOS kernel log shows MobileSoftwareUpdate mounting system volume
`disk3s3` from **11:57:02.830 to 11:57:03.386 UTC**. The database volume
`disk3s1` belongs to the same APFS container. The entire WAL sync falls
inside that mount interval. An AC attach assertion preceded the sync by
about 11 seconds. The interval establishes concurrent same-container
maintenance. Kernel lock and device queue timings remain unmeasured.

The driver offered 530 requests during the sync. All 424 reads and 90 of
106 writes succeeded. The other 16 writes received overload responses.
The generator missed zero offers in the interval. Narrow host log queries
around the other three Iteration 23 syncs above 50 ms found zero classified
mount or seal operations.
[Sanitized historical evidence](historical/) ·
[Iteration 23 WAL trace](../phase16-parallel-iteration23/sustained/compact.wal-stalls.json)

## Segment allocation control

A standalone same-volume test replayed real sampled WAL write sizes in
normal-growth and keep-EOF-preallocation modes, in alternating A/B/B/A
order. Each mode made 3,584 `F_FULLFSYNC` calls. Physical sync p99 was
8.206 ms during normal growth and 8.110 ms with preallocation. In the
first MiB of a segment, the corresponding p99 was 8.749 ms and 7.226 ms.
The maximum was 13.060 ms and 16.453 ms, respectively. Both modes had
zero syncs above 50 ms. The control verifies a small early-segment effect
and leaves the original tail unattributed to file growth.
[Allocation control and raw timings](allocation-probe/) ·
[Darwin file control definitions](https://github.com/apple/darwin-xnu/blob/main/bsd/sys/fcntl.h)

## Host-controlled rerun

The rerun uses the exact frozen Iteration 23 executable and authenticated
workload. The benchmark runner checks the actual temporary database
volume, waits for a quiet same-container updater interval before issuing
the workload, and captures a separate generator control. It reads scoped
APFS lifecycle logs after the offer window so log collection stays outside
the measurement. The reducer preserves every HTTP timing window and
annotates physical WAL syncs that overlap recorded mounts.
[Controlled runner](../../../scripts/phase16/run_host_controlled_i24.sh) ·
[Host collector](../../../scripts/phase16/capture_apfs_i24.py) ·
[Clock correlation](../../../scripts/phase16/analyze_apfs_wal_i24.py)

The frozen executable received 1,560,000 offers over 1,200 active-clock
seconds at 1,300 requests/s. Four physical shards served 32 tenant
partitions with 80% point reads and 20% durable 32-record overwrites. The
fixture used compact WAL, adaptive grouping, background checkpoints,
and zero fixed dwell. The tenant request quota and bounded pressure
writeback were off. The host preflight was quiet. The scoped APFS log
query completed across the run and drain with zero matching mount or seal
events on the database container. The preflight and post-run power
samples both reported battery power.

| 20-minute metric | Iteration 23 | Iteration 24 |
| --- | ---: | ---: |
| HTTP write p99 | 34.996 ms | **33.077 ms** |
| Ten-second windows reaching 50 ms write p99 | 12 / 120 | 8 / 120 |
| Worst ten-second write p99 | 355.973 ms | 73.512 ms |
| Successful writes reaching 50 ms | 1,035 | 749 |
| Longest physical WAL sync | 407.828 ms | 55.259 ms |
| Physical WAL syncs longer than 50 ms | 4 | 1 |
| Physical WAL syncs longer than 128 ms | 1 | 0 |
| Physical WAL commit barriers | 182,666 | 183,536 |
| Physical WAL sync time divided by 1,200 s | 71.30% | 71.13% |
| Completed checkpoints | 1,422 | 1,424 |
| Foreground pressure writeback | 0 ms | 0 ms |
| Successful responses in window | 1,558,779 | 1,559,634 |
| Successful responses during drain | 2 | 3 |
| Generator scheduling misses | 1,197 | 363 |
| Server overload responses | 22 | 0 |
| Client queue drops or rate refusals | 0 | 0 |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The strict aggregate target passed on 311,926 successful in-window
writes. The generator-only control completed all 39,000 offers. The run's
clock qualified with 1,200 server samples and zero discontinuities. The
sparse trace matched all 183,536 barriers through drain and the fixture
histogram's 205 syncs longer than 16 ms, with zero trace drops.
[Same-binary comparison](sustained-comparison.json) · [Raw capture](sustained/)

## Every-window check

Write p99 is scheduled-offer to successful-response latency. Writes are
assigned to ten-second windows by scheduled offer time. All 120 windows
were checked against the strict target of less than 50 ms. The following
eight missed it.

| Active-clock window | HTTP write p99 |
| --- | ---: |
| 90–100 s | 62.380 ms |
| 250–260 s | 63.781 ms |
| 400–410 s | 67.164 ms |
| 570–580 s | 56.964 ms |
| 740–750 s | 73.512 ms |
| 910–920 s | 69.780 ms |
| 1,060–1,070 s | 69.452 ms |
| 1,120–1,130 s | 63.051 ms |

The longest physical sync started at 150.711 s and lasted 55.259 ms. The
150–160 s window had a write p99 of 29.076 ms. In the worst window at
740–750 s, all 13,000 offers succeeded. Twenty-four physical syncs longer
than 16 ms overlapped the window, with a maximum of 32.182 ms. Sampled
writer counters recorded 352 queue waits above 10 ms and 96
acknowledgements above 50 ms.
[All 120 write windows](sustained-report.json) · [Host and WAL audit](sustained/apfs-wal-report.json)

## Receipt replay

All four checkpoint frontiers advanced. The fixture reopened the database,
verified the sampled record versions and event heads, and replayed all
32 sampled receipts with the original keys. Replay appended zero events.

## Reproduction

From the repository root, use a fresh capture directory and the frozen
Iteration 23 executable. The macOS runner reads a scoped kernel log and
requires local access to the host log store.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i24.XXXXXX")
fixture=target/phase16-iteration23/capacity-candidate
caffeinate -is bash scripts/phase16/run_host_controlled_i24.sh "$out" "$fixture"
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/windows.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/windows.json" > "$out/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$out/compact" "$out/compact.apfs.json"
```

[Frozen fixture hash](inputs/frozen-fixture.sha256) · [Host audit inputs](inputs/host-audit.sha256)

## Verification

The archived HTTP windows, WAL trace and host correlations reproduced
byte for byte. Seven host collector and clock-correlation tests and eight
existing Native reducer tests passed. The historical replay independently
reproduced the entire overlap between barrier 88,594 and the Software
Update mount.

The runner's shell syntax, formatting, strict workspace Clippy with both
feature sets, and the locked release build passed. The default workspace
suite passed 265 tests with three ignored. The serial all-feature suite
passed 518 tests with ten ignored.
[Capture checks](verification/capture-checks.log) ·
[Verification status](verification/status.txt) · [Archive hashes](captures.sha256)
