# Native page-buffer reuse during pre-WAL staging

## Iteration 27 burst at 1120–1130 s

The window's write p99 was 284.678 ms from scheduled offer and 231.515 ms
from dispatch. Of 219 completed writes taking at least 50 ms, 214 still
took at least 50 ms after dispatch. The slowest request, 1,456,365,
routed to shard 1. It was offered at 1120.280769 s, dispatched at
1120.281190 s, and completed at 1120.684853 s. Its post-dispatch interval
was 403.663 ms. Two retained WAL syncs intersected 35.358 ms of that
interval. Their member lists contained shards 2 and 3. The request
completed 147.526 ms before the first long dirty flush and had zero
checkpoint or successor overlap. The sparse archive has no request-to-
barrier key and omits most short syncs.
Barrier numbers bound the missing overlap. Even allowing 16 ms for every
potentially overlapping omitted barrier, at least 224.305 ms of the
request's interval fell outside physical commit syncs. Consecutive
barriers also bound an 84.850 ms gap with no commit sync.
[Iteration 27 residual trace](../phase16-parallel-iteration27/residual/residual.json)

Across the four shards, Native pre-WAL transaction staging accumulated
3,086.133 ms in the five-second sample containing the burst, about 10×
the run median of 306.795 ms. The per-shard stage deltas were 727–791 ms,
compared with 92–124 ms in the preceding interval. File-read byte counts
and published transactions stayed similar. The four new writer group
highs spent 59.677–125.611 ms outside measured WAL submission, preparation
callbacks and publication. The stage window covers B-tree updates,
data-file reads, allocation, and time waiting to run.

Point-read p95 measured from dispatch also reached 212.540 ms in one
quarter-second. The server process recorded its two largest page-in jumps
of the run around the burst. The timing identifies where Native group
wall time accumulated. The contribution of thread scheduling, filesystem
and VM service, and pager work to the original stall remains unresolved.
[Historical stage and request reduction](historical/i27-stage-burst.json)

## Pager change and trace coverage

On a data-file cache miss, the pager can now fill an exclusive recycled
4 KiB page payload directly. It also reads directly into new buffers on a
cold miss. This removes the intermediate stack buffer and avoids allocating
a new payload when a recycled one is available. The pager validates the
header, checksum and cell structure before making an image visible in
the cache. A reader holding a reference keeps its image out of the
recycle pool.

Copy-on-write image copying and cold allocation now run after releasing
the cache mutex. The mutex still protects the image pool and cache maps.
The new trace keeps a Native commit record when pre-WAL staging exceeds
8 ms or group wall time exceeds 32 ms. It records the monotonic stage and
WAL boundaries alongside the existing checkpoint and WAL trace. The
fixture also counts file reads and recycled read payloads.
[Pager and buffer tests](../../../crates/relay-storage-native/src/pager.rs) · [Sparse trace](../../../crates/relay-storage-native/src/benchmark_trace.rs)

## First candidate diagnostic

The frozen candidate's first full-trace probe recorded 7,098 generator
scheduling misses and nine overloads. The 30-second generator control
had completed all 39,000 offers. Host load rose from 3.79 to 15.18 during
the Native arm and rose further after the fixture exited. The scoped APFS
log recorded zero mount or seal events. Host-wide counters advanced by
106,333 swap-ins and 372,036 swap-outs during the probe. These observations
establish a shared-host disturbance and leave its trigger unresolved.

The slowest write in that probe took 1,079.097 ms. Its writer queue took
223.021 ms and its group spent 364.787 ms in staging, 218.754 ms in
preparation and 120.760 ms in serialization. Its physical WAL sync took
6.244 ms. The capture is preserved as evidence of timing under
disturbance. The repeat used the same frozen executable. It still
recorded 2,779 generator scheduling misses, 391 driver drops and five
overloads. Both candidate probes saw more generator loss than the
reference, limiting what this short comparison can establish.
[First diagnostic capture](diagnostics/candidate-host-disturbance/) · [Host snapshot](inputs/host-recovery.log)

## Two-minute diagnostic summary

| Metric | Frozen Iteration 27 | Iteration 28, first capture | Iteration 28, repeat |
| --- | ---: | ---: | ---: |
| Scheduled offers | 156,000 | 156,000 | 156,000 |
| HTTP write p99 | 29.824 ms | 171.212 ms | 78.741 ms |
| Generator scheduling misses | 232 | 7,098 | 2,779 |
| Driver queue drops | 0 | 0 | 391 |
| Storage overloads | 0 | 9 | 5 |
| Receipts replayed | 32 / 32 | 32 / 32 | 32 / 32 |

The repeat observed 241,059 recycled payload reads out of 272,482
positioned reads. Both candidate arms ran the same frozen executable with
the same request timing headers and full Native trace as the reference.
The two candidate captures had materially higher generator losses, so
their latency differences include different host and delivered load
conditions.
[Reference versus repeat](diagnostic-comparison.json) · [Reference versus first capture](diagnostic-comparison-host-disturbance.json)

## Sustained unthrottled rerun

The fixture scheduled 1,560,000 offers over 1,200 active seconds at
1,300 requests/s. The mix remained 80% point reads and 20% 32-record
writes across 32 tenant partitions and four physical shards. Compact
WAL, adaptive grouping, and background checkpoints were enabled. Fixed
dwell, tenant rate policy, and bounded pressure writeback were set to
zero or disabled. The 30-second generator control completed 38,969 of
39,000 offers. The active clock qualified and the scoped APFS log
recorded zero mount or seal events.

| Metric | Iteration 27 | Iteration 28 |
| --- | ---: | ---: |
| HTTP write p50 | 10.833 ms | 13.934 ms |
| HTTP write p99 | 28.810 ms | 145.938 ms |
| Ten-second windows below 50 ms | 115 / 120 | 58 / 120 |
| Worst ten-second write p99 | 284.678 ms | 1,043.496 ms |
| Write p99 at 1120–1130 s | 284.678 ms | 24.708 ms |
| Successful responses including drain | 1,559,324 | 1,469,700 |
| Generator scheduling misses | 673 | 90,145 |
| Driver queue drops | 0 | 0 |
| Storage overloads | 3 | 155 |
| Physical WAL barriers | 158,181 | 128,706 |
| Physical WAL syncs above 50 ms | 0 | 46 |
| Longest physical WAL sync | 46.458 ms | 996.318 ms |
| Sampled receipts replayed | 32 / 32 | 32 / 32 |

The generator missed 5.78% of scheduled offers before dispatch. The
successful response rate averaged about 1,225/s and the generator losses
were separate from the 155 storage overloads, all on reads. The host-wide
VM snapshots recorded 338,111 swap-ins and 478,465 swap-outs during the
capture. The scope of those counters is the entire host. The run measures
the delivered workload under those conditions, and its latency changes
cannot isolate the pager change.

The candidate reused an existing payload for 2,474,895 of 2,829,912
positioned reads, or 87.45%. Those reads avoided a fresh payload allocation
on that path. The trace retained 8,021 successful commit groups under the
new selection rule, covering 19,315 transactions. The record set is a
tail sample and its phase percentiles apply to that selection.
[Sustained comparison](sustained-comparison.json) · [Offer accounting](sustained-report.json)

## Every-window check

All 120 ten-second windows had completed writes. The target was a write
p99 strictly below 50 ms from scheduled offer to successful response.
Three writes completed during drain and are listed in the outcome totals.
Sixty-two windows reached or exceeded 50 ms. The 1120–1130 s window
passed at 24.708 ms with all 13,000 offers successful. The following
window reached 268.271 ms with 2,164 generator misses. Sixty windows
still reached 50 ms p99 after using dispatch as the start time. The
full-run dispatch-to-response write p99 was 132.484 ms.

The worst window, 760–770 s, reached 1,043.496 ms. It had 6,393 generator
scheduling misses and seven storage overloads. Of its 637 slow successful
writes, 538 still took at least 50 ms after dispatch. Three retained
groups near 769 s spent 619.029 ms, 485.952 ms and 274.101 ms in pre-WAL
staging. A shard 4 worker flush overlapped this burst, taking 2,635.200 ms
with just 0.046 ms of turn wait.

At the original 1120 s offset, the five-second staging sum fell from
3,086.133 ms to 303.103 ms. All three retained groups there had staging
under 0.365 ms. The longest physical WAL call in Iteration 28 started at
473.321 s and took 996.318 ms, in the 470–480 s window. Nearby groups
spent about 1.035 s in their inclusive WAL submissions. The two bursts
exposed different phases. The scoped APFS log covered both and recorded
zero mount or seal events.
[All 120 window results as CSV](window-check.csv) · [WAL trace](sustained/compact.wal-stalls.json) · [Burst analysis](residual/residual.json)

## Receipt replay and repository verification

The fixture closed and reopened the database, verified the sampled
versioned rows and event heads, and replayed all 32 sampled committed
receipts with their original idempotency keys. Replay appended zero
events. All four checkpoint frontiers advanced.

Formatting, strict workspace Clippy in both feature sets, trace-fixture
Clippy, and the locked release build passed. The default workspace suite
passed 267 tests with three ignored, and the all-feature suite passed
523 tests with ten ignored. The focused Native suite passed 82 tests,
and the host and reducer suites passed 15. The sustained, diagnostic,
and historical reductions reproduced byte for byte from the archive.
[Fixture capture](sustained/compact.json) · [Verification status](verification/status.txt) · [Capture checks](verification/capture-checks.log) · [Archive hashes](captures.sha256)

## Reproduction

Run from the repository root with the frozen candidate. The macOS runner
uses the local APFS log store and records a generator control before the
20-minute arm.

```sh
out=$(mktemp -d "${TMPDIR:-/tmp}/relaydb-i28.XXXXXX")
fixture=target/phase16-iteration28/capacity-candidate
caffeinate -is bash scripts/phase16/run_host_controlled_i24.sh "$out" "$fixture"
python3 -B scripts/phase16/analyze_native_sustained_i19.py "$out/compact" > "$out/window-report.json"
python3 -B scripts/phase16/analyze_native_wal_stalls_i22.py "$out/compact" \
  --sustained-report "$out/window-report.json" > "$out/compact.wal-stalls.json"
python3 -B scripts/phase16/analyze_apfs_wal_i24.py "$out/compact" \
  "$out/compact.apfs.json" > "$out/apfs-wal-report.json"
python3 -B docs/benchmarks/phase16-parallel-iteration28/compare.py \
  docs/benchmarks/phase16-parallel-iteration27/sustained "$out" \
  --focus-start 1120 --require-candidate-write-turns \
  --require-candidate-commit-trace --require-candidate-payload-reuse
```

[Frozen fixture and source hashes](inputs/candidate-inputs.sha256) · [Build command](inputs/candidate-build-command.txt) · [Full diagnostic analysis](analyze_diagnostic.py)
