# Iteration 34 Native WAL rotation

## Iteration 33 investigation

Iteration 33 missed the 50 ms write p99 target in five of 120 ten-second windows. In the worst window, a 69.364 ms shared WAL rotation delayed three shards. Nineteen of the window's 36 writes at or above 50 ms clustered around that rotation. The manifest took 40.306 ms. The remaining 29.058 ms covered segment opening, unlink, the post-unlink directory sync, and other rotation work. The old trace could not isolate the second directory sync's duration. Rotation also contributed to the 30–40 s and 280–290 s windows. Shared WAL queueing, physical sync and client offer delay contributed to the other two. [Five-window trace](baseline-write-trace.md)

All 13 point-read 503s expired at Native reader admission without a worker executing the read. Server arrivals clustered around 623.645 s (two on shard 4), 635.910 s (four on shards 2 and 4), and 771.098–771.103 s (seven on shard 1). Waits ranged from 10.942 to 15.995 ms. No retained physical WAL sync or checkpoint overlapped a refused request. A separate 75-second pressure run on the frozen Iteration 31 binary offered 3,900 requests/s and reproduced 27 reader-admission 503s. Some successful predecessors ran in microseconds after long queue waits. Another cluster showed two slow reads simultaneously occupying a shard's workers. The trigger for the larger progress gap remains unresolved. [Pressure findings](frozen-pressure/frozen-pressure-findings.md)

## Verified fix

Rotation now unlinks covered segments after the manifest is durable and leaves the unlink's directory sync to the next directory barrier. The durable manifest already excludes any filename that could reappear after an interruption. Recovery discards such a filename and syncs the directory. Explicit and retention-pressure reclamation sync the directory after unlink. The regression observed three directory calls on the old rotation, two after the fix, and successfully reopened after restoring a retired segment image. [Before](verification/rotation-regression-before.log) · [After](verification/rotation-regression-after.log) · [Implementation](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

The matched candidate performed 295 rotations, 294 of which reclaimed a segment. It issued 591 directory syncs across the measured fixture interval, matching 295 manifest publications and 296 successor preparations. The 294 reclaims added zero directory barriers. For isolated rotations that reclaimed one segment, the median rotation fell from 17.414 to 11.910 ms. Median time outside manifest publication fell from 7.362 to 1.451 ms. The largest recorded rotation fell from 69.364 to 27.899 ms. The runnable trace now keeps every WAL barrier with rotation or reclaim work and retains the previous physical sync threshold and control samples. All 295 candidate rotations were traced, and no Native records were dropped. [Rotation comparison](rotation-comparison.json) · [WAL trace accounting](sustained/compact.wal-stalls.json)

## Matched 20-minute rerun

The local arm offered 1,560,000 requests at 1,300 requests/s, with an 80% point-read and 20% write mix, 32 records per write, 32 tenant partitions, and four physical shards. Compact WAL, adaptive grouping, and background checkpoints stayed enabled. Fixed group dwell stayed at zero. Tenant rate enforcement and bounded pressure writeback were disabled. The packed driver and point-read timing policy matched Iteration 33. Quiet preflight and shared-clock qualification passed. No new swap-outs or scoped APFS events were observed during the run. The baseline and candidate used the same workload but saw different host paging. [Matched configuration](comparison.json) · [Host audit](sustained/host-audit.json)

Overall scheduled-offer write p99 improved from **26.732 to 25.410 ms**. **116 of 120** ten-second windows passed the strict 50 ms target, compared with 115 previously. All five previous misses passed.

| Previous miss | Iteration 33 p99 | Iteration 34 p99 |
| --- | ---: | ---: |
| 30–40 s | 52.362 ms | 20.915 ms |
| 280–290 s | 53.563 ms | 22.215 ms |
| 450–460 s | 56.126 ms | 23.003 ms |
| 620–630 s | 53.384 ms | 19.891 ms |
| 630–640 s | 50.523 ms | 22.134 ms |

| New miss | Scheduled-offer write p99 | Client-worker write p99 | Generator misses |
| --- | ---: | ---: | ---: |
| 10–20 s | 99.824 ms | 91.000 ms | 137 |
| 410–420 s | 51.188 ms | 49.732 ms | 0 |
| 440–450 s | 61.768 ms | 56.397 ms | 92 |
| 1040–1050 s | 101.791 ms | 84.670 ms | 107 |

All 120 windows are listed in the capture. The client-worker clock starts before encoding and socket send, and it includes client and server work. [All 120 windows](sustained/window-check.csv) · [New write misses](rerun-write-trace.md) · [Comparative phase data](residual.json)

## Read results and receipts

The rerun recorded 1,559,390 successful offers, including three drain completions, 608 generator scheduling misses, and two point-read 503s. Both failures were on shard 3 near 1043.659 s and expired at reader admission. No reader executed either call. Every one of the 1,247,514 returned point reads carried timing. The generator control completed all 39,000 offers. [Read misses](rerun-read-trace.md) · [Per-request audit](sustained/iteration34-audit.json)

Receipt replay passed **32 of 32** samples after reopening. Sampled versioned rows and event heads matched. Replayed receipts returned committed and appended zero events. [Fixture report](sustained/compact.json)

## Verification and reproduction

Formatting, strict Clippy, the locked release build, and all 269 default and 525 all-feature workspace tests passed. The WAL trace reducer passed six tests. The timed reports reproduced byte for byte from the archived raw captures.

The release fixture was frozen at `target/phase16-iteration34/capacity-candidate`. From the repository root, run `bash target/phase16-iteration34/run-quiet.sh <fresh-capture-dir> target/phase16-iteration34/capacity-candidate` and then `bash target/phase16-iteration34/reduce.sh <capture-dir>`. The pressure arm uses `trace-read-write-phases.py` with the Iteration 31 binary, `--rate 3900 --seconds 75`. The archive preserves both raw captures and the scripts. [Frozen hash](inputs/candidate.sha256) · [Checks](verification/status.txt) · [Archive checksums](captures.sha256)
