# Iteration 32 frozen Native run

## Workload and host

The run uses the byte-identical frozen Iteration 31 macOS arm64 fixture on
the local shared Apple Silicon Mac, as requested after the host check.
The harness verifies the executable and original capacity driver hashes.
The fixture seeds 32 tenant partitions across four physical shards. The
driver schedules 1,560,000 offers over 1,200 active seconds at 1,300
requests/s. The mix is 80% point reads and 20% 32-record writes. Compact
shared WAL, adaptive grouping, and background checkpoints are on.
Tenant rate enforcement, fixed dwell, and bounded pressure writeback are
off.

A two-minute preflight checks CPU idle fractions and host swap-outs, with
a separately measured 30-second generator control and scoped APFS
preflight. The host sampler spans startup, scheduled load, and replay.
The final host audit checks for new swap-outs and scoped APFS events
during offers. The physical machine is shared.
[Frozen fingerprints](inputs/frozen-iteration31.sha256)

## Measurements

Each point read uses the frozen server's existing HTTP timing header.
The wrapper retains timing only for returned HTTP 503s and records
coverage of all returned reads. All write requests use the original
untimed HTTP path. Enabling read timing adds loopback response bytes and
server timing work to the measured load.

The write p99 uses successful writes completed during active load,
bucketed into 120 ten-second windows by scheduled offer. The target is
strictly below 50 ms. The audit also reconciles every point-read 503
against the raw HTTP capture and joins its wire interval to retained
WAL, checkpoint, commit, and host records. The joins show timing
overlap. Available server-timing counters identify the rejection stage.

## Results

The frozen build completed the 20-minute run with a qualified clock.
Of 1,560,000 scheduled offers, 1,558,194 succeeded, including two in
drain. The generator missed 1,806 scheduled offers (1,443 reads and 363
writes). There were zero driver queue drops, rate refusals, and HTTP
errors. The 30-second generator control completed all 39,000 offers.

The server returned timing on all 1,246,557 point-read responses.
The raw HTTP capture and the timing log both recorded **zero point-read
503s**. [Reconciled outcome and timing audit](sustained/iteration32-audit.json)

Overall write p99 was **30.846 ms**. **114 of 120** windows met the
50 ms target. Each missed window is listed below.

| Window | Write p99 |
| --- | ---: |
| 110–120 s | 58.441 ms |
| 250–260 s | 53.021 ms |
| 390–400 s | 53.535 ms |
| 750–760 s | 78.754 ms |
| 770–780 s | 60.346 ms |
| 1080–1090 s | 56.965 ms |

The worst window, 750–760 s, included 514 generator scheduling misses.
Of the 87 successful writes that took at least 50 ms from their scheduled
offer, 50 still took at least 50 ms after dispatch. The longest retained
physical WAL sync overlapping that window was 27.051 ms. The longest
physical WAL sync in the full active run was 37.191 ms. These intervals
alone leave the source of the write tail open.
[All 120 windows](sustained/window-check.csv) · [WAL reduction](sustained/compact.wal-stalls.json)

## Host qualification

The fourth preflight passed with a minimum of 80.28% CPU idle and zero
new swap-outs. During scheduled offers, the host recorded 76,178 new
swap-outs, about 1.16 GiB. Complete scoped APFS logs recorded zero
lifecycle events, and all 120 in-offer host samples had paging counters.
This capture did not qualify as a quiet-host run.
[Host audit](sustained/host-audit.json)

## Receipt replay

The fixture reopened the database and replayed **32 of 32** sampled
acknowledged writes with their original idempotency keys and mutations.
Sampled versioned rows and event heads matched after reopen. The replays
returned committed and appended zero events. The fixture exited zero.
[Frozen fixture result](sustained/compact.json)

## Verification

Formatting, strict Clippy, the default and all-feature workspace tests,
and the locked release build passed. The archived run reductions also
reproduced byte for byte from the raw captures.
[Repository checks](verification/status.txt) · [Test counts](verification/test-counts.txt)

The [capture manifest](captures.sha256) covers the archived inputs,
sustained run, reductions, and verification results. The runner and
read-timing wrapper are archived in [inputs](inputs/). The launcher
expects the runner scripts and timing wrapper at their original paths
under `target/phase16-iteration32/` and takes a fresh output directory and
the frozen Iteration 31 binary.
