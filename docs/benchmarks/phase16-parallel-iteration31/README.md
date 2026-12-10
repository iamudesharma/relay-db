# Iteration 31 Native reader admission

## The three Iteration 30 read overloads

| Request | Physical shard | Offer offset | Dispatch to response | Physical WAL overlap |
| --- | ---: | ---: | ---: | --- |
| 1199763 | 2 | 922.894615 s | 31.166 ms | 22.296 ms |
| 1199778 | 2 | 922.906153 s | 28.912 ms | 22.296 ms |
| 1200077 | 3 | 923.136153 s | 42.749 ms | No retained sync |

The first two reads overlapped the same WAL sync. No traced checkpoint
overlapped any of the three reads. The 10-second host sample interval
that bracketed them recorded 108,384 additional swap-outs, about 1.65 GiB.
The fixture process recorded one additional page-in in its own sample.
These are time overlaps. The plain HTTP capture has no per-read timing
that identifies the historical rejection path.
[Archived timing joins](diagnostics/summary.json)

## Reproduction and fix

A 75-second diagnostic at 3,900 requests/s used the frozen Iteration 30
binary and opted into its existing server timing headers. Both reproduced
point-read 503s reported a reader queue refusal, zero reader calls, and
zero catalog refusals. Reader queue waits were 11.399 and 11.072 ms.
The diagnostic identifies a reproduced rejection path.
[Diagnostic summary](diagnostics/summary.json)

The old code registered a request on every reader mailbox when all
mailboxes were full. A controlled test paused one request after it
registered, then released both mailbox slots. Tokio granted both slots
to the paused request before repolling it. The second read returned
`Overloaded` while the workers were idle.
[Expected failing regression](diagnostics/duplicate-reservation-before.log)

Multi-reader Native shards now use one FIFO queue for their regular
reader workers. Each waiting read can reserve only one slot. The queue
has the same total capacity of two queued jobs per configured reader
and the existing 10 ms admission timeout. The readers release the queue
lock before executing jobs. Focused tests verify that the second read
enters with the first paused, canceling the paused request frees its slot,
a full queue still reports overload, and the two readers can run
independently.
[Source patch](inputs/source.patch) · [Focused tests](inputs/focused-tests.log)

## Matched workload

The unchanged capacity driver schedules 1,560,000 requests over 1,200
active seconds at 1,300 requests/s. It uses 80% point reads and 20%
32-record writes across four physical shards and 32 tenant partitions.
Compact shared WAL, adaptive grouping, and background checkpoints are
enabled. Tenant rate enforcement, fixed dwell, and bounded pressure
writeback are disabled. The 30-second generator control runs before
Native load. Successful active-load writes are grouped by scheduled
offer time into 120 ten-second windows. A window passes when its write
p99 is strictly below 50 ms.

The host gate observes two minutes of CPU and paging. It requires six
20-second CPU samples at or above 60% idle and zero new swap-outs. The
run also captures paging through the scheduled offers and scopes the
macOS APFS activity log to the fixture's container.

## Two disturbed attempts

Both attempts completed the full workload and passed the CPU preflight. The
scoped APFS collector identified two software-updater mount intervals in
each arm during scheduled offers. The first run also recorded 251,884
host swap-outs in the samples bracketing load. The second had zero new
swap-outs. Both failed the quiet-host audit.

| Attempt | Write p99 | Windows below 50 ms | Worst window | Point-read 503s | Write 503s |
| --- | ---: | ---: | --- | ---: | ---: |
| First | 30.497 ms | 109/120 | 1130–1140 s, 444.320 ms | 1 | 7 |
| Repeat | 27.252 ms | 111/120 | 1130–1140 s, 730.630 ms | 2 | 16 |

All 13,000 offers completed successfully in the historical 920–930 s
window of both attempts. Its write p99 was 42.227 ms on the first and
22.363 ms on the repeat. The three new point-read 503s occurred outside
that window. Their plain HTTP captures lack per-read timing.
[First attempt windows](sustained/window-check.csv) · [Repeat windows](quiet-repeat/window-check.csv)

The first run's 440.477 ms physical WAL sync at 951.034 s took place
entirely inside an updater mount interval. All seven write 503s were
offered in that burst. The repeat's 487.701 ms physical WAL sync at
930.128 s also took place entirely inside a mount interval. That window
had nine write 503s and 38 driver queue drops. The highest write p99
occurred later in both runs.
[First APFS analysis](sustained/apfs-wal-report.json) · [Repeat APFS analysis](quiet-repeat/apfs-wal-report.json)

The observed updater burst spacing varied. After the two disturbed arms,
two scoped watches found no new burst. The third attempt entered preflight
about 53 minutes after the last observed updater mount. The CPU gate
passed. The generator control missed 92 of 39,000 scheduled offers, and
the samples within the Native timeline recorded 218,208 new swap-outs
(3.33 GiB). The isolated benchmark process group was stopped after about
three and a half minutes of Native load. The partial attempt has no
completed HTTP trace or receipt result. Quiet-host qualification remains
open for Iteration 31.
[Prior updater events](inputs/updater-history.json) · [Watch](inputs/updater-watch.log) · [Follow-up watch](inputs/updater-watch-tail.log)
[Partial host evidence](aborted-host-pressure/host-pressure.json)

## Receipt replay

Both completed runs reopened their databases and replayed 32 of 32
sampled acknowledged writes, one per shard and tenant partition pair.
Sampled versioned rows and event heads matched after reopen. Every
replay returned committed and appended zero events.
[First receipt result](sustained/compact.json) · [Repeat receipt result](quiet-repeat/compact.json)

## Repository verification

Formatting, strict Clippy for the default and all-feature workspaces and
the trace fixture, and the locked workspace release build passed. The
default workspace passed 269 tests and the all-feature workspace passed
525, including both reader-queue regressions.
[Checks](verification/status.txt) · [Test counts](verification/test-counts.txt)

The [capture manifest](captures.sha256) covers both completed arms, the
partial attempt, diagnostics, and verification. The
[build command](inputs/candidate-build-command.txt) and
[binary and driver fingerprints](inputs/candidate-and-driver.sha256)
identify the frozen candidate. Run the [quiet host runner](inputs/run-quiet.sh)
from its original `target/phase16-iteration31/run-quiet.sh` location with
a fresh output directory and the frozen binary path.
