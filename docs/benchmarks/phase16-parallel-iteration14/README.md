# Parallel development iteration 14

SQLite WAL/FULL is the production default. Native, adaptive grouping,
bounded writer background progress and declarative agent execution are
experimental or opt-in. The iteration uses the existing worktrees and
retains the prior raw evidence. [Iteration 13 baseline](../phase16-parallel-iteration13/README.md)

## Native qualification and pipeline

Instrumented matched repeats use an offer-clock-aligned timeline for queue
depth, synchronization, grouping, rotation, cache pressure and reservations.
The main 30-second compact arms measured 57.7 and 59.1 ms write p99. The
continuous five-minute compact arm measured 72.046 ms against 94.794 ms
on default, with both replaying all 32 sampled receipts. The 50 ms
objective remains open. The expanded two-shard preparation and
publication model exercised 70,056 states and rejected a premature
publication negative control. [Storage and writer measurements](NATIVE.md)

## Scheduler progress

The authenticated single-shard screen records writer-lane waits and
successful response latency for four tenants. Every arm made derived-index
progress. Native's optional selector reduced observed realtime and bulk
wait maxima while voice wait and successful-response tails increased in
both TTL controls. [Scheduler measurements](SCHEDULER.md)

## Verification and source size

The registry now tracks 53 regressions and 31 invariants across 29 Cargo
targets. Local WAL recovery exercised 8,413 byte prefixes and 4,120
corruption checks. The production barrier and reader pin fixture executed 12
interleavings. The independent model rejected premature publication, early
acknowledgement and pinned-version mutation. A separate archive test passed
four process-exit cuts.

Three derived-file publication callers share authorization and rename logic,
and local Native WAL replay now does one pending-image map lookup. The two
changes add ten runtime lines. The comparable runtime source inventory grew
from 88,531 to 89,603 lines in the final source snapshot.
[Registry, fixtures and architecture audit](verification/README.md)

## Authenticated replay

The same-executable fingerprint switch improved the Native nested replay
median from 2.477 to 2.193 ms in four interleaved pairs. Native escaped
payloads and the SQLite request medians increased. SQLite decode timing
increased before fingerprinting began, so the experiment leaves a general
end-to-end speedup unestablished. Both backends verified 1,560 replays.
[Matched comparisons and stage timings](FINGERPRINT.md)

## Retrieval

The retained 100,000-passage plan uses the pinned HotpotQA sources and E5
encoder. The encoder resumes by checking each prior chunk's identities and
vectors before computing new chunks. A prefix export can benchmark
completed passages, including both independent query cohorts and their
supporting sources, while the remaining chunks are pending. At 15,476 rows,
both backends agreed on 320 vector query results and passed all 24 restart
checks. Lexical-only and hybrid rebuilds returned overload on both
backends under the configured 96 MiB ceiling.
[Corpus and retrieval results](PASSAGE.md)

## Declarative execution and lifecycle

Task definitions reuse the existing checkpoint, tool ledger and inbox. The
opt-in path validates registered model and tool handlers, explicit approval,
committed output predicates, bounded delegation, execution budgets and
cancellation. Retention can remove the bulky terminal definition while
preserving the task identity and replay contract.
[API](../../AGENT_DECLARATIVE_EXECUTION.md) ·
[Policy tests and recovery assumptions](../phase16-iteration14-agent/README.md)

## Voice Duplex and Native beta

Voice Duplex continues to own inference, audio and cancellation. The
recorded spoken task reached terminal state on both frozen backends. The
actual LFM resume input carried the delegated tool's committed result 361
and current memory. Correction and terminal completion subsequently
removed the checkpoint from the application context. The corrected mixed
control completed 12 speech turns and all 436 background offers. Three
final SQLite repeats of the original short WAV passed. The historical
timeout and the separate stale-fence trace remain unresolved.

The experimental Native beta launcher selects compact WAL, adaptive collection
and bounded writer selection explicitly and reports shutdown counters.
The final Native package and updated Voice executable passed local model
readiness, authenticated session termination, archive restore of the ended
session and document, and rollback to the reference profile on the original
root. The live root, archive and restored root had zero SQLite-format files.
[Voice application results](../phase16-iteration14-voice/README.md) ·
[Final beta smoke capture](release/beta-final/smoke.log) ·
[Final beta inputs](release/beta-final/pins.json) ·
[Beta profile and rollback procedure](../../VOICE_NATIVE_BETA.md)

## Release and platform checks

The locked curated dual and SQLite-free Native packages use the same
source snapshot. The initial full default workspace run passed 263 tests
with three ignored. Formatting, strict Clippy, and the locked default and
all-feature workspace release builds passed. The standalone research run
passed 23 tests with one ignored, and the Native-only matrix passed 180
tests with six ignored. The final scoped declarative core and HTTP tests
passed.

The all-feature workspace test run completed 511 passing tests and nine
ignored tests. One target could not start because a disk-full error left its
test executable truncated. A clean rebuild of that exact target passed
three tests with one subprocess fixture ignored. The two runs together
cover 514 passing tests and ten ignored tests. The retry retained all features
and disabled test debug symbols to fit the shared disk.
[Workspace attempt](release/workspace/tests-all.log) ·
[Rebuilt purge target](release/workspace/tests-all-native-purge-rebuilt.log) ·
[Native-only tests](release/workspace/tests-native.log)

Twelve of the fourteen local package checks passed. The two macOS Studio
checks timed out waiting for the first accessibility field with the pinned
test application and again with the current application. The local GUI
session was locked during diagnosis. The authenticated Studio operator API
tests passed in the workspace suite. [Default tests](release/tests-default.log) ·
[Strict all-feature Clippy](release/clippy-all.log) ·
[Standalone research](release/research-tests.log) ·
[Package matrix](release/package/status.txt) ·
[Studio session diagnostic](release/package/studio-session.log) ·
[Executable and source identities](release/package/executables-and-source.sha256)
