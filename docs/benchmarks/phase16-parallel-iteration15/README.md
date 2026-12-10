# Native shared WAL frontier work

Each singleton append for an existing shard used to copy the shared WAL's
whole frontier map. The committer now validates that one shard's next
sequence before I/O and updates its existing entry after the same sync.
New shards still stage their entry before I/O. Multi-frame appends still
prepare and validate a staged map, including when one shard contributes
multiple frames. The append preserves the previous WAL frame encoding,
offset arithmetic and poison-on-ambiguous-write behavior.
[Storage implementation](../../../crates/relay-storage-native/src/shared_wal.rs)

## Recovery evidence

The mixed singleton and group test compares live and reopened frontiers
and checks that a sequence gap causes no write or sync. The failed-sync
test first establishes a committed frontier, then fails synchronization
of the next compact singleton. The live frontier and offset stay at the
previous commit, the live writer poisons, and complete frames can replay
when reopened. Its payload-corruption control rejects a WAL frame with a
failed checksum.
[Shared WAL tests](../../../crates/relay-storage-native/src/shared_wal/tests.rs)

The wider kernel run also exposed a race in the automatic checkpoint
test. A write receipt can reach the test before maintenance inspects the
foreground queue. The following write can then legitimately defer
maintenance. The fixture now observes the automatic checkpoint frontier
before offering the write that triggers rotation. This keeps the expected
rotation, reclamation, manifest sync and reopen assertions.
[Checkpoint fixture](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

## Measurement design

The isolated probe calls the public shared WAL append on a byte-counting
VFS and records allocations and software elapsed time. Its sync is a
no-op. The numbers describe software work under the counting allocator.
The end-to-end runs use the authenticated HTTP capacity fixture, real
durable Native sync, four shards, 32 tenants, and an 80% read / 20% write
mix. The main arms use 1,300 offers/s and 32-record writes. The control
uses 400 offers/s and single-record writes. The same host ran the arms
serially. Identical timing code and workload parameters apply to the
frozen baseline and candidate. [Allocation probe](../../../scripts/phase16/native_wal_frontier_probe.rs) ·
[HTTP driver](../../../scripts/phase16/capacity.py)

The pilot used a broader singleton implementation. Its write p99 varied
from 65.693 to 159.242 ms, while the paired baselines ranged from 60.825
to 74.955 ms. Generator scheduling misses ranged from 62 to 953 in
the main arms. The report retains these runs because the observed latency
varied with the run conditions. The final candidate keeps allocation for
new shard frontiers on the staged path before I/O. [Pilot results](pilot-summary.json)

## Isolated frontier cost

The probe ran six alternating baseline and candidate pairs on each shape.
Each cell performs 60,000 appends with 128-byte frames after seeding all
frontiers. Timing is the median elapsed time per append across the six
runs. Allocation counts include the public append's output and framing
buffers. The reusable production prepared buffer can change those
absolute counts, while the frontier map allocation is shared work.

| Registered shards | Frames per append | Baseline allocations / append | Candidate allocations / append | Baseline median ns / append | Candidate median ns / append |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 3 | 2 | 248.8 | 233.9 |
| 4 | 1 | 3 | 2 | 250.9 | 231.6 |
| 32 | 1 | 7 | 2 | 416.8 | 232.6 |
| 4 | 4 | 3 | 3 | 440.4 | 429.0 |

The four-frame control stays on staged batch validation. Its timing ranges
overlap across variants. All final count results agreed across the six pairs.

## Authenticated HTTP results

The final comparison used two 20-second pairs with reversed order on the
second pair. The one-record control ran for 15 seconds per variant. There
were no database refusals. The uncompleted offers in the table were all
generator scheduling misses. Every arm replayed 32 receipts after reopening.

| Native compact WAL | Successful offers | Write p50 | Write p99 |
| --- | ---: | ---: | ---: |
| Main baseline A | 25,963 / 26,000 | 9.818 ms | 57.187 ms |
| Main candidate A | 25,965 / 26,000 | 10.158 ms | 62.742 ms |
| Main candidate B | 25,932 / 26,000 | 10.435 ms | 135.430 ms |
| Main baseline B | 25,902 / 26,000 | 9.148 ms | 58.813 ms |
| One-record baseline | 6,000 / 6,000 | 6.131 ms | 13.177 ms |
| One-record candidate | 5,996 / 6,000 | 6.390 ms | 15.858 ms |

The candidate's write p99 rose in both main pairs and in the one-record
control. The slowest candidate arm recorded 121 syncs above 12 ms, against
15 in its paired baseline. That pair's transport write p99 also rose from
56.962 to 135.326 ms, so the higher tail persisted after the driver sent
each request. Attributing the added latency requires per-group timing.
The results support the allocation reduction and leave an end-to-end
speedup unproven. The 50 ms target remains open.
[Final results](final-summary.json) · [Raw captures and executable identities](final/)

## Workspace verification

The default suite passed 263 tests with three ignored. The all-feature
suite passed 515 tests with ten ignored. Both suites used the locked
dependency graph and a test profile with debug symbols disabled. The
corrected checkpoint fixture also passed 20 consecutive invocations of
the all-feature test executable.
[Default test log](verification/workspace-default.log) ·
[All-feature test log](verification/workspace-all.log) ·
[Checkpoint repeats](verification/checkpoint-repeat.log)

The standalone Native rerun passed 75 tests, including power and recovery
scenarios. Formatting, strict workspace Clippy with all targets and
features, and the locked release workspace build passed. The first Native
kernel run's failing checkpoint assertion is retained alongside the rerun.
[Native rerun](verification/native-kernel-retry.log) ·
[Initial Native run](verification/native-kernel.log) ·
[Clippy](verification/clippy-final.log) · [Release build](verification/release.log)

## Next iterations

The next milestone is aligning the server and generator clocks and
exposing the existing per-shard execution counters. That lets the next
experiment target the component present in the slow requests. The compact
WAL write p99 gate remains below 50 ms at the original workload.
[Native development plan](../../native/NEXT_ITERATIONS.md)
