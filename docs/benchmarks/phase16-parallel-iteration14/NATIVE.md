# Native storage and writer qualification

SQLite WAL/FULL is the production profile. The local Native measurements use
the existing global-WAL layout, fixed durability barriers and disposable
authenticated loopback databases. The workload offers 80% point reads and
20% overwrites to 32 tenants on four shards. The main comparison uses 1,300
offers/s with 32-record writes. The capacity fixture aligns one-second
server snapshots to the Python offer clock through a shared wall-clock
anchor. Ten-second response windows use scheduled offer times and exclude
after-window completions from latency percentiles. Adjacent snapshots
bound the counter window, and sampled depth reflects only observations at
those instants.

The timeline includes writer lane depths and cumulative wait histograms,
Native queue formation, barrier-size and sync histograms, segment rotations,
checkpoints, memory reservations and occasional VFS and page-cache snapshots.
The coordinator counts barriers involving a single shard. It also reports
logical transactions per barrier on average. A shard submission can include
multiple logical transactions, so the single-shard count measures a distinct
quantity from the count of single-transaction barriers.
The sampler limits shard detail reads to 25 ms and marks missing snapshots.
The driver samples process state outside its fixed-arrival loop. VFS traffic
and shared log bytes are software counters. Device statistics, when
available, aggregate activity on the shared host.

## Storage experiment

The additional experiment compares the existing fixed and adaptive
coordinator collection policies on compact WAL. Adaptive collection changes
only the bounded wait for eligible company before a barrier. It can extend
the configured collection deadline by up to 1 ms within the existing 5 ms
cap. Voice and checkpoint requests retain their existing dispatch rules.
The policies use matching compact flags, offers, shard count, receipts and
synchronization. [Coordinator source](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

A two-shard state model extends Iteration 13's ordered staging model. It
enumerates immutable input availability independently of staging, shard-local
CAS outcomes, possible compatible groups, append, sync, independent
publication and acknowledgement. Each shard can have one unpublished
tentative predecessor. Unrelated shards may share a barrier while keeping
independent transaction outcomes. Its sequential per-shard oracle checks
accepted revisions, and compares observed, durable and acknowledged
frontiers at every state. Crash before sync permits old state or complete
unacknowledged redo. The model assumes valid WAL frames and abstracts
allocator state, intra-shard group contents, checkpoint metadata and physical
power loss. The retained negative control publishes a staged value before
the barrier and violates the durable frontier. [Model](../../../scripts/phase16/model_native_groups_i14.py)

The same-shard writer currently waits for its selected group. WAL submission
owns the staged payload and the engine publishes its root after a durable
outcome. Staging a later CAS before that outcome would require a recoverable
tentative root and ownership of its pages, reservations and index versions.
The experiment retains preparation and publication ordering at that boundary.

### Adaptive grouping screen

The fixed and adaptive arms offer the same 1,300/s and 32-record workload
for 45 active seconds. macOS suspended the first pair during the run. The
timeline gaps were 925.3 seconds on fixed and 939.7 seconds on adaptive.
These arms preserve their wake-related scheduling misses and one fixed-arm
`OVERLOADED` response. Both still replayed all sampled receipts.

| Arm | Host suspend | Write p99 | Completed offers | Barriers | Transactions per barrier |
| --- | --- | ---: | ---: | ---: | ---: |
| Fixed A | Yes | 163.543 ms | 58,364 / 58,500 | 7,785 | 1.499 |
| Adaptive A | Yes | 68.933 ms | 58,293 / 58,500 | 7,841 | 1.487 |
| Adaptive B | — | 57.448 ms | 58,500 / 58,500 | 8,289 | 1.412 |
| Fixed B | — | 54.298 ms | 58,500 / 58,500 | 8,325 | 1.405 |

In the continuous pair, adaptive used 36 fewer barriers and had a 3.150 ms
higher write p99. It remains experimental. The two arms each replayed 32
sampled receipts after reopen. [Offer and barrier totals](wal/adaptive-summary.json) ·
[Window attribution](wal/adaptive-timeline.json) · [Power events](wal/host-power-events.log)

## Queue observations

Writer wait histograms now distinguish voice, realtime and bulk work through
writer lifecycle rollover. The aggregate histogram counts the same
selections. Selected transactions run to completion under their current
durability barrier. Wall-clock waiting depends on active group cost,
storage service time, an individual job's FIFO predecessors and admission.

## Matched short windows

| Workload | Native default write p99 | Native compact write p99 |
|---|---:|---:|
| 400/s, one record | 13.805 ms | 16.552 ms |
| 1,300/s, 32 records | 79.728 / 73.057 ms | 59.106 / 57.659 ms |
| 1,920/s, 32 records | 82.888 ms | 62.100 ms |

All four main Native arms completed and replayed their 32 sampled receipts
after reopen. The 400/s compact control had 11 scheduling misses. The
1,300/s SQLite WAL/FULL control measured 10.455 ms write p99 with 552
generator scheduling misses, and the generator-only arm completed all
offers. SQLite read p99 was 0.687 ms. Native read p99 was 0.750–1.185 ms
on default WAL and 0.609–0.667 ms on compact WAL. The lead-in windows
share the same instrumented frozen executable.
[Offer and recovery totals](wal/short-summary.json)

In the sampled 1,300/s ten-second windows, the sync p99 upper bucket was
12 ms in both modes. Compact logged two rotations per observed window,
while default logged 14 to 16. Compact write p99 varied from about 49 to
63 ms across the windowed repeats despite similar sampled rotation counts.
Compact encoded about 13.4 KB per logical transaction against 106.6 KB
on default, a reduction of approximately 87.4%. It completed about
1.41–1.43 transactions per barrier against 1.51–1.57 on default. The
sampled realtime queues peaked at two to three requests in each arm.
The snapshots support separating group wait and rotation activity from
individual barrier percentiles. They establish association across windows
with sampled rather than continuous counters. [Window attribution](wal/short-timeline.json)

## Five-minute screen

The default arm ran continuously for 300 seconds at 1,300 offers/s and
32 records per durable write. It completed 389,997 of 390,000 offers and
refused three with `OVERLOADED`. Write p99 was 94.794 ms. The 10-second
window p99s ranged from 72.174 to 204.391 ms. All 32 sampled receipts
replayed after reopening.

The first compact arm crossed a host suspend near the start. Over its 300
active seconds it completed 389,774 offers, recorded 221 generator misses
and five `OVERLOADED` responses, and replayed all 32 sampled receipts.
Its active-clock write p99 was 70.472 ms. The host wall clock advanced
nearly 1,000 seconds across a single server sample interval. The wall-clock
join yielded zero in-window server samples for this arm. The raw capture
preserves both clocks, and the arm is excluded from continuous matched
qualification. [Offer and recovery totals](wal/long-summary.json) ·
[10-second windows](wal/long-timeline.json) · [Power events](wal/host-power-events.log)

A continuous compact repeat used a temporary macOS AC sleep assertion.
The repeat and default each contributed 300 in-window server samples,
with a maximum adjacent sample interval of 1.003 seconds. Both arms used
the same frozen executable, fixture, rate and durable barrier semantics.

| WAL mode | Read p99 | Write p50 / p95 / p99 | Offers completed | Logical WAL bytes | Rotations | Sampled receipts recovered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.615 ms | 12.715 / 45.653 / 94.794 ms | 389,997 / 390,000 | 8,811,824,524 | 529 | 32 / 32 |
| Compact | 0.572 ms | 11.434 / 35.493 / 72.046 ms | 389,920 / 390,000 | 1,189,483,696 | 71 | 32 / 32 |

Compact's write p99 was 24% lower and logical WAL was 86.5% smaller. The
compact arm still missed the 50 ms requirement and recorded 72 generator
scheduling misses and eight `OVERLOADED` responses. Its 10-second write
p99 ranged from 55.041 to 185.225 ms. The highest compact response tail
occurred with two sampled rotations, a 12 ms sync upper bucket and a
sampled realtime depth of two. The worst default window had 16 rotations,
a 24 ms sync upper bucket and a sampled realtime depth of 14. Across all
windows the sync upper buckets ranged from 12 to 24 ms in both modes.
Reduced encoded volume and rotation frequency explain part of the change
in work. The samples leave other causes of the compact tail open.
[Full compact repeat](wal/compact-continuous-summary.json) ·
[Compact 10-second windows](wal/compact-continuous-timeline.json)

The five-second `iostat` capture measures host-device transfers across the
WAL runs. It includes other activity on the shared host and has no
transaction or filesystem attribution. Native's software counters retain
the per-domain logical WAL and VFS accounting separately.
In the compact repeat, disk0 reported 10.04–127.79 MB/s over 64 interval
samples after the first cumulative row. These include host reads and writes.
[Combined host device samples](wal/wal-device-iostat.log) ·
[Compact host device samples](wal/compact-continuous-device.log)

The longest uninterrupted comparison in this iteration was five minutes.
The optional 20-minute screen was deferred after host suspension interrupted
the first compact arm and the continuous repeat still missed 50 ms. The
dedicated-host and hardware-durability gates remain separate.
