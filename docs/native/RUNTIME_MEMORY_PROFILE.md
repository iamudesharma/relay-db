# Native runtime memory profile

The open-loop harness records process RSS and context-switch counters alongside application memory and storage observations. macOS uses the SDK's `PROC_PIDTASKINFO` for the benchmark's child PID. Linux can use the child's `/proc` status. The child's wall, user and system times and peak RSS come from `wait4`. In-process macOS samples record aggregate allocator blocks, allocated bytes and bytes in use. These are different units and scopes.

- Before opening the database, the child samples allocator state.
- At the start of measurement it records the active shards, process allocator, global reservations and the shared queues and segments.
- During measured work the engine records an observation every five seconds. The external child sampler has a separate clock starting at process launch.
- After drain it samples again before any explicit checkpoint. Native then checkpoints each physical shard and records the working set and allocator once more.

The shard working set includes resident internal, leaf and overflow pages, dirty pages, retired and free IDs, active snapshots, live request and WAL staging, estimated allocator metadata, local WAL bytes and checkpoint frontiers. Runtime queue counters give an independent request view. Shared-domain counters track live and peak retained payloads, append buffers and physical segment bytes. The configured global budget covers the data-structure reservations described in the admission contract. A reservation can exceed bytes currently touched, while RSS includes stacks, loaded code, C allocations and pages the allocator retains. OS page-cache bytes are outside reported process RSS unless the process maps or reads them into its own address space. [Admission contract](GLOBAL_MEMORY_BUDGET.md)

The difference between allocated and in-use allocator bytes estimates the allocator's retained capacity. It cannot map every resident page to a specific RelayDB owner. The child harness also retains the bounded time-series and latency samples for reporting. Use all of these series together when checking for growth or a leak. [Runtime captures](../benchmarks/phase8-3-native/)

The classified build exposes `Database::native_memory_breakdown`. Cache, allocator, snapshots, commit preparation, COW and WAL staging, shared-domain buffers, overflow and decoded values, requests, replies, readers, voice and subscriber allowances draw from the same global bound. Each class records current and peak reserved bytes. A reservation can transfer between classes while keeping the same aggregate charge. Examples include prepared bytes moving into WAL staging and decoded bytes moving to a reply. Samples can observe a transfer in progress, and adding class peaks does not give process peak memory. The component-profile capture uses its own source and binary fingerprint. [Component-profile source](../benchmarks/phase8-3-native/component-profile-source.json)

## Cache-size screen

Each one-minute pair changes the native clean-cache limit from 4,096 to 1,024 pages per shard and the dirty limit from 1,024 to 256 pages. All four arms recorded zero refusals.

| Layout and offered load | Cache pages clean / dirty | Peak RSS | Peak reserved | Read p99 | Write p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| Four independent shards, 800/s | 4,096 / 1,024 | 93.19 MiB | 91.95 MiB | 4.06 ms | 83.89 ms |
| Four independent shards, 800/s | 1,024 / 256 | 40.20 MiB | 30.22 MiB | 5.24 ms | 75.50 ms |
| Eight global shards, 1,300/s | 4,096 / 1,024 | 171.92 MiB | 186.33 MiB | 4.72 ms | 113.25 ms |
| Eight global shards, 1,300/s | 1,024 / 256 | 73.91 MiB | 60.47 MiB | 2.62 ms | 92.27 ms |

The smaller-cache arms reduced observed peak RSS by about 57%. At drain in the eight-shard pair, live allocator bytes decreased from 129.06 to 41.38 MiB. Allocator zone capacity was 200 and 92 MiB respectively, and stayed at those levels after explicit checkpoint. These observations show the contribution of configured cache sizes and allocator retention. The working-set and context sample series remain load-dependent. [Classified component capture](../benchmarks/phase8-3-native/component-profile.jsonl)

## Twenty-minute growth and checkpoint behavior

Eight global shards with the smaller cache and 1 ms dwell completed 312,000 writes at 1,300 offered requests/s. Median sampled RSS rose from about 111 MiB in the first quarter to 213 MiB in the last quarter. Process peak was 269.41 MiB and admission peaked at 185.69 MiB against the 1 GiB bound. The allocator's per-page high-water reservation grew from 1.71 to 125.93 MiB. This reservation describes accounted capacity rather than bytes physically resident.

During the explicit checkpoint after drain, physical retained WAL fell from 137.04 MB to 4.21 MB and allocator in-use bytes fell from 67.33 MB to 63.24 MB. Aggregate allocator zone capacity stayed at 1.74 GB, including address space beyond what was resident. The live allocation and allocator capacity measurements diverge. The retained WAL stayed below its configured cap, while RSS and the page-ID high-water reservation grew over the observed workload. The data establish growth in this fixture, with page allocation and allocator retention as contributors. They leave a long-run RSS plateau and finer attribution open. [Twenty-minute time series](../benchmarks/phase8-3-native/long-soak.jsonl)

The fixture overwrites the same seeded document IDs and caps its event history at 4,096 events per partition. Each measured write uses a distinct idempotency key. The 312,000 receipts accounted for 26.6 MiB of encoded keys and values. The page-ID high-water mark grew by approximately 2.04 million IDs, with 231 free and zero retired pages recorded after the final checkpoint. At the 4 KiB page size, the high-water increase corresponds to about 7.8 GiB of page address space. The allocator was charging about 6.5 additional page IDs per acknowledged write across the five-, ten-, and twenty-minute captures. The live receipt bytes explain only a small fraction of this growth. Matching retries still require the original durable receipt after restart. [Measured captures](../benchmarks/phase8-3-native/report.md) · [Idempotency contract](../TRANSACTIONS.md)

The ten-minute four-shard soak used the standard cache configuration. Independent native peak RSS was 612.59 MiB, the two-shard groups peaked at 109.88 MiB, and global peaked at 679.22 MiB. The two SQLite arms peaked at 16.66 and 17.75 MiB. In the independent arm, median sampled RSS rose from 89.9 MiB in the first quarter to 430.2 MiB in the last. Its allocator reported 82.1 MiB in use at drain and 72.3 MiB after checkpoint, with 1,956 MiB of aggregate zone capacity in both observations. Grouped and global configuration rankings changed between the five-minute and ten-minute windows. A peak from one trial is insufficient to assign the RSS difference to the durability topology alone. [Matched ten-minute time series](../benchmarks/phase8-3-native/soak.jsonl)

## Classified admission

`Database::native_memory_breakdown` reports current and peak reserved bytes by class when a native budget is configured. All classes draw from one admission ceiling. The original aggregate API remains available. Terminal diagnostics reconcile the class sum with the total once work is quiescent. Live samples read separate atomics, and an ownership handoff can briefly change a class sum. Each class peak covers its own interval, so summing peaks does not describe the maximum simultaneous reservation.

| Group | Reservation owner and lifetime |
| --- | --- |
| Pager, dirty pages and snapshots | Configured clean and dirty capacity, allocator bookkeeping and pinned root generations. The per-shard live counts show populated slots and pinned or retired page IDs. |
| Requests, preparation and worker queues | Runtime-owned payload capacity, idempotency fingerprint serialization, queue envelopes and worker control state. The preparation estimate also covers document, receipt and outbox construction. |
| Transaction pages, WAL staging and shared WAL | The copy-on-write estimate reserves space before allocating pages. Part of that existing reservation moves to WAL staging after preparation. A separate reservation covers the physical domain buffer and sealed-segment tracking. |
| Materialization, decode, response and events | Native point and range value materialization, document decoding, event replay scratch, and decoded response ownership through worker handoff. Charges move with the same allocation at handoff. |
| Ephemeral values and subscriptions | Retained broadcast payloads and subscriber slot allowances. |
| Voice sessions, media and work | Fence entries, per-session gates, retained media frames, and bounded voice or memory storage work. |
| Indexes, graph, vectors and recovery | Existing build and query staging estimates, restore buffers and recovery scan buffers. |

The classified sample is taken before reading individual shard diagnostics. The classification groups conservative admission charges and overlaps in meaning with the live counters. Checkpoint scratch is measured separately in the shard observations and has support in the existing dirty-cache and allocator reservations. OS cache, allocator-retained memory and process RSS use their own measurements.

The separate `component-profile` suite captures four 60-second windows. Four independent shards run at 800 offered requests/s and eight global-WAL shards run at 1,300, each with 4,096/1,024 and 1,024/256 clean/dirty page slots. The recorded binary includes the additional counters. [Classified source archive](../benchmarks/phase8-3-native/component-profile-source.patch.gz)

## Reclaiming empty B+tree branches

Retaining every emptied branch left the tree with live pointers to pages whose outbox history had already expired. Deletion now detaches an empty leaf, propagates an empty branch upward and collapses a unary root. Earlier snapshots keep their original paths. Once the oldest active snapshot advances, the pager can reuse retired IDs and drop their obsolete dirty images. Checkpoint recovery keeps the complete WAL redo through the applicable frontier. Rolling-retention and interrupted-checkpoint tests verify reuse, snapshot visibility and recovery in the existing file format. [Native recovery tests](../../crates/relay-storage-native/tests/power_model.rs)

The deletion change applies to branches emptied by subsequent operations. Restoring a logical backup rebuilds the tree and compacts empty branches already present in an older root. Durable idempotency receipts still grow with distinct request keys and can grow the disk footprint. Cache limits and process RSS measure different things. [Catalog backup and restore](BACKUP_RESTORE.md)

At four shards, the original five-minute global-WAL run grew its allocator high-water reservation from 0.86 to 31.73 MiB. The follow-up grew it from 0.86 to 2.38 MiB. Peak RSS fell from 101.36 to 53.47 MiB in those two runs and from 679.22 to 66.53 MiB across the original and follow-up ten-minute runs. Cache limits, checkpoint configuration and ambient host activity differ. [Four-shard follow-up](../benchmarks/phase8-3-native/followup/report.md)

In the twenty-minute four-shard follow-up with 1 ms dwell, application reservations stayed between 38.84 and 47.05 MiB after 75 seconds and ended at 39.30 MiB. The underlying page-ID slope after warm-up was about 0.05 IDs per transaction, compared with about 6.52 in the original eight-shard soak. The quarter-median process RSS values were 44.03, 49.73, 63.52 and 55.66 MiB. The live allocator dropped 8.02 MiB across the explicit checkpoint while its arena capacity held at 156 MiB. The benchmark child also retained more than 2 MiB of serialized-equivalent time-series observations as heap objects. The dwell recheck streams those observations outside the child. [Time series](../benchmarks/phase8-3-native/followup/sustained.jsonl) · [Recheck method](../benchmarks/phase8-3-native/followup/README.md)

The streamed 5 ms dwell repeat peaked at 409.67 MiB RSS while tracked allocation reservations stayed below 48 MiB. At the external RSS peak, the nearby allocator sample reported about 28 MiB of live bytes and 692 MiB of mapped allocator capacity. RSS receded after the flare while allocator capacity remained high. Streaming removed retained observation objects and the source of this variance therefore remained within the child or its operating-system accounting. The traces support allocator residency and churn as contributors. They cannot assign the flare to a single allocation class. [Streamed time series](../benchmarks/phase8-3-native/followup/long-repeat.jsonl) · [Apple allocator reclaim model](https://github.com/apple-oss-distributions/libmalloc/blob/main/doc/xzone_malloc.md)

Transaction staging now moves a uniquely owned page image directly into the commit group. Each shard can recycle up to 32 page images under its global native allocation budget. Reuse requires exclusive ownership, and read snapshots can keep their original immutable images. The harness records the page-reuse count and macOS physical footprint alongside process RSS to separate charged memory from resident pages. [Native reuse implementation](../../crates/relay-storage-native/src/pager.rs) · [Apple memory profiling](https://developer.apple.com/videos/play/wwdc2022/10106/)

The 20-minute reuse repeat recorded 13,038,622 page reuses. RSS quarter medians were 42.2, 47.1, 47.4 and 48.2 MiB. Whole-process peak RSS was 68.4 MiB, sampled physical footprint peaked at 56.3 MiB, and native reservations peaked at 47.9 MiB. The tracked working set stayed within the configured memory budget. This run started at 14.64 one-minute host load and missed the write-latency target. [Reuse repeat time series](../benchmarks/phase8-3-native/followup/steady-repeat.jsonl)

The same build and settings in a lower-load-start repeat reused 12,991,208 images. RSS quarter medians were 42.9, 43.2, 48.9 and 51.7 MiB. Whole-process peak RSS was 66.25 MiB, sampled physical footprint peaked at 58.3 MiB and tracked native reservations peaked at 47.7 MiB. These two windows show a smaller, bounded observed working set and leave variance across workloads, platforms and longer durations to qualify. [Lower-load-start time series](../benchmarks/phase8-3-native/followup/settled-repeat.jsonl)

## Phase 8.4 corrected compact WAL and outbox

The three corrected 20-minute runs peaked at 50.5–53.1 MiB RSS, 46.5–49.0 MiB sampled physical footprint and 46.1–46.6 MiB native reservations. First-to-last RSS quarter medians moved from 44.2 to 46.2 MiB, 45.1 to 43.4 MiB and 38.9 to 45.0 MiB. Sampled malloc live bytes peaked at 33.83–34.23 MiB, and each run reached 88 MiB of malloc-zone capacity. All reported a median of two outstanding writes per second in each quarter and approximately 128 MiB peak retained WAL. [Corrected time series](../benchmarks/phase8-4-native/qualification.jsonl) · [Population and memory measurements](../benchmarks/phase8-5-native/memory-qualification.jsonl)

The runs acknowledged 312,000, 312,000 and 311,999 transactions with unique idempotency keys and encoded about 26.57 MiB of receipt records each. The fixture overwrites 32,768 seeded document keys and has a 4,096-event cap on each of 32 partitions. The outbox policy therefore permits at most 131,072 live events across the fixture. Receipt counts are inferred from the acknowledgement ledger and distinct write keys. Page-ID high-water and file size account for durable data growth alongside the separately sampled runtime working set. [Fixture and long-soak summary tool](../benchmarks/phase8-5-native/memory.py) · [WAL budget correction](WAL_DELTA_DESIGN.md)

### Continuous two-hour soak

The duration-corrected harness ran one continuous 7,200-second workload on four shards at 1,300 offered operations/s using compact WAL, packed events and fixed 1 ms grouping. The timed RSS samples stayed near 45 MiB after the first quarter. Sampled physical footprint and live allocator bytes increased, with zone capacity at a 96 MiB median from the second quarter onward. Process quarters use an approximate alignment between the parent and child clocks. Allocator retained capacity is computed as allocated bytes minus live bytes for each in-process sample. [Raw soak capture](../benchmarks/phase8-4-native/soak-duration-corrected.jsonl) · [Derived memory evidence](../benchmarks/phase8-5-native/memory-soak.jsonl) · [Executable fingerprint](../benchmarks/phase8-5-native/phase84-soak-binary.txt)

| Half-hour quarter median | Q1 | Q2 | Q3 | Q4 |
| --- | ---: | ---: | ---: | ---: |
| Sampled RSS, MiB | 41.61 | 44.63 | 44.95 | 44.80 |
| Sampled physical footprint, MiB | 42.02 | 43.58 | 44.33 | 45.58 |
| Live allocator bytes, MiB | 31.39 | 34.42 | 35.85 | 37.06 |
| Allocator zone capacity, MiB | 84.00 | 96.00 | 96.00 | 96.00 |
| Estimated allocator retained capacity, MiB | 53.28 | 60.93 | 60.15 | 58.94 |
| Native reservations, MiB | 39.65 | 40.96 | 42.44 | 43.84 |
| Outstanding reads / writes at a second boundary | 0 / 2 | 0 / 2 | 0 / 2 | 0 / 2 |

The 3,499 approximately in-window RSS samples peaked at 51.48 MiB, sampled physical footprint peaked at 52.45 MiB, and native reservations peaked at 50.51 MiB. The whole-child `wait4` RSS peak was 71.52 MiB. It covers setup, work, drain and reporting, and the counter provides no timestamp. The child keeps per-worker completion counts by second and assembles result data around drain. These process measurements include harness memory. Across the explicit checkpoint after drain, live allocator bytes fell from 41.11 to 28.05 MiB while zone capacity remained 116 MiB. [Memory sample scopes and checkpoint boundaries](../benchmarks/phase8-5-native/memory-soak.jsonl)

The soak acknowledged 1,871,905 requests with distinct idempotency keys and encoded 160.45 MiB of receipt keys and values. The summed page-ID high-water mark rose from 14,044 to 109,279. At 64 bytes per page ID, the 95,235 additional IDs account for exactly the 6,095,040-byte increase in native reservations between window start and drain. The run recorded 51.82 million image reuses, 35.66 million payload reuses and 26.82 million retired dirty images. Retired pages and active snapshots were zero at the sampled instants. Aggregate database file lengths grew from 66.30 to 526.47 MiB by close. The acknowledgement ledger infers the receipt count. The outbox policy still caps the fixture at 131,072 events and the capture has no live event-row census. [Durable-state measurements and page reuse](../benchmarks/phase8-5-native/memory-soak.jsonl) · [Allocator reservation implementation](../../crates/relay-storage-native/src/pager.rs)

Retained WAL peaked at 128.00 MiB and fell from 99.70 MiB at drain to 35.71 MiB after the explicit checkpoint. The last workload second ended with zero reads and two writes outstanding. Both writes completed in drain and every admitted request had a terminal outcome. The sampled resident working set remained near its late-quarter level and the observed increase in tracked reservations was accounted for by page IDs. The soak met both latency thresholds, at 2.75 ms read p99 and 99.281% of successful writes below 50 ms. It still missed full qualification with 260 read and 95 write refusals. [Soak latency and acceptance counts](../benchmarks/phase8-4-native/soak-duration-corrected.jsonl)

### Phase 8.5 read-queue comparison

In the 20-minute same-executable comparison, the 32-slot read control peaked at 52.73 MiB whole-child RSS, 46.66 MiB sampled workload RSS and 46.96 MiB native reservations. The three 64-slot read runs recorded 51.45–54.80 MiB, 45.97–49.42 MiB and 45.65–46.39 MiB respectively. Sampled physical footprint peaked at 42.16 MiB for the control and 41.69–42.55 MiB for the candidates. All four quarter medians had zero outstanding reads and two outstanding writes in every run, and every admitted request reached a terminal outcome. The 64-slot results cover 20-minute windows with the write queue held at 32 slots. The continuous two-hour soak above used 32 read slots and reached a 71.52 MiB whole-child RSS peak and a 51.48 MiB sampled workload RSS peak. [Read-queue memory comparisons](../benchmarks/phase8-5-native/memory-read-queue.jsonl) · [Two-hour memory evidence](../benchmarks/phase8-5-native/memory-soak.jsonl)

## Phase 8.6 two-hour 64-slot qualification

Four half-hour median RSS measurements on the frozen executable were 42.27, 43.55, 43.06 and 43.52 MiB. The sampled measurement-window peak was 49.97 MiB. The lifetime peak was 81.62 MiB. Live allocator medians were 31.77, 35.10, 36.49 and 37.64 MiB. Physical footprint and native reservations have separate counters. The run accumulated 1,853,439 distinct acknowledged retry receipts and ended with 93.90 MiB of retained WAL. This run met the bounded working-set objective while missing latency and admission. [Full accounting](../benchmarks/phase8-6-native/soak-memory.jsonl) · [Qualification](../PHASE8_6.md)
