# Phase 8.3 · Shared durability and native kernel acceleration

SQLite is the production backend. The experimental native runtime can choose one WAL per physical shard, configurable durability groups or one global WAL. Each physical shard still owns its ordered transactions, data file and snapshots. [Durability groups](native/DURABILITY_GROUPS.md)

## Latency and allocation follow-up

Shared WAL has an opt-in checkpoint mode that moves the two ordered file barriers off the shard committer. The committer can acknowledge new writes through the durable WAL while the barriers run, within the dirty-cache and WAL limits. Reclamation advances only to the exact durable checkpoint frontier. B+tree deletion now releases empty branches, and the pager evicts retired dirty images once snapshots release them. [Checkpoint scheduling](native/CHECKPOINT_SCHEDULING.md) · [Memory profiling](native/RUNTIME_MEMORY_PROFILE.md)

The four-shard candidate uses 64 MiB shared segments, a 48 MiB soft checkpoint threshold before staggering, 1 ms WAL dwell, and 1,024 clean and dirty pages per shard. In the five-minute follow-up it reached **41.94 ms write p99** and 8,319.7 written rows/s with zero write refusals, expiries or worker errors. Three writes finished during drain. It recorded 17 read refusals and 3.28 ms read p99. Peak RSS was 53.47 MiB and the allocator's high-water reservation grew from 0.86 to 2.38 MiB. The original four-shard, five-minute global run reached 369.10 ms write p99, peaked at 101.36 MiB RSS and grew that reservation from 0.86 to 31.73 MiB. The workloads match, with different cache limits and ambient host load across the two captures. [Follow-up report](benchmarks/phase8-3-native/followup/report.md) · [Verification](benchmarks/phase8-3-native/followup/verification/README.md)

The ten-minute candidate delivered 8,319.8 written rows/s. Of 155,998 successful writes, 154,492 completed below 50 ms, placing write p99 below the target. The p99 histogram bucket ends at 50.33 ms. The run refused two writes and 86 reads, with zero expiries or worker errors. Median RSS was 40.7 MiB in the first quarter and 48.2 MiB in the last. [Sustained time series](benchmarks/phase8-3-native/followup/sustained.jsonl)

At twenty minutes the same configuration reached 8,319.9 rows/s and 54.53 ms write p99 with zero write refusals, expiries or worker errors. It recorded five read refusals. Of 312,000 successful writes, 3,914 took at least 50 ms, while two of 196,116 physical commit syncs exceeded 50 ms. Peak RSS was 91.39 MiB and the native application reservation peaked at 48.13 MiB. The prior twenty-minute eight-shard run peaked at 269.41 MiB RSS and 185.69 MiB of application reservations. [Sustained time series](benchmarks/phase8-3-native/followup/sustained.jsonl) · [Original twenty-minute run](benchmarks/phase8-3-native/long-soak.jsonl)

The five-minute controls reached 13.63 ms write p99 for production SQLite, 109.05 ms for SQLite with device flushing and 603.98 ms for independent native WALs. Both SQLite arms accepted all writes. The independent native arm refused 383 writes. Hardware, inputs and application behavior match the five-minute candidate window, while each arm ran at a different time under ambient load. [Control captures](benchmarks/phase8-3-native/followup/controls.jsonl)

A configured 5 ms collection window reduced physical commit barriers from 196,116 to 115,636 across twenty minutes. Its higher queue and service tails brought write p99 to 109.05 ms, with 154 write refusals. The process peaked at 409.67 MiB RSS while tracked reservations remained below 48 MiB. The next implementation ends the collection wait as soon as two shard submissions can share a barrier, prepares the next segment header in advance, and reuses exclusive page images under the same global budget. [5 ms repeat](benchmarks/phase8-3-native/followup/long-repeat.jsonl) · [Page-reuse and barrier screens](benchmarks/phase8-3-native/followup/reuse-screen.jsonl)

The updated 20-minute global WAL run recorded 13.0 million page-image reuses and reached 68.4 MiB peak RSS, with final three quarter medians of 47.1, 47.4 and 48.2 MiB. The same run reached 218.10 ms write p99, completed 8,296.9 rows/s in-window, and refused 861 writes and 47 reads. Its one-minute host load was 14.64 at startup and 6.02 at completion. The measured queue p99 was 159.38 ms, and five of 200,170 physical commit syncs exceeded 50 ms. [Reuse repeat](benchmarks/phase8-3-native/followup/steady-repeat.jsonl)

The delivered build's 1 ms dwell recheck reached **44.04 ms write p99** over five minutes at 1,300 offered requests/s on four shards. It delivered 8,319.7 written rows/s with zero refusals, expiries or worker errors, and read p99 was 3.15 ms. Peak process RSS was 53.9 MiB. This arm started at 3.83 one-minute host load. [Five-minute repeat](benchmarks/phase8-3-native/followup/reuse-qualification-1000.jsonl)

The lower-load-start 20-minute repeat used the same binary and 1 ms configuration. It reached **209.72 ms write p99** with 1,136 write refusals and 29 read refusals, at 8,289.6 written rows/s. Host load was 4.97 at startup and 4.20 at completion. The shared coordinator spent 1,038.41 seconds in physical commit syncs, about 86.5% of the window. Two of its 197,572 commit syncs exceeded 50 ms, while write queue p99 reached 150.99 ms. The repeat leaves the 20-minute write target open even at the lower startup load. Peak RSS was 66.25 MiB, physical footprint peaked at 58.3 MiB and native reservations peaked at 47.7 MiB. [Lower-load-start repeat](benchmarks/phase8-3-native/followup/settled-repeat.jsonl)

## Original Phase 8.3 evaluation

| Milestone | Implementation and evidence |
| --- | --- |
| A · Contracts and baseline | Replayed five pairs on the Phase 8.2 release fingerprint. The macOS probe observed the actual Rust and bundled SQLite synchronization dispatch for production, device-flush and relaxed diagnostic settings. [Durability contracts](native/DURABILITY_CONTRACTS.md) |
| B · Grouped WAL | The embedded runtime connects authenticated requests to the existing native committer and explicit shared domains. The persisted assignment and shard identity checks precede recovery. [Shared WAL architecture](native/SHARED_WAL_ARCHITECTURE.md) |
| C · Segments and checkpoint scheduling | Checksummed segments and durable metadata bound retained bytes. Covered segments are reclaimed at shard frontiers. The opt-in scheduler writes bounded idle slices, staggers thresholds and backpressures at hard limits. [Segments](native/WAL_SEGMENTS.md) · [Checkpoint scheduling](native/CHECKPOINT_SCHEDULING.md) |
| D · Global WAL evaluation | The harness measures committed transactions and represented shards per successful physical barrier. It captures bounded group delay from opportunistic admission through 2 ms and reports group queueing, append, synchronization and publication. [Runtime captures](benchmarks/phase8-3-native/report.md) |
| E · Memory and I/O | The WAL serializer stages frames in one contiguous buffer. The shared handoff moves the staged allocation. Benchmarks record logical bytes, physical VFS write bytes, page types, allocator retention and process RSS. [WAL amplification](native/WAL_AMPLIFICATION.md) · [Memory profiling](native/RUNTIME_MEMORY_PROFILE.md) |
| F · Qualification | The harness uses equivalent authenticated workloads, separate SQLite barrier settings, open-loop rate and shard sweeps, checkpoint stress and voice/model interference. Physical interruption and cross-platform qualification remain open. [Benchmarks](native/BENCHMARKS.md) · [Production readiness](native/PRODUCTION_READINESS.md) |

## Same-host Phase 8.2 replay

The unchanged Phase 8.2 executable ran five 20-second pairs at 1,300 offered requests/s on four physical shards. Native reached a median 8,308.8 written rows/s, 5.24 ms read p99 and 226.49 ms write p99. SQLite reached 8,320 rows/s, 2.36 ms read p99 and 9.44 ms write p99. Both recorded zero write refusals across these five windows. This is the local control for Phase 8.3. The earlier 906 ms native median came from a different host load and is retained as historical evidence. [Replay measurements](benchmarks/phase8-3-native/phase82-qualification-replay.jsonl) · [Original Phase 8.2 evidence](PHASE8_2.md)

## One-minute runtime comparison

Two four-shard trials at 1,300 requests/s reversed execution order. The table shows the two observed outcomes for each arm. Startup host load ranged from 4.4 to 22.0, and some first-trial windows overlapped verification builds. Native global WAL improved write p99 relative to independent WALs in both trials, with zero write refusals. It reached 1.66–1.89 logical transactions per commit barrier. Its best write p99 was 134.22 ms, above the 50 ms target. [Raw paired results](benchmarks/phase8-3-native/headline.jsonl)

| Profile | Written rows/s | Write refusals across both | Read p99 | Write p99 |
| --- | ---: | ---: | ---: | ---: |
| SQLite production | 8,318.4–8,320.0 | 0 | 1.97–10.49 ms | 9.96–19.92 ms |
| SQLite device barrier | 8,317.3–8,317.9 | 0 | 6.82–18.87 ms | 104.86–201.33 ms |
| Native independent | 8,304.0–8,308.8 | 11 | 8.13–14.16 ms | 335.54–419.43 ms |
| Native two-shard groups | 7,947.7–8,311.5 | 611 | 4.46–9.96 ms | 318.77–1,040.19 ms |
| Native global | 8,310.9–8,314.7 | 0 | 3.93–16.25 ms | 134.22–335.54 ms |

The eight-shard dwell screen ran 32 five-second cases at 160 and 1,300 offered requests/s. At 1,300, global WAL with 25 µs of allowed dwell averaged 4.13 transactions or 3.01 shard submissions per successful barrier, with no refusals and 285.21 ms write p99. The 1 ms setting measured 88.08 ms write p99 and 2.75 ms read p99, with 1.54 transactions per barrier. The screen produced the four-transaction grouping hypothesis and a lower-latency soak candidate. [Dwell measurements](benchmarks/phase8-3-native/dwell.jsonl)

## Five-minute qualification

All five profiles ran for 300 seconds at four shards and 1,300 offered requests/s. All recorded zero scheduler expiries and worker errors. Global WAL completed 77,955 transactions through 48,519 physical commit barriers, about 1.61 transactions per barrier. It reduced total measured native physical syncs per transaction from 0.750 to 0.691 and write p99 by 42.1% relative to independent native WALs. Global outstanding writes had a median of three in both the first and last quarters. Host load at arm boundaries ranged from 4.4 to 10.1. [Raw qualification](benchmarks/phase8-3-native/qualification.jsonl) · [Control pairs and backlog detail](benchmarks/phase8-3-native/report.md)

| Profile | Written rows/s | Refused reads/writes | Read p99 | Write p99 |
| --- | ---: | ---: | ---: | ---: |
| SQLite production | 8,319.9 | 43 / 0 | 6.82 ms | 13.63 ms |
| SQLite device barrier | 8,306.8 | 0 / 115 | 8.13 ms | 125.83 ms |
| Native independent | 8,279.6 | 53 / 372 | 6.82 ms | 637.53 ms |
| Native two-shard groups | 8,274.3 | 8 / 408 | 8.13 ms | 486.54 ms |
| Native global | 8,314.9 | 2 / 45 | 4.19 ms | 369.10 ms |

Global WAL has an architectural benefit over independent native WAL in this trial. It missed the 50 ms write-p99 target and the device-barrier performance advantage. Peak RSS was 101.36 MiB for global, 155.98 MiB for independent and 388.11 MiB for two-shard groups. The layout-specific working sets and long samples govern the memory comparison. [Memory investigation](native/RUNTIME_MEMORY_PROFILE.md)

## Ten-minute sustained comparison

The four-shard, 1,300 requests/s soak used the standard cache sizes. Global WAL delivered 8,308.8 written rows/s, 207 write refusals, 3.15 ms read p99 and 243.27 ms write p99. Independent WAL delivered 8,298.7 rows/s, 393 write refusals and 285.21 ms write p99. Two-shard groups delivered 8,281.8 rows/s with 705 write refusals and 469.76 ms write p99. SQLite's device-barrier control delivered 8,302.9 rows/s with 313 write refusals and 335.54 ms write p99. Global write p99 was 27.5% lower than that control in this run. Production SQLite delivered 8,320 rows/s with zero refusals, 2.88 ms read p99 and 12.06 ms write p99. [Ten-minute captures](benchmarks/phase8-3-native/soak.jsonl)

The 20-minute soak used eight global shards, 1 ms dwell and 1,024 clean plus 256 dirty cache pages per shard. It completed 8,319.95 written rows/s with zero refusals, expiries or worker errors and two writes finishing during drain. Read p99 was 2.75 ms and write p99 was 121.63 ms. Its 312,000 logical write transactions shared 179,925 commit barriers. Retained WAL peaked at 176.36 MB against the 512 MiB limit, and the median of three outstanding writes held from the first to last quarter. Peak process RSS was 269.41 MiB, and RSS rose across the window. The write target and a stable memory plateau remain open. [Twenty-minute capture](benchmarks/phase8-3-native/long-soak.jsonl)

## Four-shard offered-rate sweep

The 40 one-minute windows cover 160 to 2,500 offered requests/s. Native independent and two-shard groups recorded zero loss through 1,300 requests/s and began refusing writes at 1,600. Global WAL recorded zero loss at 2,000 requests/s, processed 12,793.1 written rows/s inside the window and drained another 13 writes. Read p99 was 2.23 ms, and write p99 was 159.38 ms. At 2,500 requests/s, global WAL completed 15,666.1 rows/s with 554 write refusals and 369.10 ms write p99. Production SQLite reached 16,000 rows/s at that point with zero loss and a 7.08 ms write p99. None of the native observations in the main sweep met both latency targets at zero loss. [Rate sweep and capacity chart](benchmarks/phase8-3-native/report.md#four-shard-capacity) · [Raw rate captures](benchmarks/phase8-3-native/rates.jsonl)

Twelve refinement windows tested native at 1,100, 1,200, 1,400 and 1,800 requests/s. All three layouts recorded zero loss through 1,400. At 1,800, independent, two-shard groups and global refused 713, 2,676 and 58 writes respectively. Global reached 301.99 ms write p99 in that window, so its zero-loss result at 2,000 is a single observation. [Refinement outcomes](benchmarks/phase8-3-native/report.md#native-rate-refinement)

## Updated roadmap

| Phase | Scope | Status |
| --- | --- | --- |
| 8.0 | Persistent native WAL, B+tree and snapshots | Experimental kernel implemented |
| 8.1 | Indexed reads, overflow and storage footprint | Implemented |
| 8.2 | Runtime group commit, indexes, voice, memory and backups | Implemented. Performance gates missed. |
| 8.3 | Shared durability, checkpoint scheduling and runtime memory | Implemented experimentally. Production gates remain open. |
| 9 | Native temporal knowledge graph and customer preferences | Experimental foundation available |
| 10 | Exact vector and text search, HNSW, BM25 and quantization | Exact vector foundation available |
| 11 | Unified graph, vector, text and structured retrieval | Planned |
| 12 | Personalized voice-agent context and evidence | Planned |
| 13 | Expanded Python, Flutter, Rust and TypeScript bindings | Planned |
