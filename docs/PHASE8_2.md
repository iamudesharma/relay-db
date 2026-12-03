# Phase 8.2 · Native runtime, durability and multi-model evaluation

SQLite is the production default. Native runtime and storage experiments use the existing RelayDB scheduler, pager, transaction coordinator and catalog.

| Milestone | Implementation and evidence |
| --- | --- |
| A · Group commit | Independent request outcomes, tentative predecessors, idempotency and outbox records share a durable WAL barrier. A conflict based on tentative state waits for the same barrier. Subprocess tests lose the acknowledgement on each side of publication. [Group commit](native/RUNTIME_GROUP_COMMIT.md) |
| B · Runtime | The embedded adapter stages WAL-backed pages in a bounded dirty cache, coalesces data-file writes at flush and samples durability counters without blocking on a WAL sync. Matched open-loop measurements count refusals, drain completions, worker errors, CPU and RSS. Sampled individual reads join harness scheduling and worker dispatch to pager and materialization times. [Runtime latency](native/RUNTIME_LATENCY.md) · [Benchmarks](native/BENCHMARKS.md) |
| C · Storage parity | Declared unique/composite indexes, snapshot-pinned pagination, restartable index builds, scoped voice and memory, and shared admission run through authenticated embedded methods. SQLite differential and low-budget recovery tests cover supported semantics. [Indexes](native/SECONDARY_INDEXES.md) · [Memory](native/GLOBAL_MEMORY_BUDGET.md) · [Voice](native/VOICE_PARITY.md) |
| D · Shared durability | A feature-gated coordinator synchronizes actual shard transaction bytes in a physical log domain. Reclamation tracks per-shard frontiers, and publication failures recover independent logical commits. [Experiment and failure boundaries](native/SHARED_WAL_RESEARCH.md) |
| E · Operations | Catalog backup drains workers and records routing, shard identities, generations and sequences. Restore checks inventory and content, rotates cursors, and detects interrupted destinations. Overflow supports streaming reads and random replacements under a pinned snapshot. [Backup and restore](native/BACKUP_RESTORE.md) · [Overflow](native/OVERFLOW_STORAGE.md) |
| F · Multi-model | Feature-gated node, directed edge, bounded traversal and Float32 exact retrieval share the shard-local transaction with documents, secondary and adjacency indexes, receipts and events. [Contracts and measured workloads](native/MULTIMODEL_READINESS.md) |
| G · Evaluation | Qualification uses the original one-submitter fixture, concurrent workloads, fixed-concurrency shard comparisons and matched SQLite. Promotion requires separate approval and qualifying latency, durability, acceptance and operational evidence. [Production gates](native/PRODUCTION_READINESS.md) |

## Four-shard qualification

Five independent 20-second paired trials used 1,300 offered requests/s, four write submitters per shard, 80% reads and 32 documents per write. The table reports medians across trials for rates, latency and process RSS. Refusals and drain completions are totals across the five windows, which offered 26,000 writes per backend. Each engine had zero scheduler expiries and zero worker errors. [Paired raw measurements](benchmarks/phase8-2-native/final-qualification.jsonl)

| Backend | Written rows/s in window | Refused writes | Writes completed in drain | Read p99 | Write p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | 8,320.0 | 0 | 0 | 8.39 ms | 13.63 ms | 15.39 MiB |
| Native | 7,995.2 | 744 | 57 | 7.60 ms | 905.97 ms | 107.03 MiB |

Native missed the throughput, zero-refusal and latency gates. Its write p99 exceeded 234 ms in every trial. Both backends exceeded the 3 ms read target on this host. Across the five trials, native issued 17,527 measured file sync calls and SQLite issued 27,499. The production SQLite and native configurations request different macOS durability primitives. [Capacity, timing and device-barrier comparisons](benchmarks/phase8-2-native/REPORT.md)

In the 300-second comparison on the same executable, native wrote 8,260 rows/s in the window and SQLite wrote 8,317. Native refused 559 writes and drained five. SQLite refused 29 writes and 744 reads. Native read and write p99 were 4.06 and 738 ms. The SQLite values were 28.31 and 54.53 ms. Both runs recorded zero expiries and worker errors. The one-minute host load fell from 527.5 at capture start to 34.2 after SQLite and 8.4 after native, which limits attribution of the relative read result. [Five-minute comparison](benchmarks/phase8-2-native/final-audited-sustained.jsonl)

The exact legacy replay used one write submitter per shard and the original adaptive seed. Native delivered 6,946 rows/s, refused 736 writes and recorded 2.03 ms read p99 and 738 ms write p99. SQLite delivered 8,320 rows/s with zero refusals, 1.64 ms read p99 and 7.08 ms write p99. The single-submitter path formed one logical write per native barrier. The earlier Phase 8.1 result had 7,779 native rows/s on this workload under a different host load. [Exact replay](benchmarks/phase8-2-native/final-exact.jsonl) · [Earlier Phase 8.1 results](PHASE8_1.md)

The ten-minute four-shard runs at 800 offered requests/s sustained about 5,120 written rows/s per backend with zero refusals, expiries and worker errors. Native completed one final write during drain. Its median outstanding writes remained one in the first and last quarters of the window. Native reached 3.93 ms read p99, 142.61 ms write p99 and 419.72 MiB peak process RSS. SQLite reached 3.80 ms read p99, 12.58 ms write p99 and 15.31 MiB peak process RSS. [Ten-minute comparison](benchmarks/phase8-2-native/final-soak.jsonl)

The eight-shard native soak at 1,300 requests/s ran for ten minutes and reached 8,319.6 rows/s, zero refusals, seven writes during drain, 1.70 ms read p99 and 201 ms write p99. Its 640.56 MiB peak RSS and 60-second comparison quantify the tradeoff of adding shards. The rate curve, shared durability trials, process-memory measurements and five independent pairs support keeping SQLite as the production default. Physical power-loss and cross-platform qualification remain open. [Eight-shard measurements](benchmarks/phase8-2-native/final-best-shard.jsonl) · [Runtime report](benchmarks/phase8-2-native/REPORT.md) · [Production readiness](native/PRODUCTION_READINESS.md)

The native committer now preserves the order of prepared requests across priority and tenant limits. A checkpoint writes dirty tree pages and the replacement freelist before one page-file sync, then synchronizes both metadata copies before resetting the WAL. This removes one data-file sync when the freelist is nonempty. Sixteen foreground and recovery interruption cases verified the acknowledged state across the changed barriers. [Checkpoint protocol](native/CHECKPOINTS.md) · [Verification](benchmarks/phase8-2-native/verification/README.md)

## Recovery findings

A checkpoint used to omit retired page IDs still pinned by snapshots. The checkpoint now records them as recoverable on reopen and keeps them unavailable to the live allocator until readers release them. A separate failure occurred when a valid WAL outgrew the available recovery reservation. Recovery now validates the log in a streaming pass and replays committed page images by file offset. A database that acknowledged 64 replacements reopened at sequence 64 under the original 6 MiB budget. [Reproduction evidence](benchmarks/phase8-2-native/durability/memory-reopen.json)

A simulated interruption after writing the overflow images for a 64 KiB insert, before its commit record, advanced the allocator from page 3 to page 21. Recovery now advances the allocator only for committed images. The regression retained the original document and reopened with the next page ID still at 3. [Recovery regression](../crates/relay-storage-native/tests/recovery.rs)

Each simulator and interrupted-process test exercises its specified failure boundary. Hardware power loss, device firmware behavior and non-macOS platform qualification remain separate operational gates. [Fault model](native/FAULT_MODEL.md)
