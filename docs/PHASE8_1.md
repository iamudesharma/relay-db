# Phase 8.1 · Native pager, durability and runtime experiments

SQLite remains the production backend. Phase 8.1 extends the existing Rust
kernel and makes native document shards available through an explicit
embedded-runtime option. A native root carries a layout marker, so ordinary
SQLite startup cannot adopt it.

| Milestone | Implemented and exercised | Coverage still open |
| --- | --- | --- |
| A | Replayed the Phase 8 binary, profiled correlated point reads and ran fixed-rate native shard tests, including 60 and 300 seconds. | Controlled device-only misses, OS fault counters and an identical old-binary profiling harness. |
| B | Protected internal pages, bypassed scan-leaf admission and optimized slotted-page writes and checksums. | Alternative page sizes, cache-policy A/B under device pressure and page occupancy instrumentation. |
| C | Removed redundant page copies, retired pages superseded inside groups, added bounded optional dwell and measured all file syncs. | Stable p99 at the service target, foreground checkpoint work and complete per-mutation phase attribution. |
| D | Shared cache/admission budgets, snapshot backpressure, overflow pages and verified single-shard logical archives, and a full scan above 8 GiB of host RAM. | Complete RSS accounting, catalog-wide backup, repeated beyond-RAM mixes and platform qualification. |
| E | Isolated feature-gated shard-tagged log with shared synchronization and deterministic recovery tests. | Integration with production shard publication, checkpoint frontiers and reclamation. |
| F | Opt-in embedded documents, idempotency and replay. Matched document fixture and storage-level adjacency and vector records. | Native voice, SQL, general secondary-index parity, maintenance parity and promotion. |

## Results and contracts

- [Read profiling](native/READ_PATH_PROFILING.md) and [pager design](native/PAGER_OPTIMIZATION.md).
- [Tree layout](native/BTREE_OPTIMIZATION.md), [write amplification](native/WRITE_AMPLIFICATION.md), [group commit](native/GROUP_COMMIT.md) and [shared WAL](native/SHARED_WAL_RESEARCH.md).
- [Admission budgets](native/GLOBAL_MEMORY_BUDGET.md), [overflow](native/OVERFLOW_STORAGE.md) and [archives](native/BACKUP_RESTORE.md).
- [Runtime scope](native/RUNTIME_PARITY.md), [multi-model fixtures](native/MULTIMODEL_READINESS.md), [measurements](native/BENCHMARKS.md) and [promotion gates](native/PRODUCTION_READINESS.md).

[Workspace verification and feature-test counts](benchmarks/phase8-1-native/verification-m1.json).
