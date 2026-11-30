# Phase 8 · RelayDB native storage

RelayDB's existing experimental Rust kernel is the starting point. The
production runtime continues to select SQLite. The native storage adapter
remains feature-gated and is used directly for the supported document and
outbox surface.

Read the [architecture decision](native/ARCHITECTURE_DECISIONS.md),
[transaction contract](native/TRANSACTIONS.md) and
[Phase 7.2 baseline manifest](benchmarks/phase8-native/phase72-baseline.json).
The Phase 7.2 four-shard SQLite fixture sustained 8,320 written rows/s
and 1,040 read QPS at 1,300 offered requests/s, with 14.70 ms write p99
and zero refused writes. The historical capture does not identify its exact
working-tree revision. Its JSONL files are preserved and hashed in the manifest.

| Milestone | Current evidence |
| --- | --- |
| N0 | Phase 7.2 baseline catalogued. Architecture retained after reviewing the alternatives and existing measurements. |
| N1 | Positioned I/O retries short transfers and interrupts. File-based opens lock the data file. The deterministic VFS test distinguishes volatile and durable contents. |
| N2 | Persistent, separately recoverable commit records share a measured WAL barrier. Recovery distinguishes complete corruption from a physically short final record. |
| N3 | Persistent 4 KiB ordered tree and bounded page cache tested. Overflow values, controlled page-size evaluation and a globally bounded memory policy are open. |
| N4 | Stable pinned snapshots and conflict validation tested. Failed, unpublished allocations no longer release snapshot-retired pages. Snapshot lifetime policy is open. |
| N5 | Checkpoint and WAL reset paths hardened. Verified backup and restore, bounded background work and long soaks are open. |
| N6 | Feature-gated document, durable event and idempotency adapter exists. Full runtime routing, general secondary-index parity and voice support are open. |
| N7 | Matched raw three-engine runs at 100,000 records, a native-only million-row probe, group and sync measurements, and six short shard counts. A workload-equivalent runtime comparison is open. |
| N8–N9 | Advanced research and production promotion remain gated. |

[Architecture and module map](native/ARCHITECTURE.md) ·
[Benchmarks and reproduction](native/BENCHMARKS.md) ·
[Release gates](native/PRODUCTION_READINESS.md) ·
[Implementation checklist](../TODO.md).
