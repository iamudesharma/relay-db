# Phase 8.2 · Native runtime acceleration

Phase 8.2 connects the document scheduler to the existing native committer.
SQLite remains the production default.

| Milestone | Status |
| --- | --- |
| A. Runtime group commit | Implemented. Same-partition preparation, isolated failure, tentative receipt safety, independent WAL records and shared barriers have regression tests. |
| B. Runtime performance | The exact single-submitter fixture was repeated. The concurrent arm exposes actual grouping and saturation. Latency qualification is open. |
| C. Storage parity | Experimental typed secondary index records are available. Runtime index maintenance, full resource accounting and native voice are open. |
| D. Shared durability | The isolated shared log remains available. Integrated per-shard frontiers and retention are open. |
| E. Operational completeness | Existing single-shard archive remains supported. Catalog-wide backups and longer fault soaks are open. |
| F. Multi-model | Experimental native indexing is another storage primitive. Property graph and exact vector retrieval workloads remain future work. |
| G. Final qualification | Native promotion remains gated. |

[Roadmap](ROADMAP.md) · [Commit design](native/RUNTIME_GROUP_COMMIT.md) ·
[Runtime latency](native/RUNTIME_LATENCY.md) · [Index API](native/SECONDARY_INDEXES.md) ·
[Benchmark report](native/BENCHMARKS.md) · [TODO](../TODO.md)
