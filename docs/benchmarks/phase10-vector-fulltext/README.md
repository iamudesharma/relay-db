# Phase 10 evidence and reproduction

The measurements below ran on the local Apple Silicon developer machine. SQLite used its production storage profile. Native remained an explicit experimental choice. All earlier phase directories retain their original captures. No external comparison service is required to run RelayDB.

| Evidence | What was measured |
| --- | --- |
| [Graph and WAL diagnostics](hardening/README.md) | Two 60-second matched graph controls with structured overload reasons. Four alternating retention-pressure trials, per-member frontiers, checks after reopen and shared-WAL fault tests. |
| [Vector engine and external controls](vector/README.md) | Exact/HNSW matrix, 10K/100K/1M capacity decisions, mutation and snapshot recovery, 384–3072 dimensions, disk-streamed exact reference, pgvector, Qdrant, Faiss, quantization and accumulation order. |
| [Committed vector scale](vector/durable-10k/README.md) · [Final HTTP scale](vector/http-scale/README.md) | 10,000 real vectors per backend with committed batches, recall, selective filters, source-backed queries, bounded rebuild and verification. The HTTP control exercises the final CLI and retains the old transport timeout. |
| [Lexical evaluation](../../fulltext/BENCHMARKS.md) | All 300 published SciFact queries, positional BM25, FTS5 and Tantivy controls, ranking metrics, memory and both trial orders. |
| [ESCI shopping](shopping/README.md) | 64 independently judged requests, 1,314 product vectors, two candidate pools, five retrieval profiles and real authenticated HTTP on both backends. |
| [Customer memory](customer/README.md) | 32 frozen authored scenarios over 20 products. Nine methods, three repetitions and per-result evidence across two servers. |
| [Mixed database load](mixed/README.md) | Concurrent document/graph/vector writes, exact/HNSW/BM25 reads, fenced conversation context, event replay, background builds and checkpoints. Captures distinguish refused operations and missed arrivals. |
| [Runtime fingerprints](runtime/README.md) | Source archives, CLI and Rust WebSocket client identities, build flags and reproduction commands. |
| [Verification](verification/README.md) | Formatter, Clippy, workspace and standalone tests, release builds and the cross-language network fixture. |

The algorithm-only executables, integrated benchmark executable and network CLI have distinct source inventories. The per-experiment manifests identify the bytes measured. Timed binaries stay fixed for each recorded series. Seed data, scoring methods, acceptance criteria and limitations are documented alongside each capture. Failed builds, budget refusals and earlier unsuccessful trials remain identifiable in their original locations. [Phase report](../../PHASE10_VECTOR_FULLTEXT.md)
