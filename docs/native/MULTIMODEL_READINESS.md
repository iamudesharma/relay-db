# Multi-model storage readiness

The native format supports byte-ordered composite keys, bounded prefix scans,
atomic updates to related keys, and snapshot-consistent reads. Outgoing
and incoming adjacency records can be written in one transaction. Fixed-size
Float32 embeddings can be stored as overflow values. No graph query engine,
vector index, or full-text implementation is included.

The storage-level probe verifies outgoing and incoming adjacency on a
4,096-edge node and reads back materialized 6,144-byte values. Cursor and
metadata-filter ergonomics, high-degree temporal updates, and batched
vector prefetch remain open.

On the M1, the 4,096-edge outgoing scan completed in 0.24 ms. The probe
verified 256 incoming prefixes and performed 4,096 individual retrievals
of stored 6,144-byte values, with 3.29 µs p95. This is a small, warm storage
fixture. [Raw optimized results](../benchmarks/phase8-1-native/optimized-m1.jsonl).

Phase 8.2 adds feature-gated transactional secondary primitives under the
existing prepared group view. These primitives do not yet implement a
property graph API, filtered nearest-neighbor retrieval, or multi-model
authorization in the runtime.
