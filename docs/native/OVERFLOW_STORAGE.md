# Overflow storage

Format v2 stores values above 1 KiB in linked, checksummed 4 KiB pages. The
leaf keeps the key, logical value length and head page ID. Ordinary values
remain inline. The kernel accepts values up to 64 KiB, covering the existing
32 KiB RelayDB document limit and a 6,144-byte embedding. Reads validate
chunk size and the final link before returning an owned value.

The owning transaction logs overflow images alongside tree changes. Updates
and deletes retire the old chain under the snapshot rule. Repeated writes
within one transaction discard chains that never reached a published root.
Tests cover large replace/read/delete, held snapshots, range materialization
and reopen. Allocation granularity, fragment reuse and crash-boundary
coverage of larger overflow workloads are open.

Phase 8.2 can elide data-file writes of intermediate versions retired
within a group. Their full page images remain in the WAL for recovery of
a complete prefix after an ambiguous barrier. Large-value mixed-pressure
and randomized beyond-RAM measurements remain open.
