# Pager optimization

Reserve one quarter of the configured FIFO page slots for internal nodes.
Use the remaining slots for other entries. Update residency on page-ID reuse
and remove the old entry if its page kind changes. Range scans consult both
segments but admit only internal-page misses, leaving ordinary leaf-cache
capacity available to point reads. Snapshot pinning and reclamation retain
the existing immutable-page semantics.

Each instrumented lookup distinguishes the time awaiting the cache mutex
from lookup, positioned file reads and page verification. The separate
VFS totals count successful I/O across reads, writes, WAL and checkpoint
syncs. Fixed-size segments can leave unused reserved slots in shallow
trees. CLOCK and adaptive segmentation were left as alternatives.
