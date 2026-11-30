# Page manager

Writers allocate and seal immutable page images. Reads pin an image through
an Arc. Eviction releases the cache's reference and active traversals retain
theirs. Transaction paths are copied, and page images participate in WAL redo.
The freelist chain persists reusable page IDs at checkpoint. A retirement
sequence is compared against the oldest active snapshot before reuse.

Aborting a transaction discards only its own unpublished allocations.
Publication and snapshot release hold the same registry lock while reclaiming.
Overflow chains, generation-bearing child pointers and page-size comparisons
at 8, 16 and 32 KiB are open.
