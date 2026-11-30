# Write amplification

An absent delete now leaves the original root and allocates no B+tree pages.
A regression test verifies no increase in data-file bytes written. The
transaction still has its own durable WAL commit record. Repeated changes
within a transaction reuse its already mutable pages. A page superseded by
a later entry in a commit group retires at that entry's sequence.
Each logical entry still keeps complete independent redo records.

Sealed page images are shared with the group overlay and page cache through
Arc. WAL framing appends a checksum over the page ID and borrowed bytes
without one temporary page-sized payload per frame. Storage footprint
counts live filesystem lengths, while VFS data and WAL write counts measure
transfers across commits and checkpoints. Neither is device NAND traffic.
Write counters include successful operations only.
