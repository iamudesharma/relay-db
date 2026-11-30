# Buffer pool

The pager keeps a bounded FIFO cache of checksummed immutable pages.
Configuration counts pages per physical shard, with a floor of 16 entries.
A snapshot holds a root and registry entry. It does not clone the cache or
the tree. Dirty tentative pages belong to the committer and are outside the
resident cache budget while staged. The operating-system page cache is
separate.

The current budget bounds resident cache entries. It does not bound all
allocator metadata, retired versions, recovery memory or total RSS.
Global shared accounting, hit and miss instrumentation, and controlled
working-set and beyond-RAM tests remain open.
