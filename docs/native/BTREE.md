# Ordered B+tree

Keys compare lexicographically as unsigned bytes. Use big-endian integers
for unsigned numeric keys that need byte-order sorting. Range starts are
inclusive and ends exclusive. Prefix scans derive an exclusive successor,
including empty and all-255 prefixes, and keep the same snapshot throughout.
A caller can resume via a bounded range with an appropriate key bound.
The implementation uses slotted leaves and internal separators. Split paths
are copy-on-write. Deletions retire replaced pages. Overflow chains,
underfull-page coalescing and prefix compression are open.
