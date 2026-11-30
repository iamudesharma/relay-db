# B+tree optimization

The tree retains 4 KiB slotted pages and bytewise ordering. Same-size inline
updates write into the current transaction-local cell. Insertions encode
directly into a free slot. Removal compacts the data area with one move and
adjusts offsets. Leaf splits balance encoded bytes, and the optimized build
fills the old leaf on right-edge sequential appends. Internal splits retain
the existing separator layout.

Format v2 adds overflow references. The reader accepts format v1 inline
files and publishes v2 metadata at checkpoint. No automatic downgrade is
provided. The measured fixture is sequential insertion with sampled reads.
Random inserts, alternate page sizes, prefix compression, fan-out and
occupancy diagnostics remain separate benchmarks.
