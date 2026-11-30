# Fault model

The test VFS can fail writes or syncs and model a torn data write. Tests
also kill a process and exercise a physically short WAL tail and complete
frame corruption. The deterministic volatile/durable model separately
drops unsynchronized bytes on crash and tests both outcomes of a failed
WAL barrier. The acknowledged transaction survives both outcomes, and
each ambiguous batch is present in full or absent in full. A separate
matrix injects failure, with and without persistence, at the data-file,
freelist, metadata and WAL-reset synchronization barriers.

The portable strict contract assumes a successfully synchronized file
survives and sequential writes can end in a short prefix. Models do not
qualify arbitrary sector reordering, misdirected I/O, silent device loss,
directory metadata persistence or physical power interruption. Add seeded
sector-level schedules and a checkpoint crash matrix before promotion.

[Local verification and fault outcomes](../benchmarks/phase8-native/verification-m1.json).
