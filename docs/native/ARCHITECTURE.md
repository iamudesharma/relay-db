# Native architecture

One experimental kernel instance owns one data file, one WAL file and one
committer. Readers share a pager and take immutable snapshots. The
committer validates predicates, constructs copy-on-write paths, emits page
and commit frames, synchronizes the WAL and publishes the durable root.
The RelayDB adapter translates scoped application records to byte keys.

- [Decisions](ARCHITECTURE_DECISIONS.md)
- [File format](STORAGE_FORMAT.md), [I/O](IO.md), [page manager](PAGE_MANAGER.md), [buffer pool](BUFFER_POOL.md)
- [WAL](WAL.md), [group commit](GROUP_COMMIT.md), [ordered index](BTREE.md)
- [Transactions](TRANSACTIONS.md), [snapshots](SNAPSHOTS.md), [sharding](SHARDING.md)
- [Checkpoints](CHECKPOINTS.md), [recovery](RECOVERY.md), [fault model](FAULT_MODEL.md)
- [Benchmarks](BENCHMARKS.md), [limitations](KNOWN_LIMITATIONS.md), [promotion gates](PRODUCTION_READINESS.md)
