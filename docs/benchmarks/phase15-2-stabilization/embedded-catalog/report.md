# Matched embedded catalog measurements

The same locked dual-backend example ran Native then SQLite on the same Apple Silicon developer host after release builds and correctness probes completed. Both roots used four shards, 32 seeded tenants, identical authorized operations, 32 additional tenants provisioned by four concurrent writers, and the existing backend durability settings. SQLite selected WAL/FULL. Native used an independent catalog WAL and global data-shard WAL. [Process ledger](processes.log) · [Configuration and raw measurements](native.jsonl) · [SQLite raw measurements](sqlite.jsonl)

| Operation | Samples per backend | SQLite p95 (ms) | Native p95 (ms) |
| --- | ---: | ---: | ---: |
| Cached authentication | 512 | 0.001 | 0.004 |
| Uncached authentication | 32 | 0.071 | 0.129 |
| Route and grant lookup | 32 | 0.078 | 0.085 |
| Tenant provisioning | 32 | 0.298 | 6.472 |
| Credential rotation | 32 | 0.583 | 13.277 |
| Subscriber checkpoint | 32 | 0.176 | 8.341 |
| Concurrent provisioning | 32 | 3.398 | 36.099 |
| Document write in isolation | 64 | 0.227 | 7.997 |
| Document write during catalog mutations | 64 | 1.156 | 10.136 |

Single observations for fresh startup, clean reopen, coordinated backup and archive restore were 22.46, 6.00, 59.55 and 44.60 ms for SQLite and 124.78, 54.13, 57.37 and 470.19 ms for Native. These elapsed times include the data shards. Reopen verified the stored named checkpoint, and archive restore verified the acknowledged document and credential. The concurrent writer sample identifies a local workload effect. Attribution to device synchronization or host scheduling requires separately controlled runs. [SQLite statistics](sqlite-summary.json) · [Native statistics](native-summary.json)

Peak whole-child RSS was 9.05 MiB on SQLite and 7.16 MiB on Native. Before backup, the SQLite catalog and WAL occupied 148 KiB and 3.94 MiB respectively, plus its 32 KiB SHM file. The Native catalog and WAL occupied 236 KiB and 0.86 MiB. These are observed file sizes after a finite run. Native persisted metadata more slowly across provisioning, rotation and checkpoint operations in this fixture. [File and process counters](native-summary.json) · [SQLite control](sqlite-summary.json)
