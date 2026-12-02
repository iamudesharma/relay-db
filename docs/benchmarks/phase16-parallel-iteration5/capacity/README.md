# PostgreSQL-backed application control

The isolated fixture uses the archived arrival driver, the same 32 tenant coordinates, 32,768 seeded documents, 80% point reads and 20% idempotent 32-document updates. A fixed per-tenant policy admits up to 500/s. The PostgreSQL application uses synthetic scoped bearer grants and a small loopback Python HTTP adapter. Its single database transaction commits the document revisions, durable receipt and 32 outbox records together. PostgreSQL checks that `fsync`, `synchronous_commit` and `full_page_writes` are enabled. The probe reopens PostgreSQL and reconciles its documents, receipts and events.

The app and PostgreSQL share four pinned CPU cores in a local Docker guest with separate 3 and 5 GiB limits. They connect through a disposable private Unix socket volume. The companion generator and SQLite runs use the same CPU affinity and an 8 GiB cgroup. The SQLite companion uses the archived Iteration 4 Linux fixture binary to avoid attributing this control to unrelated Phase 16 feature code. Client presentation, connection pooling, PostgreSQL storage layout and credential lifecycle differ. These are matched logical operations on separate application paths in a local diagnostic.

The first bootstrap attempts exposed the image's default socket requirement. Those errors are retained. The corrected one-second HTTP smoke returned all 128 offers and recovered 26 receipts and 832 events after restart. [Smoke output](smoke-final/postgres.json) · [Reopened counts](smoke-final/postgres-reopened.tsv)

## Observed 4,800 requests/s screen

Each arm offered 96,000 requests over 20 seconds on the same local four-CPU guest affinity. Queue capacity was 256, with 64 client workers and the archived 20 ms scheduling threshold. The generator-only control completed the full schedule. Both HTTP arms filled the driver queue and missed scheduled arrivals. These are unsuccessful capacity screens even though the fixture processes exited successfully.

| Arm | In-window / offered | Drain successes | Scheduling misses | Client queue drops | Server refusals | Read / write p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Generator only | 96,000 / 96,000 | 0 | 0 | 0 | — | 2.79 / 2.93 simulated |
| PostgreSQL-backed HTTP | 87,740 / 96,000 | 155 | 509 | 7,596 | 0 | 161.04 / 184.56 |
| Archived RelayDB SQLite HTTP | 93,387 / 96,000 | 22 | 1,857 | 661 | 73 overloaded | 86.13 / 168.71 |

PostgreSQL acknowledged 17,558 write batches including drain and recovered all 17,558 receipts, 561,856 events and 32,768 documents after restart. The app and SQLite server sampled peak RSS of 37.41 and 26.62 MiB respectively. PostgreSQL's separate cgroup peaked at 1.20 GiB and counted 1.80 GB of block writes across seed and workload, with zero memory-limit hits or CPU throttled periods. SQLite's separate writer histograms and final reservation samples are in its capture. The PostgreSQL database cgroup peak includes page cache and has a different measurement scope from app RSS.

Driver queue p99 rose from 0.27 ms in the generator control to 143.28 ms for PostgreSQL and 74.37 ms for SQLite. Concurrent application and storage work changed the generator environment. This single run leaves the cause of individual host scheduling stalls and maximum sustainable capacity unresolved. Dedicated matched SQLite, Native and PostgreSQL qualification, direct SQL comparison and production transport remain open. [Reconciliation](reconciliation.json) · [Generator raw](matched/generator.csv.gz) · [PostgreSQL raw](matched/postgres.csv.gz) · [SQLite raw](matched/sqlite.csv.gz) · [PostgreSQL recovery](matched/postgres-reopened.tsv) · [PostgreSQL cgroup](matched/postgres-cgroup.log)

## Reproduction

```sh
out=$(mktemp -d)
bash scripts/phase16/run_postgres_capacity.sh "$out" \
  target/phase16-iteration4-linux/release/examples/phase16_capacity measure
```

The run uses local cached AArch64 Linux images. Image fingerprints, per-offer timestamps, separately classified generator and queue outcomes, persistence accounting, the PostgreSQL cgroup sample and the archived executable digest remain attached to the captures. Previous capacity failures retain their own workload and host boundaries. [Iteration 4 Linux diagnostics](../../phase16-parallel-iteration4/capacity/README.md)
