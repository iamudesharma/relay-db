# Native durable-write diagnostic

The authenticated HTTP example adds one- and four-shard controls, 1- and 32-record transactions, an opt-in 1 ms Native coordinator group window, an opt-in compact-WAL and prepared-envelope arm, and SQLite's strict macOS full-fsync control. The matching workload retains the original 32 tenants, 64 established HTTP connections, 80% reads, 20% writes, 256 client entries and 20 ms pre-dispatch lateness cutoff. No shipping storage defaults changed.

Each local window ran for five seconds. The 32-record arms offered 6,000 requests at 1,200/s. The single-record arms offered 2,000 at 400/s. Each backend arm reopened its root and verified one acknowledged transaction per tenant, the versioned affected rows, an unchanged event head and idempotent receipt replay. The generator measured serialization and dispatch without HTTP.

| Arm | In window | Drain | Misses | Refusals | Read p99, ms | Write p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Generator, 32 records | 6,000 | 0 | 0 | 0 | 2.16 | 3.02 |
| SQLite WAL/FULL, 32 records | 5,385 | 0 | 613 | 2 | 109.95 | 144.56 |
| Native, 32 records | 5,999 | 1 | 0 | 0 | 6.42 | 62.51 |
| Native, 32 records, 1 ms grouping | 5,998 | 2 | 0 | 0 | 4.00 | 44.31 |
| Native, compact and prepared | 5,914 | 2 | 84 | 0 | 5.37 | 98.16 |
| SQLite WAL/FULL with full-fsync, 32 records | 5,987 | 5 | 8 | 0 | 13.62 | 69.64 |
| Native, one record, one shard | 1,994 | 0 | 6 | 0 | 19.30 | 51.37 |
| SQLite, one record, one shard | 1,997 | 1 | 2 | 0 | 8.82 | 8.23 |
| Native, one record, four shards | 2,000 | 0 | 0 | 0 | 5.93 | 14.63 |
| SQLite, one record, four shards | 2,000 | 0 | 0 | 0 | 7.54 | 8.39 |
| Native, one record, four shards, 1 ms grouping | 2,000 | 0 | 0 | 0 | 6.09 | 15.49 |

Synchronization occupied 4.636 of 4.873 coordinator-busy seconds in the 32-record Native control. It issued 928 barriers for 1,200 transactions, compared with 791 in the earlier executable's historical window. The added group window kept 928 barriers and used 4.303 sync seconds. At 400/s it saved one of 400 barriers across four shards and increased write p99. Compact framing and preparation reduced appended WAL from 113.56 MB to 12.76 MB with 1,184 acknowledged transactions, 1,126 compact submissions and 0.208 preparation seconds. Its higher p99 and missed arrivals keep it an experiment. The captures separate writer preparation and publication, shared queue and grouping, framing, append, synchronization and checkpoint counters.

The host was shared, with elevated load and approximately 21 GiB of swap already allocated at preflight. Backend comparisons reflect single local windows with visible client scheduling failures. The traced timing cannot establish why those misses occurred. The macOS SQLite full-fsync arm is an explicit stronger-device-sync configuration control. Physical durability equivalence, the strict sustained Native acceptance and production promotion require independent qualification. The current Native capacity example and historical capacity executable are recorded separately. [Raw outcomes, counters and fingerprint](current-http/) · [Historical capacity control](../../phase16-iteration9-capacity/README.md)

```sh
cargo build --locked --offline --release -p relay-server --example phase16_capacity \
  --features benchmark-rate-policy,native-shared-wal,graph
mkdir -p /path/to/frozen-directory
cp target/release/examples/phase16_capacity /path/to/frozen-directory/phase16_capacity
bash scripts/phase16/run_native_durability_i10.sh /path/to/new-evidence \
  /path/to/frozen-directory/phase16_capacity
```
