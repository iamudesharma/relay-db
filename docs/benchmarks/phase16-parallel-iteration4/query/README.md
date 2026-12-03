# Composite document query control

Each embedded arm seeds 100,000 documents. A grouped aggregate applies the same text equality and numeric range through indexed and unindexed copies of a field. The primary-key interval contains 8,192 documents and both paths must return the same 16 matching records' aggregates. The driver alternates path order. Each backend ran 36 pairs, including six excluded warmups.

| Backend | Scan p95 | Composite p95 | Authoritative hydration | Decoded bytes | Whole-process peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 8.81 ms | 0.287 ms | 8,192 to 16 | 2,079,658 to 4,064 | 11.67 MiB |
| Native global WAL | 16.19 ms | 0.093 ms | 8,192 to 16 | 2,079,658 to 4,064 | 32.33 MiB |

The scan ceiling prevented a broad statistics request from counting all 100,000 rows. It reported an incomplete sample of 8,192 and a null authoritative row count. The embedded timings cover the typed query path and exclude setup. Process RSS covers seeding, index construction and the measured phase. Million-document qualification, persistent statistics and concurrent index cost remain open. [Raw arms and summary](summary.json)

```sh
base=target/phase16-iteration4-dual
cargo build --locked --offline --release --target-dir "$base" -p relay-core \
  --features native-multimodel,native-shared-wal,durable-workflows,advanced-document-query,derived-vector-hw-sha \
  --example phase16_advanced_query
/usr/bin/time -l "$base/release/examples/phase16_advanced_query" native 100000
/usr/bin/time -l "$base/release/examples/phase16_advanced_query" sqlite 100000
```
