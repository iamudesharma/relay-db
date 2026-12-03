# Covering projection control

The embedded fixture seeds 8,192 documents, declares the same logical one-field text index on both engines, and varies the requested selection on the same scoped interval. The projection arms compare the first eight ordered IDs and check their projected category. Count arms compare all 16 matching keys. The hydrated controls still use the declared access path. Index construction and reads are timed independently. The same document's category alternates in the write control before and after declaring the index. Live byte inventory includes the whole database root after close.

```sh
target=target/phase16-iteration5-dual
cargo build --locked --offline --release --jobs 2 --target-dir "$target" \
  -p relay-core --features native-shared-wal,advanced-document-query --example phase16_covering_projection
"$target/release/examples/phase16_covering_projection" native
"$target/release/examples/phase16_covering_projection" sqlite
```

The focused suite independently checks a two-field covering proof, pagination, null and missing projection, transactional changes, deletion, restart, join scope, snapshot consistency and RelayQL-to-typed equivalence. The tested join uses the right primary index and does not create an additional index structure. [Focused test output](../verification/query-and-mixed.log) · [Typed-query contract](../../../STRUCTURED_QUERIES.md)

## Observed results

Each read arm has 60 timed samples after six warmups. Percentiles use nearest rank. Both engines examined the same 16 index entries in each arm. Returning eight full records decoded 6,448 bytes and counting through document validation decoded 12,896 bytes. Both covered paths decoded zero documents and issued zero document batches.

| Engine | Read | Hydrated p95 / p99 (µs) | Covered p95 / p99 (µs) |
| --- | --- | ---: | ---: |
| SQLite | Eight ordered rows | 118.83 / 150.08 | 70.92 / 97.04 |
| SQLite | Exact count | 141.42 / 168.42 | 50.21 / 69.21 |
| Native | Eight ordered rows | 49.83 / 84.00 | 27.79 / 51.17 |
| Native | Exact count | 76.92 / 89.83 | 24.04 / 35.75 |

| Engine | Index build and close (ms) | Whole live root before / after (bytes) | Write p95 without / with index (ms) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 18.48 | 13,631,616 / 9,867,264 | 0.231 / 0.261 | 10.86 |
| Native | 2,750.17 | 28,667,084 / 20,054,740 | 6.840 / 5.210 | 25.06 |

The same declared index serves both controls, so the covering path adds no separate index structure. Whole-root bytes include changing WAL and checkpoint state and do not establish the isolated index size. The write p95 compares two successive 30-sample phases. It leaves the incremental write cost unresolved on Native. These are local cached reads of an equality index with small bounded result sets. [Summary](summary.json) · [SQLite raw](sqlite.jsonl) · [Native raw](native.jsonl)
