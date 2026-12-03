# Phase 16 structured query controls

The release example executes identical full aggregates against a 1,024-record fixture. Each record carries two copies of its group field, while the owner declares an index for only one copy. Each request selects one group with eight matching rows. The two modes alternate order. The first ten paired samples are warmup. The Native fixture uses global durability and SQLite uses its default profile. These are embedded request timings on a shared workstation. [Example source](../../../crates/relay-core/examples/phase16_document_query.rs) · [Structured query contracts](../../STRUCTURED_QUERIES.md)

## Measured matched control

The integrated release example completed all 640 requests, including warmup. Each control and indexed pair agreed on every aggregate value. The table covers 150 timed requests in each arm after warmup. [Measured executable SHA-256](measure/candidate.sha256) · [SQLite samples](measure/sqlite.jsonl) · [Native samples](measure/native.jsonl) · [Summary](measure/summary.json)

| Backend | Selected path | p50 / p95 / p99 | Inspected documents | Document read batches | Decoded JSON bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite | Primary documents | 1,161.29 / 1,467.29 / 1,865.21 µs | 1,024 | 1 | 859,050 |
| SQLite | Field index | 148.75 / 244.38 / 264.88 µs | 8 | 1 | 6,710–6,713 |
| Native | Primary documents | 2,442.96 / 3,354.75 / 5,278.04 µs | 1,024 | 65 | 859,050 |
| Native | Field index | 51.96 / 103.17 / 121.67 µs | 8 | 8 | 6,710–6,713 |

Each indexed request discovered eight postings. The SQLite path hydrated them with one bounded prepared batch query. Native hydrated them with eight checked point reads from the pinned snapshot. Whole-process peak RSS, including setup, was 10.16 MiB SQLite and 9.53 MiB Native. Host samples recorded zero compilers and unchanged swap-outs and page-outs. Sixteen swap-ins were observed during the Native process. Both child block I/O counters were zero. These timings describe this selective embedded fixture. Allocation counts, physical I/O attribution and dedicated-host comparability remain open. [Process and host ledger](measure/processes.jsonl)

## Verification

The focused SQLite and Native integration suite passed eight cases, including index selection, exact numeric residuals, index candidate exhaustion, primary-ID continuation, scoped authorization and complete one-snapshot aggregation over more than 1,024 records. The Native-only command passed four of those applicable cases. The four SQLite cursor tests verify a bounded expression index seek, an old reader snapshot after a concurrent update, safe fallback from an incompatible schema declaration and the existing primary-key baseline. [Dual tests](document-query-parity-final.log) · [Native-only tests](native-only.log) · [SQLite cursor tests](sqlite-plan-snapshot-final.log) · [Strict core Clippy](clippy-core-final.log) · [TypeScript check](typescript.log)

Both loopback commands returned complete aggregate values to the authorized reader and denied the prohibited collection. The same tests retain the previous page aggregate wire assertions. [Authenticated SQLite and Native HTTP tests](http-authorization.log)

The first integration build exposed test assertions comparing a JSON number to an integer. The first SQLite cursor test expected a noncovering seek string, while SQLite selected a covering seek. The final tests compare exact integer values and accept the measured covering access. The first strict Clippy run also captured a queue payload size warning before the shared storage admission change was corrected. [Initial integration build](document-query-initial.log) · [Initial SQLite cursor output](sqlite-plan-snapshot.log) · [Initial Clippy output](clippy-core.log)

## Reproduce

```sh
cargo test --locked --offline --jobs 2 --target-dir target/phase16-query-check \
  -p relay-core --features native-multimodel,native-shared-wal --test document_query -- --test-threads=1
cargo test --locked --offline --jobs 2 --target-dir target/phase16-query-check \
  -p relay-core --features native-multimodel,native-shared-wal --lib structured_documents -- --test-threads=1
cargo test --locked --offline --jobs 2 --target-dir target/phase16-query-check \
  -p relay-core --no-default-features --features native-multimodel,native-shared-wal \
  --test document_query -- --test-threads=1
cargo clippy --locked --offline --jobs 2 --target-dir target/phase16-query-check \
  -p relay-core --all-features --all-targets -- -D warnings
cargo build --locked --offline --jobs 2 --release --target-dir target/phase16-iteration2-dual \
  -p relay-core --features native-multimodel,native-shared-wal --example phase16_document_query
binary=target/phase16-iteration2-dual/release/examples/phase16_document_query
"$binary" native > native.jsonl
"$binary" sqlite > sqlite.jsonl
```

Run the timed backends serially while other compilers and timed workloads are idle.
