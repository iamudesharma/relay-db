# Headroom, purge, and competing index probes

Iteration 2 already exercised opt-in write admission, durable receipt replay at
the floor, derived-file replacement refusal and interrupted tenant purge on both
engines. The new backup inventory test checks the actual `catalog.native-wal`
file name and verifies that dropping a filesystem-growth estimate releases the
reservation. IVF sidecar publication now propagates actual storage-full errors
before considering a full rebuild. The purge regression reopens with the disk
floor set above available capacity, checks authorization and derived cleanup,
then reopens with ordinary headroom to verify the partition and archive
boundaries. [Prior cases](../../phase16-parallel-iteration2/stabilization/README.md) ·
[Targeted test logs](../verification/)

Filesystem estimates are process-local. Deployment multi-volume exhaustion,
full-device recovery and long-duration isolation require their own tests. The
older Linux tmpfs failure record remains the control for actual exhausted SQLite
storage. [Historical exhaustion evidence](../../../PHASE6.md)

The competing-index correctness test creates a broad declaration and a
selective declaration on the same collection. With `scan_limit=4`, the broad
first interval fills its five-posting allowance. The second yields two postings.
Both engines choose the second interval from the same read snapshot, inspect
seven total index postings, hydrate two documents and return a complete sum of
29. Existing page-local and full-collection aggregate tests remain separate.
[Planner contract](../../../PHASE16_QUERY_ENGINE.md)

The `competing` control alternates otherwise identical full aggregate requests
using a broad declared index. Both requests match eight of 1,024 records. The
selective declaration exists only for the candidate arm. The timed release
example emits 150 warm observations per path and engine, plus ten warmups per
path. Compare candidate counts, decoded bytes, complete values and elapsed time.

```sh
cargo build --locked --offline --release --target-dir target/phase16-iteration3-dual \
  -p relay-core --features native-multimodel,native-shared-wal,derived-vector-hw-sha \
  --example phase16_document_query
target/phase16-iteration3-dual/release/examples/phase16_document_query sqlite competing
target/phase16-iteration3-dual/release/examples/phase16_document_query native competing
```

All 320 requests per engine, including warmups, returned complete identical
aggregates in matched pairs. Selecting the competing interval inspected 1,032
postings instead of 1,024 and hydrated eight records instead of 1,024. Decoded
JSON fell from 873,386 to 6,822–6,825 bytes per query.

| Engine | Broad declared path p95 | Competing path p95 | Broad path p99 | Competing path p99 |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 5.033 ms | 1.127 ms | 8.158 ms | 2.212 ms |
| Native global WAL | 2.460 ms | 0.271 ms | 2.567 ms | 0.322 ms |

[Raw SQLite](query-sqlite.jsonl) · [Raw Native](query-native.jsonl) · [Summary](query-summary.json)

## Short-budget persistent memory repeat

The opt-in checksum candidate repeats the archived 100,000-record embedded E5
fixture, using the existing 250, 1,000 and 2,000 ms budgets. Quality counts
deadline failures against the 48 offered warm queries. End-to-end percentiles
describe returned responses. Reopen checks retain the OS cache and verify
exact-neighbor overlap and scoped history after restart.

```sh
backend=sqlite
out=docs/benchmarks/phase16-parallel-iteration3/foundations/memory-e5
RELAYDB_VECTOR_PORTABLE_SHA=0 python3 scripts/phase15_3/run_memory_quality.py \
  "$out" "e5-100k-accelerated-$backend" \
  target/phase16-iteration3-dual/release/examples/phase15_memory_scale "$backend" \
  target/phase15-3-memory-vector/esci-holdout/fixture.json --rows 100000 --repeats 1
python3 scripts/phase15_3/summarize_memory_quality.py \
  "$out/e5-100k-accelerated-$backend.jsonl" "$out/summary-$backend.json"
```

Run the Native arm serially with `backend=native`.

| Engine | Warm results at 250 ms | Recall@10 per offer | Query p95 on returned responses | Integrity p95 | Whole-process peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 47/48 | 0.9688 | 77.18 ms | 21.56 ms | 40.53 MiB |
| Native global WAL | 48/48 | 0.9896 | 73.61 ms | 21.55 ms | 71.34 MiB |

Both cleared 0.95 Recall@10 even when the single SQLite deadline counted as
zero recall. All approximate responses disclosed incompleteness. The prior
portable 250 ms p95 was 218.90 ms on SQLite and 188.78 ms on Native. All six
first-after-reopen probes per backend achieved 1.000 exact-neighbor overlap,
with maxima of 405.95 and 159.10 ms respectively across the three budgets.
Both verified scope, retained history, and forgetting after reopen.

Peak RSS includes ingestion. Native peaked above the preceding 53.88 MiB
sample, and the cause of the peak difference is unverified. Native 250 ms p99
was 224.90 ms. The local run leaves deadline reliability under sustained
concurrency open. Host swap-outs stayed unchanged in these arms.
[Budget and first-query results](memory-e5/comparison.json) · [Process ledger](memory-e5/processes.jsonl)
