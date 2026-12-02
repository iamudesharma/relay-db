# Disk admission, tenant purge and memory recall

## Correctness controls

The disk-floor test reopens a prepared root with an intentionally unreachable
floor. New growth returns `STORAGE_FULL`. A matching durable receipt still
returns the original result, and a different payload with the same identity
still conflicts. The test checks that the refused write emitted no records or
events, that a refused backup left no archive, and that a fresh write with the
original identity succeeds after restart with available headroom. The derived
file test checks that a refused replacement leaves the previous artifact intact.
[Regression source](../../../../crates/relay-core/tests/storage_headroom.rs)

The purge regression forces an unlink failure after marking the tenant for
delisting. It verifies revocation immediately, restarts to resume live cleanup,
checks the unrelated tenant and a staged file, and verifies the archive
retention boundary. On Unix a reader holding an open file keeps its pinned
inode, while any new authorization for the purged tenant is denied.
[Purge test](../../../../crates/relay-core/tests/phase12_persistent_memory.rs)

These controls exercise proactive refusal, interrupted cleanup and restart.
Physical filesystem exhaustion across independent volumes, emergency capacity
and sustained maintenance interference remain deployment qualification items.
The integrated suites supersede an earlier focused run whose assertion expected
SQLite to report `INDEX` for a covering seek. The failed capture remains here.
[Integrated verification](../verification/) · [Earlier focused capture](final-focused-tests.log)

## Reproduce the memory control

Run one backend at a time on the archived E5 manifest with no active builds.
Keep the SQLite WAL/FULL and Native global-WAL profiles and the 250, 1,000
and 2,000 ms query budgets. The runner includes the 10,000-record intermediate
arm, 100,000-record arm, known first-after-reopen probes, warm independent
queries, source filtering, version changes, and forget after reopen. The OS
cache is retained during the first-after-reopen checks. The capture reports
logical file bytes and storage operations alongside end-to-end time and recall.

```sh
backend=sqlite
out=docs/benchmarks/phase16-parallel-iteration2/stabilization/memory-e5
python3 scripts/phase15_3/run_memory_quality.py "$out" "e5-100k-$backend" \
  target/phase16-iteration2-dual/release/examples/phase15_memory_scale \
  "$backend" target/phase15-3-memory-vector/esci-holdout/fixture.json \
  --rows 100000 --repeats 1
python3 scripts/phase15_3/summarize_memory_quality.py \
  "$out/e5-100k-$backend.jsonl" "$out/summary-$backend.json"
```

Repeat with `backend=native`. The archived executable and controls remain
available for comparison. [Previous E5 evidence](../../phase15-3-stabilization/memory-vector-integration/README.md)

## 100,000-record E5 results

Each warm arm uses 48 holdout queries. Recall measures overlap with the exact
Float32 top ten. Both runs completed, and every approximate response disclosed
incompleteness. The six first-after-reopen queries on each engine all recovered
the exact top ten with the OS cache retained. Both runs verified scope, retained
history and forgetting after reopen.

| Engine | 250 ms Recall@10, p95 | 1,000 ms Recall@10, p95 | 2,000 ms Recall@10, p95 | First after reopen range | Process peak RSS |
| --- | --- | --- | --- | --- | --- |
| SQLite WAL/FULL | 0.9896, 218.90 ms | 0.9896, 213.47 ms | 0.9896, 215.12 ms | 165.21–209.53 ms | 41.84 MiB |
| Native global WAL | 0.9688, 188.78 ms | 0.9896, 187.04 ms | 0.9896, 186.89 ms | 160.32–179.34 ms | 53.88 MiB |

Both passed the local 0.95 Recall@10 objective at 250 ms. The archived shorter
budget results were 0.9083 and 0.9479 for SQLite and 0.8646 for Native. At 250 ms,
all 48 SQLite queries and 47 Native queries finished the disk scan. One Native
query checked 30.6 MB before the scan deadline, switched to coordinate postings
and achieved zero exact overlap. At 1,000 ms all 48 queries per engine reached
full authorized candidate recall. Final context limits reduced the returned
overlap to 0.9896. [SQLite raw and summary](memory-e5/summary-sqlite.json) ·
[Native raw and summary](memory-e5/summary-native.json)

At 1,000 ms, p95 logical candidate file traffic was 44,728,756 bytes on each
engine. SQLite and Native respectively measured p95 checksum time of 134.29 and
131.71 ms, logical read time of 13.30 and 18.82 ms, combined decode, score and
heap time of 22.97 and 22.63 ms, and authoritative hydration time of 54.54 and
20.35 ms. Each p95 is calculated independently. The p95 hydration batch count
was four for 56 keys. The SQL batches and Native logical point reads have
different engine costs. Checksum time was the largest measured scan stage. All
frame checks remain in the query. SQLite's 1,000 ms p95 was higher than the
archived 206.45 ms. Native improved from 204.94 ms. The changed engine paths,
application-level instrumentation and shared-host conditions limit attribution
of tail differences to one code change. [Per-query diagnostics](memory-e5/)

The process ledger records 7,384 additional host swap-outs during SQLite and
22,616 during Native, with zero compilers at the measured boundaries. Process
RSS includes fixture ingestion. Logical bytes and whole-process counters leave
physical device reads unmeasured. These runs leave the sub-100 ms objective
and sustained concurrent HTTP qualification open. [Host and process ledger](memory-e5/processes.jsonl)
