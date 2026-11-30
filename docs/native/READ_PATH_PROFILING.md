# Native read-path profiling

`Engine::get_profiled` returns the ordinary owned value and a request-local
profile. It records snapshot acquisition, cache lock wait, cache lookup,
pages visited, internal cache hits, exact file-read bytes and time,
validation and decode, key search, value materialization and total latency.
The ordinary get path does not take these stage timestamps. Overflow reads
nest their chunk I/O within value materialization.

Readers follow the snapshot root and immutable page IDs in the data file.
There is no read-side WAL frame search. The writer uses its private group
overlay to evaluate predicates against earlier tentative transactions.
SQLite instead keeps a derived WAL-index to locate WAL frames by page and
reader position. [SQLite WAL-index](https://sqlite.org/walformat.html).

Five 100,000-point repetitions at an 8 MiB page budget distinguished
resident lookups from calls to positioned file I/O. On the initial profiling
build, hot-64 p95 was 0.79–1.88 µs and uniform p95 was 14.9–24.6 µs. Internal
hit rates exceeded 99.9%. Aggregate uniform page validation and decode
consumed 1.18–1.44 seconds per trial, compared with 0.11–0.21 seconds inside
positioned reads. The filesystem cache was uncontrolled. The old
millisecond p95 range was not reproduced, so its cause stays unresolved.
Allocator counts, per-thread CPU, device-only misses and page-fault sampling
were outside the instrumented metrics. [Raw profiler sweep](../benchmarks/phase8-1-native/pager-m1.jsonl).
