# Iteration 12 performance evidence

## Phrase specialization

The prior positional-anchor executable and the new two-term implementation ran in five alternating pairs. Each embedded workload used 128 documents, ten warmups and 101 measured searches. The table reports the median of each run's percentiles. The repeated-word path uses consecutive-position checks, and the distinct-pair path walks the shorter list and looks up the required adjacent position. The full ranking calculation and its inputs are shared. The direct-window oracle checked 43,680 combinations. [Correctness argument](../../fulltext/SCALABILITY.md#phrase-position-matching)

| Embedded fixture | Before p50 / p95 (µs) | Iteration 12 p50 / p95 (µs) |
| --- | ---: | ---: |
| Near-limit common first | 13.667 / 14.459 | 12.584 / 13.167 |
| Dense common first | 11.834 / 12.500 | 11.167 / 11.541 |
| Dense rare first | 7.542 / 8.041 | 6.750 / 7.000 |
| Short common first | 6.417 / 6.791 | 6.125 / 6.375 |
| Dense repeated word | 17.208 / 18.500 | 9.875 / 9.959 |

The HTTP fixture used reversed pairs and a persistent authenticated connection. It checked 3,200 queries across synthetic controls and four English phrases over 64 distinct HotpotQA passages. The language sample held out titles from both archived cohorts. It used direct token windows and independently calculated BM25 scores over its declared ASCII projection. Every result matched the ordered IDs, scores where specified, watermark and complete BM25 plan. The reader was prohibited from defining an index. Each profile has 100 measured requests per engine and executable. [Language fixture preparation](../../../scripts/phase16/phrase_holdout.py) · [HTTP harness](../../../scripts/phase16/phrase_http.py)

| Query | SQLite p50 before → after (ms) | Native p50 before → after (ms) |
| --- | ---: | ---: |
| Near-limit a r | 1.524 → 0.789 | 0.771 → 1.266 |
| Rare first r a | 1.194 → 1.219 | 0.928 → 0.950 |
| in the | 0.888 → 1.553 | 1.288 → 1.142 |
| united states | 0.668 → 0.616 | 0.973 → 0.725 |
| one of the | 0.795 → 1.023 | 1.026 → 0.577 |
| was born in | 0.875 → 1.101 | 1.045 → 0.550 |

The embedded controls show reduced position work. The shared-host HTTP arms had mixed latency. The benchmark source snapshot predates the new context API, so its engine comparison exercises the scheduler and phrase changes with the existing transport.

## Native coordinator and mixed scheduler screens

The authenticated capacity fixture seeded four shards and 32 tenants. Each arm offered 80% point reads and 20% durable overwrite transactions. The generator, rate limit, seed, request schedule and default WAL dwell were fixed. At 400 requests/s each write carried one record. At 1,300 and 1,920 requests/s each write carried 32. The four Native modes independently change compression and producer-side envelope checksum preparation. All application offers completed, including drain, and each engine arm replayed 32 sampled receipts after reopen.

| Native mode at 1,300/s | Duration | In window / drain | Write p99 | Encoded log bytes per transaction | Sync share of coordinator busy time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 8 s | 10,397 / 3 | 72.965 ms | 97,049 | 94.6% |
| Compact | 8 s | 10,398 / 2 | 46.237 ms | 11,225 | 98.2% |
| Prepared | 8 s | 10,398 / 2 | 69.268 ms | 97,048 | 95.3% |
| Compact and prepared | 8 s | 10,398 / 2 | 50.806 ms | 11,226 | 98.2% |
| Compact | 30 s | 38,998 / 2 | 46.473 ms | 13,380 | 98.0% |
| Default | 30 s | 38,998 / 2 | 63.106 ms | 106,778 | 93.8% |

The 30-second compact run reduced accounted log bytes per transaction by 87.5% and write p99 by 26.4% relative to its paired default run. All 39,000 operations in each arm completed including drain. Compact cleared the 50 ms write p99 objective in these two local windows. [Dedicated repeat, sustained soak and promotion gates](../../native/PRODUCTION_READINESS.md)

The 400/s one-record Native default, compact, prepared and combined controls produced write p99 of 33.267, 11.109, 10.613 and 12.755 ms respectively. Their encoded log bytes per transaction were about 32.3, 6.5, 32.3 and 6.5 KB. Their distinct write size and offer schedule make them a separate control.

The shard writer waits synchronously for its prepared group. Within a group, document preparation uses the coordinator's tentative view so revision, receipt and index predicates see the correct predecessor state. In the global WAL view, optional framing preparation occurs before enqueue. The coordinator uses queued compatible requests, configured dwell, and byte and shard bounds. It waits for the shared synchronization barrier before responding. Cross-shard payload preparation is already independent, while additional same-shard concurrency would need to preserve tentative state ordering, revision checks and publication. The experiments change encoder placement and payload bytes using existing opt-in modes. The recorded sync share measures software timing. [Adapter preparation](../../../crates/relay-core/src/native_adapter.rs) · [Global coordinator](../../../crates/relay-storage-native/src/shared_wal/domain.rs)

The mixed scheduler fixture routed every fourth write to bulk at 1,300/s. Every arm completed all 13,000 offers, including its 650 bulk and 1,950 realtime writes. p99 values are offer-to-response for successful in-window requests.

| Engine | Scheduler | Realtime write p99 | Bulk write p99 |
| --- | --- | ---: | ---: |
| SQLite | Prior | 4.924 ms | 4.752 ms |
| SQLite | Bounded | 5.059 ms | 4.870 ms |
| Native | Prior | 139.658 ms | 126.468 ms |
| Native | Bounded | 64.454 ms | 62.858 ms |

The deterministic properties establish the scheduler's request-count bound. Each mixed performance arm ran once, so the latency differences include host and synchronization variation. The Native default 1,920/s control reached 76.320 ms write p99 with all 19,200 offers successful including four drain completions. Raw observations distinguish completed offers, drain, scheduling misses, admissions and recovery outcomes. [Reproduction script](../../../scripts/phase16/run_optimization_iteration12.sh)
