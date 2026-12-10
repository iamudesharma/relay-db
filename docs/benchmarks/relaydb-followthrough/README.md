# Matched SQLite and Native service benchmarks

## Mixed document reads and durable writes

The same release fixture ran RelayDB's authenticated HTTP service against disposable four-shard roots. It seeded 32 tenants and 32,768 documents. Each 12-second arm offered 80% point reads and 20% idempotent 32-document overwrite transactions through 64 keepalive connections. Both engines used the default limit of 100 requests per tenant per second. SQLite used WAL/FULL and Native used its experimental global WAL. The driver validates HTTP responses and separately replays one acknowledged receipt per tenant after clean close and reopen. This is an acknowledgment check after reopen. It exercises a different fault model from process-exit and power-loss testing. [Driver](../../../scripts/phase16/capacity.py) · [Server fixture](../../../crates/relay-server/examples/phase16_capacity.rs)

The first runs used the queue implementation before the removal of duplicate admission code. Percentiles include scheduling delay and use successful requests completed inside the window. All issued operations eventually succeeded. The generator-only control had zero scheduling misses at each rate. Both application backends had zero queue drops, refusals and transport errors. Every arm replayed 32 of 32 sampled receipts after reopen.

| Offered requests/s | Backend | In window / drain | Read p50 / p99 | Write p50 / p99 |
| ---: | --- | ---: | ---: | ---: |
| 400 | SQLite WAL/FULL | 4,800 / 0 | 0.709 / 3.014 ms | 2.381 / 7.590 ms |
| 400 | Native global WAL | 4,800 / 0 | 0.756 / 3.438 ms | 7.018 / 17.692 ms |
| 1,300 | SQLite WAL/FULL | 15,600 / 0 | 0.339 / 1.247 ms | 1.248 / 6.813 ms |
| 1,300 | Native global WAL | 15,597 / 3 | 0.338 / 0.605 ms | 10.470 / 68.919 ms |
| 1,920 | SQLite WAL/FULL | 23,039 / 1 | 0.255 / 1.531 ms | 0.969 / 5.511 ms |
| 1,920 | Native global WAL | 23,035 / 5 | 0.252 / 0.431 ms | 13.252 / 72.411 ms |

All arms ran serially on the same shared arm64 macOS host. The one-minute load average fell from 32.1 at the first generator arm to 16.7 at the final application arm. These short windows establish local latency and functional parity for this fixture. Sustained capacity and physical durability equivalence require separate qualification.

### Queue cleanup repeat at 1,920 requests/s

The repeat used the same fixed schedule and default settings. The generator control completed all 23,040 offers inside the window. The four application arms ran in the order shown. Each replayed 32 of 32 sampled receipts after reopen.

| Backend and queue version | In window / drain | Refused | Read p99 | Write p99 |
| --- | ---: | ---: | ---: | ---: |
| Native before | 23,028 / 10 | 2 | 2.773 ms | 82.629 ms |
| SQLite after | 23,040 / 0 | 0 | 0.445 ms | 4.967 ms |
| Native after | 23,036 / 4 | 0 | 0.532 ms | 74.074 ms |
| SQLite before | 23,039 / 1 | 0 | 0.419 ms | 4.821 ms |

The two Native refusals were reads with `OVERLOADED` and occurred in the pre-cleanup repeat. Zero driver queue drops, scheduling misses and transport errors were observed across the four application arms. One-minute host load ranged from 7.8 to 5.1 at the application-arm starts. With one repeat per variant and shifting host conditions, the comparison checks service behavior under load. It leaves the causal performance effect of the queue consolidation unresolved. The 14 arms, including four generator controls, reconcile by rate to identical schedules and account for all 179,040 application offers. [Outcome, schedule and binary digests](mixed-summary.json)

Run the mixed fixture with:

```sh
cargo build --locked --release -p relay-server --all-features --example phase16_capacity
export PYTHONPATH="$PWD/scripts"
export PYTHONDONTWRITEBYTECODE=1
out=$(mktemp -d)
python3 scripts/phase16/capacity.py "$out/generator" generator 1920 12
python3 scripts/phase16/capacity.py "$out/sqlite" sqlite 1920 12 --binary target/release/examples/phase16_capacity --verify-reopen
python3 scripts/phase16/capacity.py "$out/native" native 1920 12 --binary target/release/examples/phase16_capacity --verify-reopen
```

## Phrase search over authenticated HTTP

Both binaries were built with the same locked CLI release command from the same disposable source copy. The sole source difference between the binaries was `crates/relay-core/src/retrieval_text/search.rs`. The baseline used the phrase executor from `94f7e6d`. Both retained the original writer admission code so the comparison isolates the positional optimization.

The harness used the normal CLI server and a persistent HTTP connection. Each workload rebuilt and verified a catalog of 64 documents. The reader credential was refused an index-definition write. Every query returned the expected ordered IDs from a complete BM25 plan, at the same watermark as the verified index. Half of the common-first documents inserted a gap before the rare word. Each backend and executable had two runs in reversed order, with five warmups and 50 timed queries per run and workload. The table pools the 100 samples per cell and uses the nearest-rank p95. Query timing covers sending the encoded HTTP request, server processing and reading and parsing the response. The 15 ms pacing interval and build, verify and release operations are outside the timed interval. [Harness](../../../scripts/phase16/phrase_http.py) · [Raw timings, binary hashes and host load](phrases.jsonl)

| Backend | Phrase profile | Baseline p50 / p95 | Optimized p50 / p95 | p50 speedup |
| --- | --- | ---: | ---: | ---: |
| SQLite WAL/FULL | 16,000 common positions, common word first | 3.763 / 6.570 ms | 1.958 / 4.349 ms | 1.92× |
| SQLite WAL/FULL | 4,095 common positions, common word first | 3.116 / 5.050 ms | 1.910 / 3.815 ms | 1.63× |
| SQLite WAL/FULL | One common position, common word first | 2.030 / 3.613 ms | 2.105 / 4.044 ms | 0.96× |
| SQLite WAL/FULL | 4,095 common positions, rare word first | 1.312 / 2.847 ms | 1.370 / 3.241 ms | 0.96× |
| Native global WAL | 16,000 common positions, common word first | 4.636 / 7.192 ms | 1.666 / 3.253 ms | 2.78× |
| Native global WAL | 4,095 common positions, common word first | 3.258 / 5.314 ms | 1.630 / 3.477 ms | 2.00× |
| Native global WAL | One common position, common word first | 1.965 / 4.045 ms | 1.544 / 3.697 ms | 1.27× |
| Native global WAL | 4,095 common positions, rare word first | 1.165 / 2.856 ms | 1.323 / 3.673 ms | 0.88× |

All 1,600 timed requests were checked. The short and rare-first controls include shared-host variation. Both rare-first controls had higher p50 and p95 after the change. The embedded and authenticated results measure different execution boundaries. [Embedded controls](../../fulltext/SCALABILITY.md#embedded-release-benchmark)

```sh
python3 scripts/phase16/phrase_http.py /path/to/baseline/relaydb /path/to/optimized/relaydb /path/to/new-phrase-results.jsonl
```
