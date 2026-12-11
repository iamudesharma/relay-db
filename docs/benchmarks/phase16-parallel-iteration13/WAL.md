# Frozen Native WAL comparison

## Workload and acceptance

The fixed-arrival HTTP fixture uses a persistent loopback connection pool, 32 tenants, four shards and an 80% read / 20% durable overwrite mix. One-record and 32-record transactions use separate workloads. Each 30-second default and compact pair holds the arrival order, record shape, shard layout, admission, receipts, recovery, checkpoint policy and resource configuration fixed. The second pair reverses the order. The six SQLite WAL/FULL controls and generator-only controls use the same arrival schedule and executable. A transport-only control uses the fixture's synthetic HTTP response path. The two five-minute runs use 32-record writes at 1,300 requests/s. Finally, the producer encoding experiment keeps compact WAL selected and reverses the order of the enabled and disabled arms.

The timing executable is the frozen `capacity-i13-final`. The earlier 400/s compatibility block used the Iteration 12 timing executable and is archived separately. WAL mode choices change compact payload encoding only in the default-versus-compact comparison. All arms use the existing durable barrier policy. Each database arm verifies up to 32 sampled acknowledgement identities, unchanged versions and the event watermark after a clean reopen. The process-exit tests separately exercise interrupted commits. [Executable fingerprints](executables.sha256) · [Runner](../../../scripts/phase16/run_wal_iteration13.sh) · [Failure model](STORAGE_AND_SCHEDULING.md)

The original acceptance requires three dedicated 20-minute runs of 32-record writes at 1,300 offers/s, about 8,320 in-window written records/s, no refusals, expiries or errors, read p99 below 3 ms and write p99 below 50 ms. A dedicated two-hour soak and physical power-loss recovery have independent gates. The short and five-minute arms report local observations against the same latency thresholds. [Native acceptance contract](../../native/PRODUCTION_READINESS.md)

Read and write latency is measured from the fixed offer time through a successful in-window response. Drain completions preserve outcome accounting and stay outside the latency samples. Generator misses, queue drops, transport errors and server outcomes remain distinct. Encoded byte counters and file sizes describe the logical log and filesystem interface. VFS bytes count successful software write calls. Physical device write amplification needs a separate instrumented run.

## Repeated 30-second results

| Requests/s | Records/write | Native default read / write p99 (ms) | Native compact read / write p99 (ms) | SQLite read / write p99 (ms) | Encoded Native bytes/transaction, default → compact |
|---:|---:|---|---|---|---|
| 400 | 1 | 3.438 / 3.515 · 19.345 / 11.638 | 3.632 / 3.636 · 12.050 / 12.262 | 3.511 · 8.517 | 34,397 → 7,132 |
| 400 | 32 | 3.970 / 2.933 · 20.927 / 24.886 | 2.881 / 3.311 · 14.371 / 13.767 | 3.324 · 9.255 | 97,628 → 11,430 |
| 1,300 | 1 | 1.693 / 1.792 · 31.837 / 34.672 | 2.064 / 2.098 · 28.796 / 35.991 | 1.142 · 3.941 | 35,722 → 7,538 |
| 1,300 | 32 | 1.962 / 1.593 · 72.918 / 66.643 | 0.682 / 1.149 · 51.378 / 53.328 | 0.568 · 7.020 | 106,579 → 13,403 |
| 1,920 | 1 | 0.588 / 0.583 · 47.555 / 50.727 | 0.518 / 0.492 · 45.807 / 38.294 | 0.467 · 3.578 | 36,549 → 7,579 |
| 1,920 | 32 | 1.418 / 0.504 · 78.007 / 76.011 | 0.494 / 0.629 · 63.345 / 63.334 | 0.423 · 6.374 | 108,740 → 13,958 |

The 30 database arms reconciled 1,086,000 offers. They recorded 1,085,983 successes including drain and 17 generator scheduling misses. All 960 sampled receipts replayed after reopening. Both 1,300/s compact 32-record arms exceeded 50 ms write p99. The compact byte reduction held at all three rates while latency in the one-record arms varied by run order. [Per-arm latency percentiles, occupancy, completion and recovery](wal/short-matrix-summary.json)

## Five-minute pair at 1,300 requests/s

| WAL | In window / drain | Scheduling misses | Read p50 / p95 / p99 (ms) | Write p50 / p95 / p99 (ms) | Encoded bytes / transaction | Sync share of coordinator busy time |
|---|---:|---:|---:|---:|---:|---:|
| Default | 389,914 / 9 | 77 | 0.330 / 0.448 / 0.981 | 10.374 / 35.953 / 76.487 | 112,975 | 91.3% |
| Compact | 389,995 / 5 | 0 | 0.316 / 0.418 / 0.557 | 10.066 / 27.467 / 57.526 | 15,299 | 96.0% |

Compact reduced write p99 by 24.8% and logical encoded bytes per transaction by 86.5%. Both arms replayed all 32 sampled receipts. Compact remained above 50 ms write p99. The raw first/last and peak values cover memory reservations, checkpoint activity, transaction grouping, singleton-shard barriers and retained bytes. Filesystem growth was 114.1 MB for compact and 104.5 MB for default during these windows. [Five-minute measurements](wal/five-minute-summary.json)

## Producer-side encoding with compact WAL

With 32-record transactions at 1,300/s, the reference arm measured 55.337 and 51.962 ms write p99 across the two orders. Producer-side encoding measured 52.780 and 51.576 ms. All four arms completed 39,000 offers and replayed all sampled receipts. Sync occupied about 95% of coordinator busy time in all four arms. Read p99 ranges overlapped, and both producer-side arms remained above 50 ms write p99. The synthetic transport control completed 39,000 offers with 1.748 ms write p99 and 1.399 ms read p99. [Producer comparison and transport control](wal/pipeline-summary.json) · [Raw matrix captures](wal/) · [Stage exits](wal/current-executable-stages.txt)
