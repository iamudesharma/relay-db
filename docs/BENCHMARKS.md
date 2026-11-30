# Benchmarks

All budgets below are proposed p95 targets. The physical write-overlap test
verifies correctness. The paced Phase 2 baseline is recorded below.

| Operation | Proposed p95 |
| --- | ---: |
| In-process ephemeral state | 1 ms |
| Local ephemeral delivery | 2 ms |
| Session epoch advance | 2 ms |
| Indexed record read | 5 ms |
| Real-time write queue wait | 5 ms |
| Durable write including commit | 20 ms |
| Commit to subscription delivery | 10 ms |
| Context assembly without vector retrieval | 15 ms |
| Context assembly with vector retrieval | 50 ms |

Use a one-file SQLite baseline and compare several shard counts. Exercise
sustained mixed read/write, hot tenants, replay, slow subscribers, reconnects,
bulk writes, vector queries and checkpoints. Report p50/p95/p99, throughput,
error rate, memory, disk and queue delay. Record hardware, durability mode,
data size and workload. Measure database time separately from AI and network
latency. For vectors, evaluate Float32, Float16, Int8 and binary independently
against exact Float32 Recall@K. Record embedding dimensions, quantization,
CPU/SIMD, cache/RAM and metadata filtering.

## Phase 2 reproducible baseline

```sh
cargo run --locked --release -p relay-server --example phase2_load
```

One report on Apple M1, 8 GiB RAM, arm64 macOS 27.0.1. Release build, local
loopback, two physical SQLite WAL/FULL shards in a fresh temporary directory.
Four tenants each had one writer and one subscriber. Each writer offered
128 single-document transactions at a 20 ms interval with 512-byte text
payloads and idempotency keys. Every fourth write used the bulk lane. The
driver verifies record IDs and per-stream order.

| Measurement | Observed |
| --- | ---: |
| Transactions and ordered events | 512 each |
| Request failures / write queue rejections | 0 / 0 |
| Elapsed | 2.557 s |
| Events per second | 200.25 |
| Shard 1 queue wait p50 / p95 / p99 | ≤0.250 / ≤3.636 / ≤3.636 ms |
| Shard 2 queue wait p50 / p95 / p99 | ≤0.500 / ≤3.165 / ≤3.165 ms |
| Event timestamp to WebSocket send p50 / p95 / p99 | ≤1 / ≤2 / ≤5 ms |

Percentiles are histogram upper bounds. Event age starts at the event's
in-transaction timestamp and ends after the server sends the WebSocket frame.
It can include commit and replay time and excludes client processing.
This is a paced local correctness and metrics baseline. Capacity, prolonged
saturation, public-network performance and production measurements remain
in Phase 6.

## Phase 5 vector retrieval
```sh
c++ -O3 -std=c++20 -pthread scripts/benchmark_phase5_vectors.cpp -o /tmp/relaydb-vectors
/tmp/relaydb-vectors > /tmp/relaydb-vectors.csv
```

Single run on Apple M1, arm64 macOS 27.0.1, Apple Clang 21.0.0. Each run
uses 1,024 deterministic clustered vectors, 96 queries, and top 10.
The experiment tests 64, 256 and 512 dimensions. It compares Float16 and
per-vector scaled Int8 storage against exact Float32 cosine results. Binary
uses a sign bit per dimension and Hamming distance. The NEON variant uses
four-wide Float32 dot products. Full results include one and four workers,
100% and 25% candidate sets, and a 16 MiB cache-scrub proxy.
[Raw measurements](benchmarks/phase5-vectors-m1.csv).

| 512 dimensions, one worker, warm, full scan | Corpus bytes | Recall@10 | p50 µs | p95 µs | p99 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Float32 | 2,105,344 | 100.0% | 406.7 | 440.3 | 462.3 |
| Float16 | 1,056,768 | 100.0% | 414.2 | 440.9 | 461.2 |
| Int8 | 532,480 | 99.5% | 452.8 | 481.0 | 494.8 |
| Binary | 65,536 | 51.6% | 6.4 | 7.0 | 21.6 |
| Float32 NEON | 2,105,344 | 100.0% | 102.7 | 110.9 | 117.7 |

Float32 p95 fell from 440.3 µs to 110.6 µs with the 25% candidate set.
The full scan rose from 2,427 to 8,472 queries/s with four workers, while
p95 rose to 514.0 µs. After cache scrubbing, Float32 and NEON full-scan p95
were 435.0 and 122.1 µs. The scrub is a proxy for cold-cache pressure.
It contributes to whole-batch throughput and is outside per-query timing.

Corpus bytes include cached norms for numeric formats. The benchmark
process peaked at 21.8 MiB RSS with all representations, queries and the
scrub buffer allocated. The microbenchmark runs in RAM and precomputes
norms. Database query latency also includes SQLite reads, vector decoding,
scoping and metadata filtering. Production uses the exact Float32 scan.
Sustained mixed database workloads and real embedding sets are Phase 6
measurements.

## Phase 6 mixed database workload

```sh
cargo build --locked --release -p relay-server --example phase6_load
/usr/bin/time -l ./target/release/examples/phase6_load 90
```

On Linux, use `/usr/bin/time -v` for the process RSS report. The driver
runs six overlapping lanes against two SQLite WAL/FULL shards. It writes
384-byte document payloads in single-record realtime requests and bulk
batches of eight. It also searches 1,024 256-dimensional vectors using text
and a 25%-selectivity tag, checkpoints all files, reconnects and replays
ordered change events, and reads documents across two partitions. Transport
lanes use loopback WebSocket. The checkpoint lane uses the trusted embedded
API. Results count command completions, and the replay count covers records
through the final periodic sample.

One 90.21-second paced run used an Apple M1 with 8 GiB RAM, macOS 27.0.1,
Rust 1.88.0 and SQLite 3.53.2 before the dependency updates. The optimized
build completed 6,537 operations with
zero request failures and zero queue rejections. Peak RSS was 14.73 MiB.
Peak sampled storage, including SQLite sidecar files, was 14.58 MiB.
[Raw measurements](benchmarks/phase6-mixed-m1.json).

| Operation | Completions | Ops/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Realtime write | 2,247 | 24.91 | 1.46 | 5.00 | 10.97 |
| Bulk write | 1,124 | 12.46 | 2.26 | 6.83 | 17.02 |
| Hybrid search | 1,996 | 22.13 | 4.73 | 11.99 | 25.43 |
| Passive checkpoint | 90 | 1.00 | 5.05 | 13.06 | 17.47 |
| Reconnect and replay | 360 | 3.99 | 1.43 | 9.06 | 24.68 |
| Cross-shard document fan-out | 720 | 7.98 | 0.76 | 5.07 | 16.31 |

The driver targets a fixed offered workload. These figures describe local
performance at that offered rate. Production capacity depends on data
layout, disk, tenant distribution and the network.

## Phase 7.1 storage optimization

[The Phase 7.1 report](PHASE7_OPTIMIZATION.md) records the matched engine-native
batch and open-loop shard sweeps, the separate embedded SQLite runtime and
synthetic voice cases, and the observed durability differences. The runner
appends one JSON object per case under [benchmarks](benchmarks/). Inspect
offered, completed, refused and drained operations alongside latency when
comparing overloaded cases.

## Phase 7.2 runtime latency and concurrency

The embedded-runtime harness now reports per-request service latency for point
reads and 32-row idempotent commits under closed-loop concurrency, plus voice
stage latency while bulk and realtime writers saturate the same shards. On an
Apple M1 with the production SQLite WAL/FULL settings, one shard at eight
clients reached 10.8k read QPS and 85.9k write rows/s with read p99 112 µs and
write p99 6.70 ms. The identical 300-second, four-shard, 1,300 requests/s
fixture used in Phase 7.1 now completes with zero refusals, 14.70 ms write p99,
and 0.31 ms read p99. Two physical shards maximized aggregate closed-loop write
throughput at about 110k rows/s; eight shards degraded the tail on the single
shared SSD. `mmap_size` and higher checkpoint thresholds did not improve the
latency objective and remain disabled.

[Phase 7.2 method, tables and raw results](PHASE7_2.md)

## Phase 8 native kernel

The [native benchmark report](native/BENCHMARKS.md) records the optimized
Phase 7.2 runtime baseline, matched raw SQLite/redb/native experiments,
native WAL grouping and shard results, and the million-row native scale
probe. Runtime and raw storage figures cover different execution paths.
