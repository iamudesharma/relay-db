# RelayDB Phase 7.1 storage optimization

## Findings

- In the original redb prototype, a 32-record write took 9.89 ms at the
  median. The `StorageBackend::sync_data` calls took 8.12 ms combined at
  the median. At one record, the corresponding medians were 8.02 and 7.67 ms.
  Each batch size includes 240 operations split across three sampling blocks.
  Of the 960 transactions, 952 called sync twice. The other eight called it
  three times, each with a file resize.
  Leave redb's immediate durability and two-phase commit enabled.
  [Original-path profile samples](benchmarks/phase71-legacy-m1.json).
- The matched engine-native experiment also had a substantial flush penalty.
  At 32 records, SQLite's median commit envelope was about 3.80 ms and redb's
  sync calls totaled about 8.33 ms at the median across two trial medians.
  The adapters' transaction start, serialization, index, receipt, and outbox
  phases are included in the raw samples. Large transactions amortize the
  flush cost and do more mutation work per transaction.
- One M1 SSD supported more aggregate work with multiple shards, with
  diminishing gains and increasing wait at high offered load. A valid shard
  selection needs a loss and latency objective, plus a rate near the knee.
  Keep SQLite as the current production backend and retain redb for
  read-focused experiments.

The previous
[million-row run](PHASE7.md#million-row-benchmark) compared the production SQLite
API to a redb prototype under different queue, cache, flush, and retention
settings. Its fixed reader queries ended early, so its read and write results
covered different fractions of the phase. The new benchmark sends operations
to both lanes from a common monotonic clock and uses that same denominator for
throughput.

## Reproduction

Run from the repository root on a quiet host. Use a fresh result path for each
suite. The runner writes valid JSON Lines and adds each completed case before
moving on. Set `TMPDIR` to the storage volume being tested. The optional
`--device disk0` argument reads macOS device-wide I/O with `iostat`.
Allow sufficient time and free capacity for the requested runs.

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
lab=experiments/native-storage/target/release/examples/storage_lab
"$lab" versions
"$lab" legacy > docs/benchmarks/phase71-legacy-local.json
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-profile.jsonl --suite profile
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-reads.jsonl --suite reads
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-scaling.jsonl --suite scaling --rate 4000
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-scaling-paced.jsonl --suite scaling --rate 160
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-patterns.jsonl --suite patterns --rate 800
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-sustained.jsonl --suite sustained --rate 1300
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-runtime.jsonl --suite runtime --durations 3 --rate 800
python3 scripts/benchmark_phase71.py "$lab" docs/benchmarks/local-voice.jsonl --suite voice --repetitions 2
"$lab" verify sqlite
"$lab" verify redb
"$lab" fault sqlite
"$lab" fault redb
```

`--suite full` runs both engines at all 252 combinations of duration, shard
count, ratio and access distribution for each repetition. Two repetitions
require 50.4 hours of configured measurement intervals plus setup and drain.
`--suite sustained` supports explicit shard, ratio, distribution, duration and
offered-rate selection. The delivery includes the short full shard and
ratio/distribution screens. The complete sustained cross-product and a
saturation ramp are open.

The recorded host is a MacBook Air M1 (`MacBookAir10,1`), eight logical
CPUs and 8 GiB RAM, running macOS 27.0.1 on arm64. The benchmark scratch path was
`/private/tmp` on APFS, `disk3s1`, backed by an APPLE SSD AP0256Q (251 GB,
Apple Fabric, `disk0`). The builds used Rust 1.95.0, redb 5.0.0 and
rusqlite 0.42.0 with bundled SQLite 3.54.1. The first captures record host
metadata in their first JSON row. Dependency resolutions are in the
[research lockfile](../experiments/native-storage/Cargo.lock). The machine was
also used for development during portions of the run. These results are local
observations.

## Comparable engine-native workload

| Setting | Matched fixture | Engine differences |
| --- | --- | --- |
| Document and indexes | Deterministic JSON bytes, 384-byte text, one primary and one explicit label index scoped by partition. Seed 1,024 documents in each of eight partitions per shard. | SQLite B-trees and redb's copy-on-write tables store and encode their keys differently. |
| Mutation | Upsert a deterministic run of keys within one partition. Update the secondary index, append one event per row and commit the request's SHA-256 receipt in the same transaction. | SQLite uses WAL. redb standard file backend uses copy-on-write. The legacy million-row insert/delete results come from a separate workload. |
| Outbox and retries | Retain the newest 4,096 events per partition. Repeating identical content yields no second event. Reusing the key with changed content fails. Receipts live for the duration of the case. | Native outbox event values are record IDs. The full runtime includes its production event fields and cursor rules. |
| Sync and durability | A successful write acknowledges a locally durable transaction. SQLite uses WAL, `synchronous=FULL`, `fullfsync=ON` and `checkpoint_fullfsync=ON`. redb uses `Immediate` with two-phase commit. | SQLite requests macOS full sync for WAL and checkpoint operations and can fall back to `fsync`. redb's Rust file backend calls `File::sync_data`, which requests `F_FULLFSYNC` on macOS. Each engine chooses its own flush count and publication order. Device power-loss survival was not tested. |
| Process page cache | Target of 8 MiB per shard. | SQLite splits 4 MiB each for writer and reader connections. redb shares 8 MiB across transactions. Neither bounds OS buffers, per-transaction memory or total RSS. |
| Reads | Point hits decode the same payload and verify ID. The separate direct read case also reads an ordered 16-row secondary-index page and verifies every returned ID and label. | Native SQLite prepares statements and follows row/blob APIs. redb opens ordered tables inside a read snapshot. |
| Admission | One writer and one reader per shard, 32 positions in each harness queue. Open-loop arrivals use paired seeds 7100 and 7101. | Direct batch and read cases run synchronously and have no harness queue. The embedded runtime includes its own queues and auth path. |

[SQLite flush controls](https://sqlite.org/pragma.html#pragma_fullfsync) ·
[redb transaction controls](https://docs.rs/redb/5.0.0/redb/struct.WriteTransaction.html#set_two_phase_commit) ·
[redb file backend](https://github.com/cberner/redb/blob/v5.0.0/src/tree_store/page_store/file_backend/optimized.rs).

## Direct transaction sizes

Rates are successful row writes divided by total elapsed transaction time.
The sample includes two fresh cases per engine with 32 measured transactions
at each size per case. Each case runs the sizes in ascending order against
the same initial fixture. The table reports the median of the two trial values.
Per-record amortized time is transaction latency divided by batch size.
Every record in a transaction sees the entire commit delay before acknowledgement.
Direct queue wait is zero. The redb allocation probe runs before commit and has
its own timer. Its allocated-page field is a transaction-wide page count. The
backend's bytes-written per payload byte is logical I/O amplification and
includes writes caused by the transaction's metadata and index work. It does
not measure SSD NAND amplification.

| Records/transaction | SQLite rows/s | redb rows/s | SQLite median txn ms | redb median txn ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 234 | 114 | 4.01 | 8.73 |
| 8 | 1,983 | 844 | 4.04 | 9.10 |
| 16 | 3,436 | 1,725 | 4.41 | 9.16 |
| 32 | 6,555 | 3,401 | 4.11 | 9.39 |
| 64 | 13,590 | 6,821 | 4.53 | 9.07 |
| 128 | 23,700 | 12,457 | 4.86 | 10.04 |
| 256 | 44,178 | 22,511 | 5.97 | 11.32 |
| 512 | 67,784 | 35,744 | 7.02 | 14.01 |
| 1,024 | 90,878 | 41,125 | 10.78 | 21.44 |

At 1,024 rows, the two redb trials ranged from 31.4k to 50.9k rows/s.
The data supports amortizing commits for bulk ingestion, with a separate
latency target for small real-time operations. The benchmark-only runtime
loader drains already-available bulk data up to 32 records and 32 KiB
estimated size with no fill timer. The next batch target doubles after
service below 4 ms or halves after service above 8 ms, within 1–32 records. It operates on one caller-owned stream,
and the independently submitted mixed workload uses fixed transaction sizes.
RelayDB's production 32-mutation limit and real-time admission are preserved.
[Raw transaction and phase samples](benchmarks/phase71-profile-m1.jsonl).

At 32 records the median amortized time was about 128 µs per row for SQLite
and 293 µs for redb. At 1,024 records the corresponding times were about
11 and 21 µs. SQLite's commit envelope dominates small batches. At 1,024
records its per-trial serialization medians were 2.83–2.92 ms and its
combined primary, secondary and outbox phase medians were about 3.4–3.5 ms.
The serialization phase includes the request fingerprint. For redb, median
logical file-write amplification fell from 139× at one record to 6.49× at
32 and 1.45× at 1,024. The 32-record maximum, also the per-trial nearest-rank
p99 with this sample size, varied from 14.03 to 19.04 ms on SQLite and
13.09 to 14.95 ms on redb.

## Direct indexed reads

Each of two paired repetitions executed 100,000 point queries and
100,000 ordered secondary-index pages per engine on one seeded shard.
Each page returned 16 fully decoded, verified documents.

| Query | Engine | QPS range | p95 range | p99 range |
| --- | --- | ---: | ---: | ---: |
| Point hit | SQLite | 91.7k–171.1k | 6.79–18.38 µs | 10.08–51.67 µs |
| Point hit | redb | 398.0k–406.7k | 2.83–2.88 µs | 3.00–3.54 µs |
| Secondary page | SQLite | 24.4k–26.0k | 43.54–50.42 µs | 53.50–91.00 µs |
| Secondary page | redb | 50.6k–51.9k | 20.42–21.54 µs | 25.67–37.25 µs |

SQLite's query path includes statement preparation. The figures apply to the
matched warmed 8,192-row fixture. Read-tail results under simultaneous
write pressure are in the sustained cases below.
[Raw direct read latency samples](benchmarks/phase71-reads-m1.jsonl).

## Open-loop sharding and mixed traffic

A seeded generator schedules requests at fixed interarrival times. The
read/write percentages refer to requests. One read fetches one row and
one write updates 32 rows. The uniform case spans every scoped partition.
Hot-key traffic sends 80% of accesses to the first key within a chosen scope.
Skewed-tenant traffic sends 80% to one tenant's two partitions on one shard.
The lanes are paced independently of completions and refuse new work when
their queues fill. An arrival the scheduler misses at the deadline is counted
separately from a full-queue refusal. Results reconcile every offered
operation with completion, refusal, scheduling expiry or worker error.
Drained requests are tracked separately from in-window completions. p50/p95/p99
for completed requests use histogram upper bounds, including the drain cohort.
Separate service and queue wait histograms support latency attribution.
Tenant fairness is Jain's index of each tenant's in-window completion fraction,
reported per lane. Benchmarks use fresh files and warm them by loading the
dataset. More shards increase both total data and aggregate page-cache target.

The table summarizes two fresh, three-second runs per case at 4,000 offered
requests/s and 50/50 traffic. Throughput is the median of the two runs with
their range shown. W p99 is scheduled-arrival to completion latency in ms
for accepted writes. Efficiency divides write row throughput by the one-shard
result and by shard count. Redb sync cost is the mean call time calculated from
its backend timings, with the median across runs shown. SQLite exposes its
commit envelope here, which also includes database work. Sampled RSS, sampled
CPU, file bytes with sidecars, whole-device bandwidth and per-shard metrics
are in the [scaling results](benchmarks/phase71-scaling-m1.jsonl).

| Shards | Engine | Write rows/s (range) | Read QPS | W refused | W p99 ms | Efficiency | redb sync ms/call |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | SQLite | 7,531 (7,520–7,541) | 2,000 | 87.7% | 180 | 100% | |
| 2 | SQLite | 6,768 (6,763–6,773) | 1,988 | 88.3% | 436 | 45% | |
| 4 | SQLite | 9,051 (8,907–9,195) | 1,998 | 83.7% | 705 | 30% | |
| 8 | SQLite | 16,336 (16,288–16,384) | 2,000 | 70.1% | 856 | 27% | |
| 16 | SQLite | 18,891 (16,512–21,269) | 1,993 | 61.8% | 2,315 | 16% | |
| 32 | SQLite | 20,272 (18,933–21,611) | 1,951 | 50.9% | 3,490 | 8% | |
| 1 | redb | 3,584 (3,541–3,627) | 2,000 | 93.9% | 310 | 100% | 4.18 |
| 2 | redb | 3,403 (3,381–3,424) | 2,000 | 93.6% | 654 | 47% | 8.99 |
| 4 | redb | 5,803 (5,707–5,899) | 1,992 | 88.6% | 839 | 40% | 10.60 |
| 8 | redb | 8,560 (8,448–8,672) | 2,000 | 82.2% | 1,141 | 30% | 14.07 |
| 16 | redb | 9,952 (9,621–10,283) | 2,000 | 75.7% | 2,080 | 17% | 23.67 |
| 32 | redb | 9,744 (9,717–9,771) | 1,999 | 67.3% | 4,496 | 8% | 49.17 |

These oversubscribed tests do not establish a latency-optimal shard count.
The highest measured SQLite write rate was at 32 shards and redb peaked at
16 shards under this workload. Median write completion fairness for redb
fell from 0.997 with one shard to 0.913 with 32. Median sampled RSS at 32
shards was roughly 136 MiB for SQLite and 146 MiB for redb. Read QPS was
bounded by offered load.

At 160 offered requests/s with the same mix and batch size, every shard
count served all 80 read QPS and 2,560 write rows/s with zero queue refusals.
One shard was the lowest-memory configuration. It met a 20 ms write p99
reference in both trials for both engines. SQLite's one-shard write p99 was
16.25–17.83 ms, and redb's was 16.25–16.78 ms. One shard is sufficient for
this paced fixture. An optimal count between the tested loads requires a
rate sweep and an explicit service objective.
[Raw lower-rate shard results](benchmarks/phase71-scaling-paced-m1.jsonl).

On the separate two-shard, one-second screens at 800 offered requests/s, all
three distributions served the 99/1 case without refusing writes, across
both engines. At 80/20, redb's median 38 refused writes with a skewed tenant
compared with six under uniform traffic. Fourteen short configurations per
distribution cover both engines and seven ratios per repetition. This screen
highlights which cells to run longer.
[Raw distribution and ratio results](benchmarks/phase71-patterns-m1.jsonl).

### Sustained four-shard case

Both engines received 1,300 requests/s, with 80% reads, 20% writes and uniform
access. Each 60-second trial scheduled 62,400 reads and 15,600 writes.
A write transaction contains 32 rows.

| Engine | Trial | Read QPS | Write rows/s | Write refusals | Read p99 ms | Write p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 1,032.6 | 7,350.9 | 1,732 | 117.44 | 1,543.50 |
| redb | 1 | 1,039.6 | 4,936.5 | 6,215 | 31.46 | 1,409.29 |
| redb | 2 | 1,040.0 | 5,536.5 | 5,091 | 0.29 | 973.08 |
| SQLite | 2 | 1,040.0 | 8,292.3 | 51 | 4.72 | 452.98 |

Observed variability is material. Both engines had zero worker errors, with
queue refusals counted separately. [Raw 60-second runs](benchmarks/phase71-sustained-60s-m1.jsonl).

The same fixture ran once for 300 seconds per engine. Both lanes completed
requests in all 300 one-second buckets on both engines. Each engine received
312,000 read arrivals and 78,000 write arrivals, with zero worker errors.

| Engine | Read QPS | Write rows/s | Write refusals | Read p99 ms | Write p99 ms | Write queue p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1,037.4 | 8,126.4 | 1,745 (2.2%) | 22.02 | 738.20 | 704.64 |
| redb | 1,039.7 | 5,680.4 | 24,616 (31.6%) | 3.67 | 1,275.07 | 1,275.07 |

Both engines showed write queuing at this arrival rate, with p99 queue
delay close to p99 response time. Median sampled RSS was 24.9 MiB for SQLite
and 36.2 MiB for redb. [Raw five-minute runs and per-second counts](benchmarks/phase71-sustained-300s-m1.jsonl).

The raw runner records the median and peak RSS samples from the measured
child. New captures also include the child-only peak RSS and lifetime CPU
from `wait4`. Older rows named `rss_peak_process_bytes` or
`rss_high_water_all_children_bytes` use the runner's cumulative child
high-water mark and include probe CPU in the lifetime value. The
`rss_peak_sample_bytes` field has the same meaning across these captures. The storage size
fields count logical file lengths, including sidecars in the scratch directory
when present. They sample at seed, deadline, and after native workers close,
and cannot capture intervening peaks. Runtime's worker-close count precedes
database close. Device bandwidth covers the entire SSD. Per-adapter redb byte
and sync counters include draining and may include close I/O. Open-loop
scheduler load, local OS activity and shared SSD contention affect all cases.

## Runtime, policy, and correctness

The embedded runtime case uses the actual RelayDB SQLite adapter with one
document reader per shard, the production catalog, per-request authentication,
writer admission, outbox and query path, and one writer plus one reader in
each harness shard. RelayDB's production page-cache and durability settings
apply here. The redb path currently has an engine-native harness and the
original research adapter. A full redb runtime case requires a production
adapter.

At 800 offered requests/s with 80/20 uniform traffic, the embedded sweep
completed 5,120 written rows/s for all six shard counts in both three-second
trials. It completed 640 read QPS except in one 16-shard trial, which
completed 636 read QPS and recorded 11 internal queue-full responses. There
were zero harness queue refusals across all 12 cases. One shard served the
offered rate in both trials, with write p99 between 7.86 and 8.39 ms. The
two-shard p99 ranged from 8.13 to 50.33 ms, illustrating the variability in
short local runs. [Raw embedded runtime results](benchmarks/phase71-runtime-m1.jsonl).

The [proposed authority and transaction policy](ARCHITECTURE.md#proposed-partition-storage-policy)
places one authoritative engine per partition and keeps RAM for ephemeral
state. There is no read projection in this phase.

The fault harness runs the same seeded workload on both adapters. SQLite
injects `SQLITE_FULL` through a pager limit, triggered after the first row of
the failing operation. redb's measured file backend injects `StorageFull`
on file writes. Both cases reopen, verify the acknowledged receipt and
unchanged retained-event head, check primary and secondary consistency,
check the other scope, and retry the previously failed transaction exactly
once. This is storage failure injection. The existing production SQLite
and prototype redb test suites also exercise process termination. Actual
filesystem exhaustion and physical power loss on this M1 are open.
[Raw fault results](benchmarks/phase71-faults-m1.jsonl).

The local test run passed 46 RelayDB core tests and five research tests,
including the deferred subprocess drivers exercised through their parent
tests. The research crate also passed strict Clippy.

The synthetic voice case schedules client tasks together, with explicit
per-shard admission before database calls. It exercises session creation,
two partial transcript updates to two ephemeral subscribers, final transcript
commit, history, turn advance and interruption, context assembly, durable
event wait, checkpoint, reconnect and cursor replay. Its stage measurements
include database work and local async scheduling. The workload uses no
WebRTC, network transport or AI inference.

The burst schedules all clients together over eight physical shards with
two admitted workflows per shard. It uses up to 13 logical tenant scopes
per shard, with at most 100 simulated clients per scope to stay within
the production consumer and session limits. Admission time covers the wait
for a permit. Active lifecycle time begins at permit acquisition.

| Simulated clients | Completed per trial | Wall s range | Admission p95 ms range | Active lifecycle p95 ms range |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 100 | 0.11–0.13 | 98.63–105.32 | 34.06–36.08 |
| 500 | 500 | 0.54–0.56 | 490.87–529.91 | 34.77–36.04 |
| 1,000 | 1,000 | 3.34–3.53 | 3,055.43–3,241.66 | 118.35–121.00 |
| 5,000 | 5,000 | 14.92–16.94 | 14,238.25–16,315.15 | 81.34–109.61 |
| 10,000 | 10,000 | 33.30–38.32 | 31,588.89–36,338.93 | 96.57–111.00 |

Both independent trials completed every lifecycle at each level. At 10,000
clients, context p95 was 0.23–0.30 ms, durable commit-to-delivery stage p95
was 16.92–20.53 ms, reconnect and replay stage p95 was 37.96–43.71 ms, and
peak child RSS was 54.1–54.9 MiB. Full stage timings and error counts are in
the [first synthetic voice sweep](benchmarks/phase71-voice-m1.jsonl) and
[second sweep](benchmarks/phase71-voice-repeat-m1.jsonl).

## Phase 7.2 follow-up

Phase 7.2 keeps the matched engine-native results and adds production-runtime
optimizations: coalesced durable commits, a bounded authentication route cache,
bounded worker-slot admission, a cheaper active-shard lease, prepared SQLite
statements, bounded retention pruning, and a voice priority lane with a
reserved byte budget. On the same four-shard 300-second fixture, write p99
fell from 738.20 ms to 14.70 ms and read p99 from 22.02 ms to 0.31 ms, with
zero write refusals. `mmap_size` and higher `wal_autocheckpoint` thresholds
were measured and rejected for the latency objective. See the
[Phase 7.2 optimization and raw results](PHASE7_2.md).
