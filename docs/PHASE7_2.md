# RelayDB Phase 7.2 optimization

Phase 7.2 targets latency tails, durable write throughput, admission and
scheduling overhead, sustained client concurrency, SQLite execution cost, shard
count, and voice isolation from background storage work. SQLite remains the
production backend. Durability settings are unchanged: WAL with
`synchronous=FULL`, one writer connection per shard, and redb `Immediate`
two-phase commit in the research crate.

## What changed

| Area | Change | Why |
| --- | --- | --- |
| Durable writes | Coalesced commit: the writer drains already-queued document transactions into one SQLite transaction (up to 16 entries or 1 MiB) and acknowledges all of them after a single `COMMIT`. A failing entry rolls back the shared transaction and the batch is replayed one request at a time, preserving per-request atomicity. | The commit envelope (one full sync) dominated each 32-row write. Amortizing it does not weaken durability and it removes the queueing that produced the long write tail. |
| Authentication | Bounded token-route cache in front of the catalog (4,096 entries, cleared on revoke, purge, or partition move). The cached entry carries the same revocation flag as active grants. | Every request previously paid a cross-thread catalog round trip plus SQL, serializing all clients on one catalog worker. |
| Read admission | Worker calls reserve a slot with a 10 ms bounded wait instead of failing on the first `try_send`. | Two read workers with two slots each per shard rejected immediately under modest concurrency. Bursts now queue briefly instead of failing. |
| Shard lease | The active-shard fast path no longer subscribes to the lifecycle watch channel, and a lease drop does not broadcast unless a drain is waiting. | Every read and write performed a watch subscribe, a mutex acquire, and a broadcast at completion. |
| SQLite write path | Prepared-statement cache (64 per connection), one partition revision bump per batch instead of one per row, and retention pruning bounded by evicted events rather than the full retention window. Mutations are moved into the writer instead of being serialized and parsed again. | Redundant statement compilation, per-row revision upserts, and an `OFFSET 4096` scan ran inside every write transaction. |
| Voice isolation | New `voice` priority lane served ahead of realtime and bulk work, plus a 4 MiB per-shard admission reservation for voice byte budgets. | Voice transitions must not wait behind document or bulk queues, and document saturations must not reject them at admission. |
| Event read | Shard generation, watermark, and partition stream generation are read in one statement, and event SQL uses the prepared-statement cache. | Four metadata statements per event read became two. |

Rejected experiments, measured on the same host:

- `PRAGMA mmap_size=256 MiB` on reader and writer connections was neutral to
  slightly worse on the fixtures (read p95 79 µs versus 72 µs, p99 117 µs
  versus 103 µs). It is not enabled.
- `wal_autocheckpoint` of 2,000 or 4,000 pages raised closed-loop write
  throughput by about 9–10% but moved sustainable write p99 from about 6.4 ms
  to 6.9–7.1 ms and paced p99 from 6.8 ms to 7.1–8.9 ms. The default 1,000-page
  checkpoint threshold is retained because Phase 7.2 optimizes tails first.
- SQLite savepoints around each grouped request cost roughly 0.3–0.5 ms per
  entry in this WAL/FULL configuration, more than the flush they amortized.
  The group path therefore commits optimistically and replays individually
  only when a request fails.

## Closed-loop latency and concurrency

The harness opens the embedded runtime with the production schema, catalog,
per-request authentication, admission, and one reader per shard. It provisions
four tenants per shard, seeds 512 records into each tenant, and runs 80% point
reads and 20% 32-row idempotent upserts per client. `per` is clients per shard.
Each cell has two three-second trials after a 750 ms warm-up. Percentiles are
exact over all completed samples; refusals are excluded from latency and
reported separately.

Before Phase 7.2, one shard:

| Clients | Read QPS | Write rows/s | Read p95 | Read p99 | Write p50 | Write p99 | Write refusals |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 3,033 | 24,143 | 90 µs | 176 µs | 9.90 ms | 13.64 ms | 0 |
| 32 | 21,438 | 11,312 | 752 µs | 949 µs | 47.69 ms | 64.35 ms | 20,639 |

After Phase 7.2, one shard:

| Clients | Read QPS | Write rows/s | Read p95 | Read p99 | Write p50 | Write p99 | Write refusals |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 10,761 | 85,922 | 73 µs | 112 µs | 2.58 ms | 6.70 ms | 0 |
| 32 | 11,396 | 90,770 | 210 µs | 278 µs | 10.38 ms | 15.04 ms | 70 |

At eight clients that is 3.5× read throughput, 3.6× write-row throughput,
3.8× lower write p50, and 2.0× lower write p99. At 32 clients the earlier
configuration rejected most writes, so its high read QPS reflects a smaller
accepted write load; the new configuration completes 8× the write rows with
4.3× lower write p99.

Four shards, 32 clients total:

| Version | Read QPS | Write rows/s | Read p99 | Write p50 | Write p99 | Write refusals |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before | 3,014 | 22,833 | 310 µs | 41.70 ms | 99.95 ms | 466 |
| After | 12,070 | 96,412 | 207 µs | 9.52 ms | 26.48 ms | 1 |

[Raw closed-loop results](benchmarks/phase72-concurrency-m1.jsonl) ·
[pre-optimization summary](benchmarks/phase72-baseline-m1.jsonl). The baseline
run printed summary rows instead of raw samples, so it retains percentiles but
not the read p50 field.

## Sustained open-loop comparison

The Phase 7.1 fixture sends 1,300 requests/s with 80% reads and 20% writes of
32 rows each on four shards for 300 seconds. Phase 7.2 ran the identical
fixture on the same host and workload generator.

| Metric | Phase 7.1 | Phase 7.2 |
| --- | ---: | ---: |
| Read QPS | 1,037.4 | 1,040.0 |
| Write rows/s | 8,126.4 | 8,320.0 |
| Write refusals | 1,745 (2.2%) | 0 |
| Worker errors | 0 | 0 |
| Read p99 | 22.02 ms | 0.31 ms |
| Write p99 | 738.20 ms | 14.70 ms |
| Write queue p99 | 704.64 ms | 2.50 ms |

A 60-second run at twice the offered rate (2,600 requests/s) served all
traffic with zero refusals, write p99 9.4 ms, and read p99 0.09 ms. One shard
also served the 1,300 requests/s fixture with zero refusals, write p99
15.2 ms, and read p99 0.28 ms.
[Raw sustained results](benchmarks/phase72-sustained-m1.jsonl) ·
[15-second rate/shard screen](benchmarks/phase72-paced-m1.jsonl) ·
[Phase 7.1 comparison](PHASE7_OPTIMIZATION.md#sustained-four-shard-case).

## Physical shard count

Aggregate closed-loop results at four clients per shard:

| Shards | Read QPS | Write rows/s | Read p99 | Write p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 9,748–9,826 | 78,685–79,313 | 60 µs | 5.14 ms |
| 2 | 13,384–13,763 | 106,590–109,362 | 109–128 µs | 6.78–7.10 ms |
| 4 | 12,177–12,295 | 98,203–99,327 | 145 µs | 12.29–12.87 ms |
| 8 | 6,932–7,021 | 54,823–55,735 | 165–167 µs | 53.80–54.70 ms |

With eight clients per shard the pattern is the same: two shards reached
113.6–115.4k write rows/s, four reached 96.9–97.2k, and eight reached
51.6–51.7k with write p99 above 117 ms.

On this single M1 host and SSD, two physical shards maximize aggregate
throughput around 110k rows/s. Beyond that, concurrent per-shard syncs,
checkpoints, and the one-writer-per-shard threads contend for the same CPU and
device. One shard meets the sustained 1,300 requests/s target with a
sub-20 ms write p99; two to four shards provide headroom for 2,600
requests/s and for isolated tenant failures. The correct count still depends
on an explicit latency and loss objective and on the deployment device.

## Voice isolation

Four voice clients repeatedly advance and commit a turn while eight bulk
writers and eight realtime document writers saturate the same shards. Voice
work uses the priority lane and the reserved byte budget.

| Shards | Voice turns/s | Advance p99 | Commit p50 | Commit p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 5,190–6,541 | 1.11–1.15 ms | 0.35 ms | 1.14 ms |
| 4 | 836–1,025 | 3.95–4.18 ms | 2.48–2.51 ms | 3.98–4.05 ms |

With four shards, each voice client shares a shard with two bulk and two
realtime writers; a turn waits for one bounded commit group at most. The
four-shard case runs fewer writers per shard than the one-shard case, so its
aggregate turn rate is not a shard-count comparison; the latency columns are
the isolation result. Every run completed with zero errors and no voice
admission rejection.
[Raw isolation results](benchmarks/phase72-isolation-m1.jsonl).

## Correctness and validation

- The full workspace test suite passes, including all 49 RelayDB core tests
  (46 prior tests plus coalesced-commit atomicity, cached-route revocation,
  and voice-lane scheduling).
- The new coalesced path preserves request atomicity: a conflicting request in
  a group rolls back alone while sibling requests remain durable.
- Backup/restore verification now accepts the new shard schema version, and a
  new idempotent `change_retention` migration preserves pruned-history
  semantics across restart and partition relocation.
- `cargo clippy --workspace --all-targets --release -- -D warnings` passes for
  the workspace and for the research crate.

## Reproduction

Build the research binary and run the production-runtime cases:

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
lab=experiments/native-storage/target/release/examples/storage_lab
TMPDIR=/private/tmp "$lab" phase72 concurrency 1 8 3 80 2 16 4
TMPDIR=/private/tmp "$lab" phase72 concurrency 4 32 3 80 2 16 4
TMPDIR=/private/tmp "$lab" phase72 isolation 4 4 8 8 3
TMPDIR=/private/tmp "$lab" mixed runtime sqlite 4 300 0 1300 80 uniform 32 7204
```

The `concurrency` arguments are shards, clients, seconds, read percentage,
readers per shard, queue capacity, and tenants per shard. `isolation` takes
shards, voice clients, bulk clients, realtime clients, and seconds. Results are
one JSON object per case. Host, dependency versions, and scratch device are the
same as Phase 7.1: MacBook Air M1, 8 GiB RAM, macOS 27.0.1, Rust 1.95.0,
SQLite 3.54.1, APFS on an internal Apple SSD. The machine was also used for
development during portions of the run.

## Remaining work

- Repeat the sustained and voice matrices on a dedicated host and on Linux.
- Combine group commit with a qualified redb runtime adapter and cross-engine
  admission/fault tests.
- Add an open-loop admission metric for client-visible retry behavior; the
  closed loop intentionally measures overload response rather than retry
  policy.
- Evaluate bounded background checkpointing and `io_uring`/`F_NOCACHE` variants
  under a dedicated device-bandwidth measurement.
- Re-run the full 252-cell ratio, distribution, and shard cross-product. Phase
  7.2 extends the measured cells but does not replace that matrix.
