# Iteration 3 durable-job batches

The existing opt-in job store now supports atomic enqueue, claim, renewal and
completion for batches of up to eight members in one authorized collection.
The public single-job requests and their stored receipts remain available.
Native durability, existing on-disk job records, scoped admission slots and
SQLite WAL/FULL defaults retain their existing behavior. [Job contract](../../DURABLE_JOBS.md)

## Correctness evidence

The locked dual integration suite passed six tests on each of SQLite WAL/FULL
and Native shared WAL. The corresponding Native-only suite also passed six.
The batch cases exercise duplicate IDs, changed enqueue identity, quota-backed
atomic writes, exact renewed lease replay, due ordering, future jobs, distinct
concurrent claims, stale lease failure and unrelated credential and tenant
denial. The process-kill fixture reopened and recovered every member of an
acknowledged batch. The older single-worker crash and backup/purge tests also
passed. The ignored test is the child fixture executed by the restart tests.
[Dual](core-dual-complete.log) · [Native-only](core-native-only.log)

Both focused CLI cases passed, including an eight-job request with 4,000-byte
payloads, scoped denial and the existing local built-in worker. Strict Clippy
passed for the job integration and example targets. A default-build CLI case
verified explicit feature refusal. The initial build log
records an unrelated concurrent shared-source compilation failure while the
new snapshot return type was being integrated. [CLI](cli.log) · [Disabled feature](cli-disabled.log) · [Clippy](clippy-core.log) · [Initial build](core-dual.log)

## Reproduction and scope

From the repository root, verify the tests, then run the release workload with
no concurrent compilation or benchmark. The runner refuses an arm when its
preflight sees a known compiler or RelayDB process. It records both host
samples, the frozen executable hash, per-operation timing and process CPU,
RSS and block operation counters. Use a new capture directory for each run.

```sh
cargo test --locked --offline -p relay-core \
  --features durable-jobs,native-shared-wal --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features durable-jobs,native-shared-wal --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-cli \
  --features durable-jobs,native-shared-wal --test durable_jobs -- --test-threads=1
cargo clippy --locked --offline -p relay-core --features durable-jobs,native-shared-wal \
  --test durable_jobs --example phase16_jobs -- -D warnings
cargo build --locked --offline --release -p relay-core \
  --features durable-jobs,native-shared-wal --example phase16_jobs
python3 scripts/phase16/bench_job_batches.py \
  target/release/examples/phase16_jobs docs/benchmarks/phase16-iteration3-jobs/runs
```

The primary matrix uses 256 jobs per arm, batch sizes of 1, 4 and 8,
1/2/4/8/16 offered workers, and one or four configured shards. Workers have
separate queues within authorized tenants. The fixture records actual shard routing.
The benchmark performs four state transitions per job, including renewal.
The archived Iteration 2 fixture has three and remains a separate result.
The original driver still matches the earlier source digest inside its frozen
archive, and its previous executable matches the earlier fingerprint.
Batch sizes 16, 32 and 64 exceed the current eight-job API limit. The workload
uses existing write admission. Clients record `OVERLOADED` and retry with the
same request after a bounded delay. Write outcome errors still fail the arm.
Each arm also verifies scheduled claim, cancellation and reclaim. The isolated
expiry probe runs outside the timed worker interval. The foreground workload
is an authenticated embedded GET on the same runtime.
[Iteration 2 capture](../phase16-durable-jobs/README.md) · [Frozen source](../phase16-parallel-iteration2/source/source.tar.gz)

The workload compares SQLite WAL/FULL and Native global shared WAL as
implemented. The timing comparison leaves physical durability equivalence
unqualified. Shared-WAL and writer phase counters are cumulative deltas, with
separate groups, transactions, barriers, append time, sync time, dwell, shard
execution and queue histograms in the raw output. Index pointer, quota and
claim receipt writes are counted in primary document bytes. Job records remain
outside ordinary document event emission. Logical file sizes include retained
WAL and remain distinct from physical device traffic. This local embedded
workload leaves same-queue sustained contention, application-side worker
effects, foreground voice isolation and dedicated release acceptance open.

## Measured results

All 60 serial arms completed 256 jobs each, totaling 15,360 completed jobs and
61,440 acknowledged logical job transitions. Every arm passed its cancellation,
expired lease reclaim and old-generation fencing probes. No arm exhausted retry
limits. The local Apple Silicon host recorded 1,034 intervening swap-ins and
zero swap-outs across measured process windows. [Process accounting](runs/processes.jsonl)

| Engine and layout | Batch | Jobs/s | Job transitions/s | Enqueue / claim / renew / complete p95 (ms) | Native shared barriers | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| SQLite, one worker and shard | 1 | 1,071.21 | 4,284.83 | 0.30 / 0.47 / 0.27 / 0.27 | — | 10.31 |
| SQLite, one worker and shard | 4 | 2,096.93 | 8,387.72 | 0.82 / 1.48 / 0.66 / 0.70 | — | 11.00 |
| SQLite, one worker and shard | 8 | 2,907.05 | 11,628.20 | 0.98 / 1.00 / 2.32 / 0.81 | — | 11.22 |
| Native, one worker and shard | 1 | 48.59 | 194.38 | 7.01 / 8.52 / 6.11 / 6.58 | 1,024 | 9.59 |
| Native, one worker and shard | 4 | 168.16 | 672.64 | 10.59 / 9.33 / 12.02 / 11.15 | 256 | 9.33 |
| Native, one worker and shard | 8 | 343.46 | 1,373.85 | 6.53 / 6.63 / 7.17 / 7.61 | 128 | 9.64 |
| Native, four workers, one shard | 8 | 622.71 | 2,490.82 | 13.49 / 14.43 / 19.83 / 14.00 | 64 | 10.56 |
| Native, four workers and active shards | 8 | 781.45 | 3,125.80 | 12.88 / 10.52 / 13.32 / 10.96 | 64 | 11.77 |

Latency percentiles refer to acknowledged calls and include client retry delay
where applicable. The final percentile and per-arm totals are in the raw data.
Runtime admission limits and sample caps remained fixed. [All arm summaries](runs/summary.json)

In the Native single-worker baseline, the shared coordinator averaged 4.49 ms
of sync and 0.119 ms of append per barrier. Mean shard preparation was 0.083 ms
per accepted call. Mean shared coordinator dwell and queue wait were 0.001 and
0.013 ms per barrier. The shard writer's p95 queue bucket ended at 50 µs. These
counters place most of the measured commit time in durable synchronization in
this fixture. The matched SQLite fixture recorded 0.469 ms
claim p95 and a writer queue p95 bucket at 10 µs. Comparable physical SQLite
sync timing remains unmeasured in this driver.
[Native baseline phases](runs/native-b1-w1-s1.jsonl) · [SQLite baseline](runs/sqlite-b1-w1-s1.jsonl)

Eight-job writes cut single-worker Native shared log transactions and barriers
from 1,024 to 128. Shared WAL appends fell from 20.09 to 5.77 MB. Authoritative
primary bytes fell from 1.52 to 1.42 MB, which includes job indexes, quota and
receipts. Native event-head and revision bookkeeping each fell from 27,648 to
3,456 bytes. Ordinary document events remain suppressed for internal job records.
Single-worker logical file growth was 4.44 MB Native and 5.39 MB SQLite in the
single-job arms, and 5.77 MB Native and 5.21 MB SQLite at batch 8. The Native
single-job arm checkpointed during the timed run, which reduced its retained
WAL length. Logical file growth and cumulative appends describe different
boundaries. The release probes keep those counters separate.
[Native batch 8 phases and storage](runs/native-b8-w1-s1.jsonl)

Four Native workers on four active shards used 128 shard transactions in 64
shared barriers, with mixed foreground GET p95 of 0.512 ms and peak Native
reservations of 93.72 MiB. The eight- and sixteen-worker controls reached 508.46
and 540.61 jobs/s, while enqueue p95 rose above 320 ms and client retries
reached 353 and 1,046. The existing job admission limits remain in force. These
short embedded trials leave maximum queue capacity and sustained voice
isolation open. [Four-shard phases](runs/native-b8-w4-s4.jsonl) · [Eight workers](runs/native-b8-w8-s4.jsonl) · [Sixteen workers](runs/native-b8-w16-s4.jsonl)
