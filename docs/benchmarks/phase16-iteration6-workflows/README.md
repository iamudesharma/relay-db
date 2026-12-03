# Workflow transaction and scheduling comparison

Iteration 5 observed 384 logical transactions and 379 Native durability barriers across 32 automatic four-step workflows on four shards. Synchronization occupied 88.48% of that short window. That test used direct embedded ticks. It excluded the 250 ms server poll cadence. [Iteration 5 comparison and fingerprints](../phase16-iteration5-workflows/README.md)

Iteration 6 adds two independent, disabled-by-default options inside the existing `workflow-runtime` feature. `batch_reconciliation` keeps the fenced lease durable before execution and commits applicable dependency, completion, status, queue-index and quota changes together. Its compare-and-swap loop restages data after version conflicts while reusing the handler result. `wake_on_status` consumes only matching, system-authored committed workflow status as bounded discovery hints. The existing periodic writer-grant checks and recovery tick remain active for both options. [Workflow contract and configuration](../../DURABLE_WORKFLOWS.md#autonomous-execution)

## Correctness

The embedded regression runs the same observed diamond with and without batching on both backends, proves 11 versus eight Native logical transactions after enqueue, reopens terminal records and compares all four replay states. It rejects stale completions and verifies that each job completed under exactly one lease generation. The server tests cover scoped grants, status operation authenticity and revoked grants on both backend profiles. Existing fault tests retain recovery from expired leases, interrupted workflows, cancellation, authorization and idempotent batch and workflow operations.

| Profile | Embedded tests | Server tests |
| --- | ---: | ---: |
| Dual, embedded covers both engines | 12 passed, two child fixtures ignored | 2 passed on SQLite |
| Native-only | 12 passed, two child fixtures ignored | 2 passed on Native |

[Dual embedded log](core-dual.log) · [Native-only embedded log](core-native.log) · [Dual server log](server-dual.log) · [Native-only server log](server-native.log) · [Batched interrupted lease on both engines](batched-recovery-dual.log) · [Native-only batched interrupted lease](batched-recovery-native.log) · [Focused strict Clippy](clippy.log)

## Reproduction

The embedded comparison holds the job graph, handler, workflow count, global Native WAL mode and maximum process-wide worker slots constant. It alternates baseline order across engine and assignment counts. Each process owns a fresh root and reopens the last completed workflow in each scope after measuring. Capture records retain queue, writer stage, Native coordinator, checkpoint, acknowledgement proxy, workload latency, foreground latency and RSS. Logical file growth includes catalog and checkpoint movement. Embedded time excludes server polling and HTTP. The comparison uses a fixture-only overlay applied in a disposable copy of the source. The original runner and example retain their archived fingerprints. [Fixture overlay](benchmark-fixture.patch)

```sh
export CARGO_INCREMENTAL=0
target=target/phase16-iteration6-release
out=$(mktemp -d)
patch -p1 < docs/benchmarks/phase16-iteration6-workflows/benchmark-fixture.patch
cargo build --locked --offline --release --jobs 1 --target-dir "$target" \
  -p relay-core --features workflow-runtime,native-shared-wal --example phase16_workflow_runtime
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/workflow_runtime.py \
  "$target/release/examples/phase16_workflow_runtime" "$out" --batch-comparison
```

The server comparison uses the existing authenticated HTTP and WebSocket transports. Both paired arms enable batching, and only the wake option changes. Each scope uses an administrative writer credential and a distinct physical placement. The verifier records timestamps for creation, ready-dependency progression and terminal status. It observes delivery over an independent socket, measures foreground HTTP GET while workflows are active, and verifies the exact durable notifications after restarting. Recorded-event intervals use the committed event's wall-clock timestamp field. Observed delivery intervals additionally include transport and driver scheduling from enqueue acknowledgement. Both metrics differ from direct in-process tick timing.

```sh
target=target/phase16-iteration6-release
out=$(mktemp -d)
cargo build --locked --offline --release --jobs 1 --target-dir "$target" \
  -p relay-cli --features workflow-runtime,remote-durable-workflows,native-shared-wal
PYTHONDONTWRITEBYTECODE=1 sdks/python/.venv/bin/python scripts/phase16/workflow_server_timing.py \
  "$target/release/relaydb" native poll 4 "$out/native-poll-4" --rounds 2
PYTHONDONTWRITEBYTECODE=1 sdks/python/.venv/bin/python scripts/phase16/workflow_server_timing.py \
  "$target/release/relaydb" native wake 4 "$out/native-wake-4" --rounds 2
```

## Embedded comparison

All twelve local arms completed 32 workflows each, totaling 1,536 jobs. All arms recovered the last completed workflow in each scope. The compared configurations used the same release executable and process-wide worker permit limit. The measurements ran one arm at a time. [Per-arm records and process resources](matrix/matrix.json) · [Timing ledger](timing.status) · [Host before](host-before.log) · [Host after](host-after.log)

| Backend | Active shards | Default / batched jobs/s | Default / batched workflow p95 (ms) | Default / batched foreground GET p95 (ms) | Default / batched peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 741.58 / 555.40 | 9.00 / 17.49 | 0.589 / 4.808 | 9.88 / 10.16 |
| SQLite | 4 | 877.04 / 978.00 | 37.66 / 44.24 | 0.064 / 0.072 | 13.17 / 13.09 |
| SQLite | 8 | 901.19 / 996.62 | 69.61 / 71.03 | 0.079 / 0.070 | 17.00 / 17.20 |
| Native | 1 | 63.51 / 68.75 | 70.90 / 103.49 | 0.086 / 0.115 | 8.36 / 8.28 |
| Native | 4 | 67.30 / 84.16 | 378.57 / 316.01 | 0.310 / 0.192 | 9.66 / 9.92 |
| Native | 8 | 40.30 / 84.09 | 1,597.45 / 631.49 | 0.314 / 0.293 | 10.86 / 10.56 |

| Native shards | Default / batched logical transactions | Default / batched barriers | Default / batched mean sync (ms) | Default / batched sync occupancy | Default / batched appended WAL (bytes) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 384 / 288 | 384 / 288 | 4.48 / 5.41 | 85.29% / 83.72% | 7,878,728 / 6,738,168 |
| 4 | 384 / 288 | 380 / 285 | 4.46 / 4.54 | 89.10% / 85.12% | 7,374,144 / 6,200,496 |
| 8 | 384 / 288 | 375 / 283 | 7.82 / 4.39 | 92.35% / 81.58% | 6,753,744 / 5,609,048 |

In the four-shard Native comparison, cumulative write preparation was 30.61 / 26.34 ms, transaction staging was 14.91 / 12.51 ms, WAL append was 46.65 / 32.74 ms and writer-domain queue wait was 516.69 / 131.80 ms. The default and batched arms spent 1,694.53 / 1,294.59 ms in synchronization and measured zero coordinator checkpoint time. Raw data retain the writer acknowledgement and wait histograms, per-shard publication and preparation, and logical bytes by record category. The counters cover aggregate staging and do not isolate each dependency calculation or completion receipt's CPU cost. [Native default](matrix/native-automatic-4.json) · [Native batched](matrix/native-batched-4.json)

Batching reliably removed three logical write transitions per completed diamond in this fixture. Timings use one repetition per condition. In particular, the Native eight-shard default arm had longer mean synchronization than its batched arm and the one-shard Native workflow p95 rose despite less write work. SQLite one-shard throughput and foreground p95 also regressed. The process-wide built-in handler permit was unchanged and the observed overload counts in concurrent embedded arms include retried refusals. The results leave a sustained throughput claim and a general default change unqualified.

## Configured server timing

All eight loopback arms completed and recovered 40 workflows, 160 jobs and 160 exact ordered workflow-status events in total. Every comparison used the same frozen dual release and matching batching configuration. There are two workflows per scope. The maximum describes the observed samples, with eight workflows in a four-scope arm. All times start at durable enqueue acknowledgement and end at receipt of a WebSocket update.

| Backend | Active scopes | Poll / wake max first progress (ms) | Poll / wake max terminal status (ms) | Poll / wake foreground GET p95 (ms) | Poll / wake peak sampled RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 500.35 / 105.22 | 2,002.25 / 997.18 | 4.61 / 2.44 | 17.44 / 17.59 |
| SQLite | 4 | 2,002.53 / 108.03 | 8,001.04 / 3,998.67 | 2.90 / 3.53 | 21.89 / 22.38 |
| Native | 1 | 493.36 / 107.69 | 1,992.16 / 988.04 | 4.56 / 3.50 | 15.92 / 16.12 |
| Native | 4 | 1,992.84 / 109.65 | 7,991.76 / 3,993.68 | 4.00 / 2.96 | 17.95 / 18.27 |

The server round-robin poll gives a scope a tick every 250 ms times the number of configured scopes. A tick can also wrap a discovery cursor without executing a step. Optional status wakeups reduce some of those waits. Dependencies that emit no observed status can still wait for a poll, so the measured terminal latency remains substantially greater than first progress. SQLite wake with four scopes recorded a single 54.43 ms foreground GET maximum. Native event timestamps in this fixture have one-second granularity and the table uses independent monotonic client timing. The host had 13,129 MiB of swap already in use at the beginning and its swap-out count remained unchanged. The captures support the bounded option and leave mixed real voice interference and dedicated capacity open. [Native poll](server/native-poll-4/summary.json) · [Native wake](server/native-wake-4/summary.json) · [SQLite poll](server/sqlite-poll-4/summary.json) · [SQLite wake](server/sqlite-wake-4/summary.json)

[Source and executable fingerprints](source-fingerprints.json) · [Capture hashes](captures.sha256)
