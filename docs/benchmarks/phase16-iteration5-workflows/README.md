# Autonomous workflow runtime

The focused dual and Native-only suites exercise automatic progression, competition between scheduler callers, delayed roots, lease recovery, one-shot and recurring schedules, coalesced missed slots, pause and cancel, status replay, terminal payload retirement and authorized scope boundaries. The prior job and workflow suites also cover process interruption, backup, tenant purge and idempotent replay. [Runtime and retention contract](../../DURABLE_WORKFLOWS.md)

## Focused verification

```sh
cargo test --locked --offline -p relay-core \
  --features workflow-runtime,native-shared-wal \
  --test autonomous_workflows --test durable_workflows --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features workflow-runtime,native-shared-wal \
  --test autonomous_workflows --test durable_workflows --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-server \
  --features workflow-runtime,native-shared-wal --lib workflow_runtime -- --test-threads=1
```

The dual and Native-only runs each passed two autonomous tests, six job tests and three existing workflow tests. The dual test functions exercise both configured backends. An initial server-test build used the wrong field name on the issued credential fixture. The final test references the issued ID. [Dual run](core-dual-final.log) · [Native-only run](core-native-only.log) · [Server test](server-final.log) · [Strict Clippy for the fixture](clippy.log)

The audited replay fixture asserts that ordinary documents sharing the reserved status topic and workflow ID still carry their ordinary document operation. It also verifies standalone terminal compaction, idempotent claim receipt replay after compaction and active payload retention. The saturated-quota unit fixture checks that a refused schedule leaves its durable state unchanged and allows an already admitted workflow to complete. [Replay and retention audit](status-auth-audit.log) · [SQLite quota control](saturated-quota.log) · [Native quota control](saturated-quota-native.log)

## Timing method and reproduction

Each arm creates a fresh database and drives the same four-job workflow with one root, two branches and one join. Both modes execute the same built-in verifier. The manual driver invokes the normal durable worker, stores its explicit claim receipts and advances the workflow after each handler. The automatic driver calls the bounded tick, reconciles dependencies and recovers work by durable lease generation. Each worker gets its own tenant and physical shard. A four-shard arm keeps the same total number of measured workflows as its one-shard control. The existing process-wide handler permit remains in force and all retries consume measured time. Both arms use the existing durable transition transactions. The shutdown and reopen phase verifies terminal state again for the last workflow in each scope.

The fixture records each enqueue, handled and empty tick, explicit worker and reconciliation call, complete workflow, and foreground GET tail. It also records Native transaction and barrier counts, queue and acknowledgement histograms, scheduler dwell, synchronization, checkpoint and preparation times, and logical file growth. The runner captures a fingerprint and child peak RSS for every arm. Run the matrix serially on an otherwise idle host. Its embedded ticks run immediately and exclude the server's configured 250 ms polling interval. The archived Iteration 4 matrix used simulated completion with batching, so it has a separate timing boundary. [Archived manual evidence](../phase16-iteration4-workflows/README.md)

```sh
cargo build --locked --offline --release -p relay-core \
  --features workflow-runtime,native-shared-wal --example phase16_workflow_runtime
python3 scripts/phase16/workflow_runtime.py \
  target/release/examples/phase16_workflow_runtime /tmp/relaydb-workflow-runtime --cycles 32
```

## Frozen local timing matrix

The eight arms ran serially on macOS 27.2.1 arm64 from 14:23:23 to 14:23:38 UTC on 2026-12-02. One-minute host load averaged 2.89–3.30 at the arm boundaries. The executable SHA-256 was `35b7689cf4e479e411d0253f47205c3efb812c0a9d9442763a7ed02e7df5c8dc`. Each arm completed 32 workflows and 128 built-in jobs. The last workflow in every scope was terminal after reopening. [Matrix results](matrix/matrix.json) · [Frozen build](../phase16-parallel-iteration5/verification/release-workflow-final.log)

| Backend | Driver | Shards | Jobs/s | Workflow p95 (ms) | Handled tick p95 (ms) | Mixed GET p95 (ms) | Peak RSS (MiB) | Retried overloads |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | Manual | 1 | 1,028.36 | 6.79 | — | 0.199 | 9.97 | 0 |
| Native global WAL | Automatic | 1 | 49.77 | 139.89 | 35.55 | 0.096 | 8.44 | 0 |
| SQLite WAL/FULL | Automatic | 1 | 985.12 | 4.94 | 1.17 | 0.062 | 9.88 | 0 |
| Native global WAL | Manual | 1 | 64.00 | 69.72 | — | 0.124 | 8.50 | 0 |
| Native global WAL | Manual | 4 | 71.15 | 359.05 | — | 0.155 | 9.39 | 1,683 |
| SQLite WAL/FULL | Automatic | 4 | 487.37 | 62.81 | 7.70 | 0.090 | 13.30 | 216 |
| Native global WAL | Automatic | 4 | 69.78 | 348.50 | 23.18 | 0.248 | 9.66 | 1,376 |
| SQLite WAL/FULL | Manual | 4 | 950.01 | 58.30 | — | 0.064 | 13.23 | 139 |

| Native driver | Shards | Transactions | Barriers | Mean sync (ms) | Sync share of window | Serialized coordinator share |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Manual | 1 | 384 | 384 | 4.50 | 86.31% | 89.22% |
| Automatic | 1 | 384 | 384 | 5.90 | 88.14% | 90.37% |
| Manual | 4 | 384 | 375 | 4.39 | 91.43% | 94.15% |
| Automatic | 4 | 384 | 379 | 4.28 | 88.48% | 92.27% |

All overloads were retried within the measured duration. There were zero conflicts. Four independent callers shared a single built-in worker permit, and the fixture records overload outcomes without attribution to the individual resource for each rejection. Automatic one-shard arms recorded 270 empty ticks, against 108 in the four-shard arms. Empty tick p95 ranged from 0.09 to 0.55 ms. The short four-shard SQLite automatic arm had a mixed GET p99 of 11.18 ms from 74 samples. [Per-tick samples](matrix/sqlite-automatic-4.json) · [Native four-shard samples and storage counters](matrix/native-automatic-4.json)

Both Native drivers used the same number of durable transactions. Native single-shard synchronization was longer in the automatic arm during this run. The matrix uses one repetition per condition, so the throughput difference cannot be attributed to the scheduler independently of storage variation. Concurrent four-shard callers obtained little barrier grouping in this fixture. Embedded polling, the shared worker permit and the short sample constrain the capacity conclusions. This is a local diagnostic for the existing durability profiles and supplies no evidence of power-loss equivalence.
