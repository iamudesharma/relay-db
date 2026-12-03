# Experimental durable-job verification

The jobs feature uses the existing authenticated partition transactions on SQLite WAL/FULL and Native. The focused test file runs the same lifecycle assertions on each backend available in the build. The isolated child fixture is launched by its parent test, which terminates the worker after an acknowledged lease and reopens the root to reclaim it. The feature-disabled CLI test verifies explicit capability discovery and refusal.

| Scope | Evidence |
| --- | --- |
| Core dual backend | Three tests passed on both SQLite and Native. [Final log](core-dual-final.log) |
| Core SQLite-free Native | Three tests passed on Native. [Log](core-native-only.log) |
| Durable count and byte budget boundaries | One focused test passed. [Log](core-quota.log) |
| CLI with jobs enabled | Capability, scoped write denial, and local worker tests passed. [Log](cli.log) |
| CLI with jobs disabled | No-enabled-feature discovery and explicit unsupported response passed. [Log](cli-disabled.log) |
| Strict altered core target Clippy | Passed against the focused integration sources and benchmark example. The earlier integrated worker-size lint is preserved. [Final log](clippy-final.log) · [Earlier attempt](clippy.log) |
| Strict CLI Clippy | Passed with jobs and both storage backends compiled. [Log](cli-clippy.log) |

The tests also cover competing claims, idempotent enqueue and replay, credential fencing, renewal, stale completion, cancellation, exhaustion, targeted shared-memory expiry, backup restore and tenant purge. This qualifies the initial local lifecycle. Long-running acceptance, operator retention, live dedicated resource isolation and production gates remain open. [Durable contract](../../DURABLE_JOBS.md)

## Serial local measurements

Both arms completed 256 of 256 simulated jobs on one authenticated partition. Each sample represents an enqueue, a single-owner claim and a completion as separate durable transitions. SQLite used WAL/FULL. Native used its shared durable WAL on the one-shard fixture. The embedded client issued jobs sequentially while a separate paced foreground GET ran against the same shard. Both host boundaries showed zero compiler or runtime processes and the same swap-out count. [Frozen example](candidate.sha256) · [Shared-host preflight](host-before.log) · [SQLite postflight](host-after-sqlite.log) · [Native postflight](host-after-native.log)

| Metric | SQLite | Native |
| --- | ---: | ---: |
| Completed jobs/s | 1,171.06 | 66.41 |
| Enqueue p95 | 0.516 ms | 7.410 ms |
| Claim p95 | 0.659 ms | 6.832 ms |
| Complete p95 | 0.484 ms | 7.685 ms |
| Schedule-to-claim p95 | 1 ms | 14 ms |
| First reclaim after expiry | 1.154 ms | 9.561 ms |
| Quiet foreground GET p95, 128 samples each | 0.183 ms | 0.070 ms |
| Mixed foreground GET p95, 88 SQLite and 1,500 Native samples | 0.194 ms | 0.090 ms |
| Peak process RSS | 10.16 MiB | 8.45 MiB |
| Logical live-file increase before close | 5,389,736 bytes | 15,389,364 bytes |

The workload records three commits per simulated job. These figures cover a local single-worker fixture and different backend durability paths. The file sizes include active WAL and measure logical growth within the window. Native peak total reservations were 25,759,028 bytes, separate from process RSS. Queued write reservations were zero at the final snapshot. The lease-recovery fixture observed generation two on both backends. [SQLite raw latency samples](sqlite.jsonl) · [Native raw latency samples](native.jsonl) · [SQLite process resources](sqlite-resource.json) · [Native process resources](native-resource.json)

## Reproduction

```sh
export CARGO_TARGET_DIR=target/iteration2-jobs
cargo test --locked --offline --jobs 2 -p relay-core \
  --features durable-jobs,native-multimodel,native-shared-wal --test durable_jobs \
  -- --test-threads=1
cargo test --locked --offline --jobs 2 -p relay-core --no-default-features \
  --features durable-jobs,native-multimodel,native-shared-wal --test durable_jobs \
  -- --test-threads=1
cargo test --locked --offline --jobs 2 -p relay-cli \
  --features durable-jobs,graph,native-shared-wal --test durable_jobs
cargo test --locked --offline --jobs 2 -p relay-cli --test durable_jobs
cargo build --locked --offline --jobs 2 --release -p relay-core \
  --features durable-jobs,native-multimodel,native-shared-wal --example phase16_jobs
```

Run the frozen example once per backend without overlapping other builds or timed workloads. It measures one enqueue, claim and completion per job under an independent authenticated foreground GET. A quiet GET phase precedes the mix. The example reports the lifecycle latencies, queue-to-claim lateness, raw samples, logical live-file growth, Native reservations, and the time to reclaim an expired lease. The executor performs simulated effects in this diagnostic. The worker integration test separately verifies the built-in digest and shared-memory expiry handlers.

```sh
"$CARGO_TARGET_DIR/release/examples/phase16_jobs" sqlite 256
"$CARGO_TARGET_DIR/release/examples/phase16_jobs" native 256
```

The integrated measurement used `target/phase16-iteration2-dual/release/examples/phase16_jobs`. Record peak RSS and process CPU through one child process resource sample per arm. The captured macOS resource records use `wait4` and report peak RSS in bytes. Sample load, compiler activity and swap before and after each arm. [Integrated source archive](../phase16-parallel-iteration2/source/source.json)
