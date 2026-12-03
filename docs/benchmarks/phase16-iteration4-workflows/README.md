# Iteration 4 durable workflows

The workflow fixture drives the same four simulated jobs through three waves on one authenticated tenant and shard. The first wave has one root, the second has two independent branches, and the last joins both. Both arms use `claim_many` and `complete_many` per wave. The manual control enqueues each wave after its predecessor finishes. The workflow arm stores its entire plan up front, then uses `workflow_advance` between waves and after the final completion. Each cycle has nine successful transition transactions in the manual control and ten in the workflow arm. Each mode uses a fresh temporary root with eight untimed warmup cycles. The fixture times embedded operation and complete-cycle latency. It records logical file length, Native WAL and memory counters, and reopen with terminal inspection. The workload uses simulated completions and issues no external calls.

```sh
target_dir=target/phase16-iteration4-dual
cargo build --locked --offline --release --target-dir "$target_dir" \
  -p relay-core --features durable-workflows,native-shared-wal \
  --example phase16_workflows
bin="$target_dir/release/examples/phase16_workflows"
"$bin" sqlite manual 64
"$bin" sqlite workflow 64
"$bin" native workflow 64
"$bin" native manual 64
```

The correctness fixture concurrently retries the same enqueue and advancement, kills a separate worker after a committed root completion, resumes both branches, and checks the converged workflow after backup and restore. It also verifies exactly one public replay event for the attached document after the recovered workflow and replayed enqueue. Further tests cover cycle and bound rejection, a failed attached mutation, retry exhaustion, descendant cancellation, lease fencing, scoped denial and tenant purge. These tests use disposable roots on both engines. Each timed arm runs in a fresh process and includes a graceful reopen. The correctness fixture separately verifies abrupt child loss.

```sh
cargo test --locked --offline -p relay-core --features durable-workflows,native-shared-wal \
  --test durable_workflows --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features durable-workflows,native-shared-wal --test durable_workflows \
  --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-cli --features durable-workflows \
  --test durable_jobs -- --test-threads=1
cargo test --locked --offline -p relay-cli --features durable-jobs \
  --test durable_jobs -- --test-threads=1
```

Both core profiles passed three workflow and six job tests. Their two isolated
worker child entry points are marked ignored for direct test discovery and are
invoked by the process-loss tests. The CLI tests passed under both feature
profiles. They exercised capability discovery, authorized workflow progression,
prohibited credentials and the disabled-workflow error.
[Dual backend](dual-focused.log) · [Native-only](native-only.log) · [CLI enabled](cli-enabled.log) · [CLI disabled](cli-disabled.log) · [Strict Clippy](clippy.log)

## Local measurements

All four arms completed all 64 measured cycles and 256 jobs on the same
frozen Apple Silicon executable. Each arm reopened its store and verified
its last terminal result. The run used SQLite WAL/FULL and Native shared WAL.
The reported p95 values use whole-cycle wall time and include all three waves.
Peak RSS uses the operating system's process maximum and includes startup,
warmup and reopen. [Executable hash](executable.sha256) · [Raw arm metadata](summary.json)

| Backend and arm | Completed jobs/s | Cycle p95 | Cycle p99 | Advance p95 | Peak RSS | Reopen and terminal check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite manual | 1,663.92 | 3.78 ms | 6.42 ms | — | 10.28 MiB | 4.77 ms |
| SQLite workflow | 1,569.11 | 3.69 ms | 4.13 ms | 0.31 ms | 10.53 MiB | 4.14 ms |
| Native manual | 82.16 | 60.70 ms | 76.22 ms | — | 8.83 MiB | 67.36 ms |
| Native workflow | 72.30 | 64.94 ms | 93.83 ms | 6.91 ms | 9.36 MiB | 32.68 ms |

Workflow throughput was 5.7% lower on SQLite and 12.0% lower on Native in this
isolated one-worker fixture. Native incremented its shared-WAL barrier count
by 576 in manual mode and 640 in workflow mode, matching one barrier per
transition. Mean synchronization time was 4.53 ms and 4.51 ms respectively.
The workflow arm crossed a Native checkpoint, reporting 20.78 ms of
checkpoint processing and a 2.99 MiB logical file-length increase. The manual
arm recorded no checkpoint and a 13.37 MiB file-length increase. These deltas
describe retained file length at the observation points. Matched storage
traffic attribution needs separate checkpoint-controlled repeats. SQLite
showed a 3.36 MiB and a 3.23 MiB logical increase. No arm recorded new host
swap-outs. [SQLite manual](sqlite-manual.json) · [SQLite workflow](sqlite-workflow.json) · [Native manual](native-manual.json) · [Native workflow](native-workflow.json)

The initial manual preflight completed its jobs, then the `time -l` wrapper
failed to read macOS `kern.clockrate` under the sandbox. The matched set used
direct subprocesses and `wait4` for resource capture. This set measures short
single-tenant embedded scheduling and persistence. Foreground interference,
other concurrency levels and hardware durability require their own evidence.
[Preflight wrapper error](preflight-sqlite-manual.time.log)
