# Agent checkpoints and exact numeric materialization

The agent checkpoint fixture exercises the same durable state transitions on
SQLite WAL/FULL and Native. Duplicate progress writes converge on one version.
Recovery opens the existing root and resumes from the last committed step after
credential rotation. The fixture verifies collection, tenant and principal
checks, atomic handoff, cancellation, tenant purge and archive restore.
[Contract](../../AGENT_TASK_CHECKPOINTS.md)

The pinned SQLite and Native-only package binaries exposed the experimental
capability, rejected a scoped reader's write with `FORBIDDEN` and returned the
same checkpoint from a new CLI process. Each run used an initialized,
temporary data directory. [Packaged CLI smoke](cli-smoke-initialized.jsonl)
· [Smoke driver](cli-smoke.py)

The first all-feature debug fixture overflowed the test thread's stack. The
same binary passed with a temporary larger stack during diagnosis. Moving the
fixture's durable-job futures out of its stack frame fixed the default-stack
test, including the resumed workflow step and concurrent duplicate writes.
[Original failure](checkpoint-default-stack-before.log) ·
[Diagnostic run](checkpoint-diagnostic-stack.log) ·
[Normal-stack rerun](checkpoint-default-stack-after.log)

Numeric materialization now supports bounded integer contributions in grouped
and ungrouped aggregates. Replay deduplicates changed IDs, replaces the covered
contributions and assembles COUNT, SUM, MIN, MAX and AVG from the persisted
compact membership. The fixture tests predicate and group changes, negative
values, missing and null fields, duplicate mutations, reopening, and
fallbacks for both fractional operands and an intermediate sum outside the
exact Float64 integer range. Existing publication CAS and replay-gap checks
cover concurrent refresh and retention loss.

The initial integrated test found loss in the persisted full-rebuild result.
The locked JSON parser converted the exact serialized Float64 sum
`9007199254740991.0` to `9007199254740990.0` on decode. The replacement
preserves the bits of floats in private query definitions, cached group keys and
stored results. The public result still carries the same JSON numeric fields.
Current builds can read the earlier private format. The initial untimed
executable identity and standalone parser reproduction are retained here.
All seven optimized materialization tests passed after the fix on the matched
SQLite and Native configurations. [Focused test output](numeric-focused-tests.log)

## Local numeric benchmark

The four arms ran serially against the [frozen executable](executable-exact.sha256).
Each live, full-rebuild and incremental mode ran 24 samples with the first
four treated as warmups. All 288 sampled results matched live execution.
Reported latencies are nearest-rank p95 in milliseconds.

| Backend | Corpus | Changed rows | Live query | Full refresh | Incremental refresh | Incremental stored read | Process peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| SQLite WAL/FULL | 1,024 | 1 | 1.213 | 4.679 | 1.493 | 0.109 | 10.78 MiB |
| Native | 1,024 | 1 | 3.212 | 17.512 | 8.639 | 0.119 | 9.19 MiB |
| Native | 10,000 | 16 | 2.257 | 17.540 | 8.321 | 0.139 | 16.92 MiB |
| SQLite WAL/FULL | 10,000 | 16 | 0.985 | 1.461 | 2.235 | 0.177 | 10.83 MiB |

Both larger-corpus arms covered the same 1,024-ID interval. SQLite's
incremental refresh was slower than its full refresh in the 16-mutation arm.
The local macOS host started each arm with a one-minute load average of
approximately 4.43–4.63 and reported approximately 11.6 GiB of swap usage.
The process recorder observed no known compiler or competing benchmark
processes before the arms. These measurements cover the embedded fixture.
They leave sustained load and physical I/O qualification open.
[Raw rows and host records](timing/) · [Summary](timing/summary.json)

## Reproduction

```sh
cargo test --locked --offline -p relay-core --features agent-task-checkpoints,materialized-queries,native-shared-wal --test agent_task_checkpoints
cargo test --locked --offline -p relay-core --features agent-task-checkpoints,materialized-queries,native-shared-wal --lib materialized_query
cargo test --locked --offline -p relay-server --features agent-task-checkpoints,remote-durable-workflows,native-shared-wal --test workflow_triggers authenticated_agent_task_checkpoint_capability_and_scope
cargo build --locked --offline --release -p relay-core --features materialized-queries,native-shared-wal --example phase16_incremental_aggregate
target/release/examples/phase16_incremental_aggregate sqlite numeric 1024 1
target/release/examples/phase16_incremental_aggregate native numeric 1024 1
target/release/examples/phase16_incremental_aggregate native numeric 10000 16
target/release/examples/phase16_incremental_aggregate sqlite numeric 10000 16
```

Run `scripts/phase16/bench_numeric_materialization.py <frozen-executable> <new-output-directory>`
to reproduce the serial ordering, host captures, child statuses and reductions.

The integer path retains the existing 24 KiB membership and 64-event replay
bounds. Its aggregate work scans the covered in-memory projections after loading
only changed source records. The 10,000-document control evaluates a bounded
1,024-ID interval inside the larger collection. A whole collection at that size
exceeds the existing 4,096-source-row contract.
