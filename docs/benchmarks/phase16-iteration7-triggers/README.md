# Durable workflow trigger verification

The fixtures run against disposable SQLite WAL/FULL and Native global WAL roots. They exercise a committed selected document, a genuine terminal workflow status, and a durable voice turn finalization. Competing runtime ticks enqueue one workflow for one event. Restart preserves both the checkpoint and the resulting workflow. Registration replay retains its original cursor and a changed definition with the same key is refused.

The fixture tests maliciously similar document labels, a foreign tenant, a prohibited reader write, a restricted collection, a paused trigger, a duplicate committed write, an expired retained cursor and explicit gap recovery. A Native and SQLite quota fault verifies the durable retry deadline survives reopen while the original cursor stays pinned. The generated workflows are silent and use built-in Verify jobs.

The transport fixture binds a disposable loopback port and starts the existing workflow runtime with trigger processing enabled. It uses independent reader and writer credentials and tests autonomous dispatch plus capability discovery. Disabled builds return HTTP 501 for the trigger command. This is a bounded functional verification, and it leaves throughput and external effects unqualified.

## Results

| Verification | Result |
| --- | --- |
| Core with SQLite and Native | Three tests passed, including the separate 16-definition quota guard after a normal job quota write. [Log](final-dual.log) |
| Native-only core | The same three tests passed. [Log](final-native-only.log) |
| Durable backoff | One test exercised quota refusal, an unchanged cursor across reopen and successful work after capacity returned on both engines. [Log](final-backoff.log) |
| Configured HTTP | The dual fixture passed scoped authorization, capability discovery and scheduler dispatch for both engines. [Log](final-server-dual.log) |
| Disabled HTTP | The same command returned HTTP 501 on the default build. [Log](final-server-disabled.log) |
| Strict Clippy | The final selected core, server and CLI targets passed. The initial test selector lint and corrected runs are retained. [Final log](final-clippy.log) · [Initial lint](clippy.log) |

[Exit ledger](status.txt) · [Capture checksums](captures.sha256) · [Test executable fingerprints](test-executables.sha256)

## Reproduce

```sh
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
cargo test --locked --offline --jobs 1 -p relay-core \
  --features workflow-event-triggers,native-shared-wal --test workflow_triggers -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-core \
  --features workflow-event-triggers,native-shared-wal --lib \
  trigger_backoff_preserves_the_cursor_until_capacity_returns -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-core --no-default-features \
  --features workflow-event-triggers,native-shared-wal --test workflow_triggers -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-server \
  --features workflow-event-triggers,native-shared-wal --test workflow_triggers -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-server --test workflow_triggers -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-core -p relay-server -p relay-cli \
  --features relay-cli/workflow-event-triggers,relay-cli/native-shared-wal --all-targets -- -D warnings
```

[Trigger and deployment contract](../../WORKFLOW_EVENT_TRIGGERS.md)
