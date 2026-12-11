# Iteration 9 automatic fenced voice expiry

The existing persistent-expiry scheduler can opt into expired database voice-session discovery. Each tick selects one configured scope and examines at most 16 primary keys. It attempts a maximum of four fenced terminal transitions in the bulk writer queue. The session and reserved outbox event commit together. A local writer credential is resolved on each visit. [Configuration and operator bounds](../../WORKFLOW_EVENT_TRIGGERS.md#optional-expiry-discovery)

## Verification

| Check | Actual result |
| --- | --- |
| Core on SQLite WAL/FULL and experimental Native global WAL with compact events | Four tests passed. The fixtures exercise partition and tenant isolation, prohibited credentials, reconnect grace, stale generation, concurrent explicit and automatic expiry, duplicate prevention, close/reopen and durable replay. The pressure fixture rejects expiry with an intentionally impossible disk headroom floor and commits the event once after normal capacity admission is restored. [Core capture](core-final.log) |
| Existing maintenance scheduler | The SQLite fixture observed a scoped terminal commit and an authorization failure for a revoked credential. It also checks duplicate scope configuration and the combined scope limit. [Scheduler capture](focused.log) |
| Earlier build failures | The first run exposed SQLite integer binding mismatches. Two subsequent integrated builds stopped on concurrent changes to the reviewed-transcript fence and an admission test. Those captures remain available beside the successful runs. [Integer bindings](compile-before-binding-fix.log) · [Reviewed-transcript fence](focused-final.log) · [Admission test](focused-retry.log) |

The due predicate exercises wall-clock reversal and an active lease as deterministic controls. The archive compatibility, release configuration matrix, real-time interference and observed scheduling lateness are separate qualification targets. A bounded cursor pass is transient and starts again after restart. A replacement session can supersede a timed-out generation before that generation's expiry event is recorded. The sweeper leaves retained snapshots and transcripts subject to their existing lifecycle and consent policies.

This is focused correctness evidence. No latency comparison, sustained rate, physical power-loss or dedicated capacity result was measured by these tests.

## Reproduce

Base revision `94f7e6d1a7870da99fbd3a9e9b19b500bfadc304` with the Iteration 9 working-tree changes. The host was Apple Silicon macOS. Both test executables were frozen outside Cargo's mutable source paths. [Executable hashes](test-executables.sha256)

```sh
export CARGO_TARGET_DIR=target/phase16-iteration8-lifecycle-tests
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0
cargo test --locked --offline --jobs 1 -p relay-core \
  --features workflow-event-triggers,native-shared-wal --lib voice_expiry
cargo test --locked --offline --jobs 1 -p relay-core -p relay-server \
  --features workflow-event-triggers,native-shared-wal --lib voice_expiry
```
