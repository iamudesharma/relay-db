# Iteration 13 bounded mechanical verification

## Production deadline gate

The standalone Rust checker includes the same gate that `RequestDeadline` calls in the application. The production atomic adapter uses an acquire load and an acquire-release weak comparison and cancel update. The checker runs the production decision code from two worker threads and one cancellation thread. It gates each load, clock sample, comparison and cancellation update. The controller also schedules one monotone clock-expiry event. Every enabled prefix is replayed until all threads terminate. The bound is 24 scheduled actions per execution.

The tool enumerates three modes. The first uses ordinary compare results. The other two each inject one spurious failure at a selected worker's first matching comparison. The test adapter serializes each operation and uses a strong comparison so a replay follows the same schedule. A reference based on successful admissions and cancellation order checks classification independently of the flag byte. Each comparison consumes its own fresh live clock sample. Cancellation winning before comparison blocks admission. Expiration after a live clock sample and before a later successful comparison falls within the existing sampling boundary. The bounded scheduler covers those crossings.

A negative control replaces the comparison with an unconditional write. Its witness lets worker 0 load the state and sample the clock, cancels on actor 2, then resumes worker 0 at its comparison. The controller checks that this schedule is rejected.

The model covers a finite set of atomic-operation schedules. Weak memory, arbitrary spurious failures, Tokio task lifetimes, elapsed time within steps and I/O side effects are outside that state space. Loom's registry lookup failed in this environment. The standalone checker uses the installed Rust toolchain. [Registry attempt](loom-registry.txt)

## Recorded execution

Rust 1.96.0 on aarch64-apple-darwin completed 13,270 deadline schedules in 5.550 seconds, including the cursor checks. The fixed bound was 24 steps. The deepest observed execution used 13 steps, and the checker processed 140,804 steps in total. It observed 25,054 comparison retries, including 8,110 injected spurious failures. It reached two successful worker admissions in 396 schedules. The explicit cancellation actor classified 9,264 pre-admission outcomes and 4,006 possible-write outcomes. There were 792 admissions with a live prior time sample whose comparison followed the modeled expiry action. The unchecked-store control exited 101 with the expected witness `[0, 0, 2, 0]`. The initial checker capture predates exact sample consumption. [Result](result.json) · [Negative witness](negative.stderr) · [Toolchain](tool.txt) · [Inputs](source.sha256) · [Executable](executable.sha256) · [Initial capture](initial/result.json)

## Replay cursor bounds

The same executable passed 1,700 cases against the shared production cursor-position check for signed SQLite and unsigned Native bounds. The oracle compares integer positions through a wider signed type. Cases include all identity-match outcomes, absent cursors, negative positions, reversed bounds, equality at either endpoint and the signed and unsigned extrema. Live SQLite and Native event reads exercise the identity wrapper and pagination through the contract fixture. This pure function is a small Kani target for a future symbolic check over the full integer domains. A TLA+ model could cover distributed checkpoint frontier assumptions through the separate prepared-publication state model. [Prepared-publication model](../../../../scripts/phase16/model_native_preparation_i13.py)

## Reproduction

Run from the repository root. Use a new output directory so each tool and fixture fingerprint stays identifiable.

```sh
bash scripts/phase16/run_iteration13_mechanical.sh /tmp/relaydb-i13-mechanical-new
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/iteration12_audit.py
cargo test --locked -p relay-core --features native-storage --test events
cargo test --locked -p relay-storage-native --test power_model oversized_recovery_matches_accepted_batches_at_multiple_memory_limits
```

The registry audit uses Python 3.11 or later for standard-library Cargo manifest checks. The mechanical evidence includes the Rust toolchain, input and executable hashes, execution counts, runtime and rejected negative control.

## Focused application tests

The SQLite and Native event suite passed all six tests. The Native local fault fixture passed three replay histories at 128, 160 and 192 KiB. Each generates a WAL larger than twice the allocation budget, cuts one failed sync and compares reopened data with the accepted batches. The opt-in deadline suite passed all eight tests, including the nested checkpoint deadline. Its first build found two outdated test initializers for the Native encoding field. The retry includes the updated initializers. [Replay](event-replay.log) · [Recovery](oversized-recovery.log) · [Deadline](deadline-retry.log) · [First build](deadline-first-build.log) · [Executable fingerprints](focused-test-executables.sha256)
