# Voice lifecycle trigger verification

The existing `voice_manage` command accepts explicit end, expiry and cleanup transitions on a known RelayDB voice-session fence. Each transition and its reserved outbox entry share one shard commit. End fences active work, expiry checks the stored TTL against the server clock, and cleanup removes only the terminal session's snapshot. Finalized turns remain readable under the existing authorization rules. [Lifecycle and trigger contract](../../WORKFLOW_EVENT_TRIGGERS.md#database-voice-lifecycle)

The core fixture covers a prohibited reader, a foreign tenant, an impersonating document body, concurrent duplicate termination, cancellation, early expiry refusal, expiration, cleanup, retries after reopen, bounded trigger dispatch, generation replacement and tenant purge. The Native fixture enables global WAL and compact events, which exercises the compatible JSON envelope for the new event kinds. The dual build also converts a SQLite archive to Native and back, then checks the original terminal receipt, retained turn and ordered outbox events. This is a functional smoke, with no dedicated-host or throughput claim.

The Voice Duplex application's independent terminal record and consent-aware post-call workflow remain on their existing atomic path. These triggers intentionally keep Verify-only actions, so they cannot create a second post-call workflow. Application-side lifecycle invocation and autonomous expiry scans remain unqualified.

## Results

| Scope | Outcome |
| --- | --- |
| Dual core with real SQLite and Native stores | Five tests passed, including bidirectional archive conversion. [Log](verified-dual.log) |
| Native-only core | Four tests passed. [Log](verified-native-only.log) |
| Authenticated HTTP | The fixture passed on both stores, including discovery, wrong-scope refusal, terminal receipt replay and scheduler dispatch. [Log](verified-http.log) |
| Strict Clippy | The selected core and server test targets passed. [Log](final-clippy.log) |

The first expanded conversion fixture tried to close a handle already consumed by the backup API. The corrected fixture passed. The first HTTP build also retained the unrelated scheduler logging compilation failure, followed by a passing retry. [Conversion compile log](final-dual.log) · [Initial HTTP build](http.log) · [Status ledger](status.txt)

## Reproduce

```sh
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
features=workflow-event-triggers,native-shared-wal
cargo test --locked --offline --jobs 1 -p relay-core --features "$features" \
  --test workflow_triggers -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-core --no-default-features --features "$features" \
  --test workflow_triggers -- --test-threads=1
cargo test --locked --offline --jobs 1 -p relay-server --features "$features" \
  --test workflow_triggers -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-core -p relay-server --features "$features" \
  --test workflow_triggers -- -D warnings
```

[Source fingerprints](source.sha256) · [Test executable fingerprints](test-executables.sha256) · [Capture fingerprints](captures.sha256)
