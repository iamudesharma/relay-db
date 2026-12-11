# Iteration 10 inbox contract verification

These are functional checks on Darwin arm64 with Rust and Cargo 1.96.0,
on the Iteration 10 worktree based on `94f7e6d1a7870da99fbd3a9e9b19b500bfadc304`.
The debug target was shared with the rest of the iteration. Executable hashes
identify the observed runs. The paths refer to a rebuildable cache.

```sh
env CARGO_TARGET_DIR=target/phase16-iteration3-tests CARGO_PROFILE_DEV_DEBUG=0 \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --locked --offline --jobs 1 -p relay-core -p relay-server -p relay-cli \
  --features relay-cli/agent-inbox,relay-cli/remote-durable-workflows,relay-cli/native-shared-wal \
  --test agent_inbox --test durable_jobs
```

| Test binary | SHA-256 | Result |
| --- | --- | --- |
| CLI `durable_jobs-fba925ce8de03d3b` | `6e107a1eac8df96f2bbc2454031772dde9512ee1c50ec954bcc32ab9e1153260` | 3 passed with SQLite |
| Core `agent_inbox-e6a7581c20c74b62` | `23ce69eb2eeb822083d294c106783c1d68b2b4e9c9c49873b8b4763022720a08` | 2 passed, each with SQLite and Native |
| Core `durable_jobs-7f8e255116a90f7e` | `5739deecd27293153276c65a5cdba78f68be29a0d40ef29d9677f8cc3d31aab8` | 6 passed, 1 child-process fixture ignored by harness |
| Server `agent_inbox-05c7eb612161794a` | `3b73dcff06743cc63ca11690ab014686732e70c2ca38999c80041048a082a59e` | 1 passed with SQLite and Native after allowing loopback listen |

The Cargo invocation exited 101 when its sandbox refused the server test's
ephemeral loopback bind with EPERM. The server binary then ran directly with
loopback authorization and exited 0. It exercised discovery, task handoff,
HTTP send and list, and a scoped reader's rejected acknowledgement.

```sh
target/phase16-iteration3-tests/debug/deps/agent_inbox-05c7eb612161794a --nocapture
```

The inbox fixture also checked lost-response replay through identical
submission, changed-payload and changed-expiry conflicts, credential revocation
and rotation, tenant and project isolation, event suppression, competing state
transitions, expiry recovery, idempotent sweeping, and archive restoration
with a subsequent isolated tenant purge. The fixture measured functional
outcomes. Inbox throughput, write amplification and foreground interference
remain open.

The following normal Native-only dependency graph completed successfully.
A search for `rusqlite` and `libsqlite3-sys` returned no matches.

```sh
cargo tree --locked --offline -p relay-cli --no-default-features \
  --features agent-inbox,remote-durable-workflows,native-shared-wal -e normal
```
