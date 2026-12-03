# Network RelayQL verification

The existing authenticated command route and reliable WebSocket accept experimental RelayQL v1. Both use the typed document query executor. The statement is parsed before execution, and named values enter predicate operands directly. The server supports a shorter request deadline within its ordinary command ceiling.

The fixture starts each server on a disposable loopback listener and seeds two tenants with a matching string containing quotes and query syntax. Within the authorized tenant it includes two prices. A collection-scoped reader binds the quoted string and one price used for both range endpoints. HTTP and the Rust WebSocket helper agree on the single authorized projection. The fixture checks missing credentials, prohibited collections, cross-tenant exclusion, malformed bindings, statement-level placeholder restrictions, incomplete aggregate semantics, invalid deadlines and feature-discovery behavior. The feature-disabled server returns an explicit unsupported response.

```sh
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
test=authenticated_relayql_binds_values_and_keeps_query_limits
cargo test --locked --offline --jobs 1 -p relay-server \
  --features relayql,native-shared-wal --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server \
  --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server --no-default-features \
  --features relayql,native-shared-wal --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server --features relayql \
  --lib relayql_can_shorten_but_cannot_extend_the_command_deadline -- --exact
cargo test --locked --offline --jobs 1 -p relay-core \
  --features relayql,native-shared-wal --test declarative_query -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-server \
  --features relayql,native-shared-wal --test network -- -D warnings
cargo tree --locked --offline -p relay-server --no-default-features \
  --features relayql,native-shared-wal -e normal
```

Run network checks with permission to bind on loopback. The initial sandboxed fixtures compiled and reported a TCP bind denial, preserved in the logs without the `-loopback` suffix. Runtime performance and sustained admission are separate from this small correctness fixture. The Native-only release's independent link audit covers application dependencies. Server integration test tooling can include SQLite for test fixtures.

| Check | Result |
| --- | --- |
| Server RelayQL with SQLite WAL/FULL and Native global WAL | Passed scoped, authorized HTTP and WebSocket execution on both backends. |
| Server feature disabled | Passed unauthenticated refusal, authenticated discovery and explicit unsupported response. |
| Native-only server profile | Passed the authorized HTTP and WebSocket fixture. Its ordinary dependency tree excludes SQLite crates. |
| Deadline and typed document compatibility | Deadline clamp and both existing typed query regression tests passed. |
| Feature boundary and Clippy | CLI `relayql` keeps the remote operation disabled. `remote-relayql` explicitly enables it. Strict focused Clippy passed. |

[Loopback results](loopback-status.txt) · [Additional checks](additional-status.txt) · [Test executables](executables.sha256) · [Source fingerprints](source.sha256) · [Capture manifest](captures.sha256)
