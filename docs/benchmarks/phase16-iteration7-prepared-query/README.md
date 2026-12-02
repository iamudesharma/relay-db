# Prepared network RelayQL

The experimental `remote-prepared-relayql` CLI feature enables prepared queries on the authenticated HTTP command route and reliable WebSocket. It implies the existing direct RelayQL feature. A server with direct RelayQL alone reports the prepared capability as unavailable. The process-local registry retains typed predicate positions and a scope stamp for each bounded template. [Wire contract](../../STRUCTURED_QUERIES.md#prepared-network-queries)

## Verification

The disposable network fixture exercises point and range bindings, repeated statements, scope denial, independent session reconnect, concurrent HTTP and WebSocket execution, malformed values, expiration, a per-credential capacity refusal and explicit invalidation. New document values remain visible with the same handle. An online SQLite index migration and a Native document index declaration make the existing handles stale. Stopping and restarting the command service invalidates existing handles. A revoked credential fails authorization. A different credential with equivalent document grants cannot borrow or invalidate another credential's handle.

| Check | Outcome |
| --- | --- |
| SQLite WAL/FULL and Native global WAL | The dual-backend prepared fixture passed. |
| Prepared feature disabled | Direct RelayQL remained available and prepared registration returned HTTP 501. |
| Native-only server | The prepared fixture passed. The normal runtime dependency tree excludes SQLite crates. |
| Compatibility and static checks | The Iteration 6 direct network fixture, existing typed covering and join tests, and focused strict Clippy passed. |

The initial focused build exposed an incorrect credential field name in the fixture. The corrected fixture and both backend profiles passed. The first integrated all-feature build identified two test-only application initializers that lacked the prepared registry. Both now initialize it alongside their other feature-gated services. [Initial focused capture](dual-build.log) · [Focused outcomes](status.txt) · [Integrated first attempt](../phase16-parallel-iteration7/verification/workspace/tests-all-features.log)

```sh
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target/phase16-iteration3-tests"
test=prepared_relayql_is_scoped_bounded_and_revalidated_after_index_change
cargo test --locked --offline --jobs 1 -p relay-server \
  --features prepared-relayql,native-shared-wal --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server \
  --features relayql --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server --no-default-features \
  --features prepared-relayql,native-shared-wal --test network "$test" -- --exact
cargo test --locked --offline --jobs 1 -p relay-server \
  --features prepared-relayql,native-shared-wal --test network \
  authenticated_relayql_binds_values_and_keeps_query_limits -- --exact
cargo test --locked --offline --jobs 1 -p relay-core \
  --features relayql,native-shared-wal --test declarative_query -- --test-threads=1
cargo clippy --locked --offline --jobs 1 -p relay-server \
  --features prepared-relayql,native-shared-wal --test network -- -D warnings
cargo tree --locked --offline -p relay-server --no-default-features \
  --features prepared-relayql,native-shared-wal -e normal
```

## Local transport measurement design

One authenticated persistent HTTP connection runs 80 direct/prepared pairs for each statement shape. Alternating pair order keeps the same binds, JSON data, execution budget and backend within a pair. Each arm requires identical complete result values and plan diagnostics. The benchmark separates initial registration. It measures request body bytes and application-observed round trip, including response reads. The prepared arm checks its schema stamp and plans normally on every execution. This boundary includes more than parser time.

```sh
binary=target/phase16-iteration7-release/release/relaydb
out=$(mktemp -d)
python3 scripts/phase16/prepared_relayql_benchmark.py "$binary" "$out/sqlite"
python3 scripts/phase16/prepared_relayql_benchmark.py "$binary" "$out/native" --backend native
```
