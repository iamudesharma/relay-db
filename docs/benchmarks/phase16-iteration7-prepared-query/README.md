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

The initial focused build exposed an incorrect credential field name in the fixture. The corrected fixture and both backend profiles passed. The first integrated all-feature build identified two test-only application initializers that lacked the prepared registry. The integrated all-feature rerun passed after both fixes. [Initial focused capture](dual-build.log) · [Focused outcomes](status.txt) · [Integrated first attempt](../phase16-parallel-iteration7/verification/workspace/tests-all-features.log) · [Integrated rerun](../phase16-parallel-iteration7/verification/workspace-all-features-retry/tests-all-features.log)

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

## Local transport measurement

One authenticated persistent HTTP connection runs 80 direct/prepared pairs for each statement shape. Alternating pair order keeps the same binds, JSON data, execution budget and backend within a pair. Each arm requires identical complete result values and plan diagnostics. The benchmark separates initial registration. It measures request body bytes and application-observed round trip, including response reads. The prepared arm checks its schema stamp and plans normally on every execution. This boundary includes more than parser time.

All 320 pairs returned identical results and plans on the shared Apple M1 Pro host. Both arms used the frozen dual-backend release with one shard. Native used the shared WAL profile. All request sizes below are JSON body bytes. Registration and query timings use microseconds.

| Backend and shape | Direct / prepared body bytes | Direct / prepared median | Direct / prepared p95 | Registration |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL, compact | 252 / 186 | 253.94 / 267.67 | 445.50 / 412.88 | 552.21 |
| SQLite WAL/FULL, eight predicates | 529 / 301 | 554.90 / 558.96 | 716.08 / 778.42 | 215.54 |
| Native shared WAL, compact | 252 / 186 | 216.29 / 222.25 | 500.79 / 317.13 | 378.58 |
| Native shared WAL, eight predicates | 529 / 301 | 183.17 / 183.81 | 512.17 / 501.63 | 211.08 |

Prepared execution reduced body bytes by 26% and 43% across the two shapes. Median round trips were similar or slightly higher. The largest p95 improvement was the Native compact fixture, and SQLite's eight-predicate p95 increased. These single-run timings establish no repeatable latency advantage. The host five-minute load ranged from 27.16 to 25.53 with approximately 6.8 GiB of swap occupied. The server still validates scope and reuses the ordinary query engine per request. [SQLite summary](sqlite/summary.json) · [SQLite request observations](sqlite/observations.jsonl) · [Native summary](native/summary.json) · [Native request observations](native/observations.jsonl) · [Host before](host-before.log) · [Host after](host-after.log) · [Frozen executable](measurement-executable.sha256) · [Source fingerprints](source.sha256)

```sh
binary=target/phase16-iteration7-release/release/relaydb
out=$(mktemp -d)
python3 scripts/phase16/prepared_relayql_benchmark.py "$binary" "$out/sqlite"
python3 scripts/phase16/prepared_relayql_benchmark.py "$binary" "$out/native" --backend native
```
