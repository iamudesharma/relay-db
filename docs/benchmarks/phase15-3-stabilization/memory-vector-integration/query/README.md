# Typed document query planning

This verification exercises the internal typed document planner through the existing authenticated document query operation. Both readers consume the same validated plan and page accumulator. The planner selects an empty range, a key-only count or a body-bearing primary-key scan from the request. It preserves one lookahead, ordinary ID cursors, the existing heavy-read permit, deadlines and per-page aggregation. [Query contract](../../../../STRUCTURED_QUERIES.md)

| Check | Result |
| --- | --- |
| Typed planner unit tests | Two passed. The empty plan allows zero candidates. Count and body plans allow the configured scan limit plus one lookahead. |
| SQLite cursor checks | Two passed. The empty plan succeeded without a document table. The nonempty plan's explain output used the scoped primary key. |
| Authenticated core document integration | Four passed on SQLite, Native and Native shared WAL. Fixtures exercise count pagination, numeric precision, scope isolation and deadline handling. |
| Strict core Clippy | Passed with native multimodel and shared WAL enabled. |

The table measures plan shape and correctness. These runs did not measure sustained latency, index selectivity or full-collection aggregation. Native's key-only selection skips body decoding while retaining the existing charged range read and 16-candidate chunk. Field-index selection, cardinality estimation, grouped aggregation and additional operation families remain open.

[Planner unit output](planner-unit-final.log) · [SQLite cursor output](sqlite-cursors-final.log) · [Backend parity output](backend-parity-final.log) · [Strict Clippy output](clippy-core-final.log) · [Test executable fingerprints](candidate.sha256)

The initial build attempts ran while the parallel memory work was still changing. The query module file resolution and the concurrent memory test compilation and lint failures are preserved. [Initial unit build](planner-unit.log) · [Initial parity build](backend-parity.log) · [Initial Clippy](clippy-core.log)

## Reproduction

Run from the repository root.

```sh
export CARGO_TARGET_DIR=target/phase15-3-memory-vector-tests
cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --lib document_query
cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --lib structured_documents
cargo test --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --test document_query
cargo clippy --locked --offline --jobs 2 -p relay-core \
  --features native-multimodel,native-shared-wal --lib --tests -- -D warnings
```
