# Durable ESCI vector collections

Four physical shards served one authenticated tenant partition on each backend. The driver streamed 10,000 multilingual E5 product vectors (384 Float32 components) into one collection, in 625 sequential idempotent transactions of 16 vectors. Each vector had a model, version, deterministic bucket and evidence reference. The dataset used 15,360,000 bytes of Float32 input. Each backend recorded 10,000 events during ingestion. SQLite ran first, followed by native, on the same Apple Silicon machine after the sustained mixed windows closed. [Configuration and fingerprints](configuration.json) · [Run timestamps and exit codes](outcomes.jsonl) · [Dataset](../esci-manifest.json)

The four warm query cases used the same 32 held-out product vectors, K=10, cosine, M=12, efConstruction=64 and efSearch=96. The one-percent filter selected 100 records from the persisted bucket field. Durations include the authenticated embedded tenant API, its worker, planning, authorization and response construction. Each exact result matched the independent Float32 reference. Every returned ID passed the specified filter. [SQLite raw samples](sqlite.jsonl) · [Native raw samples](native.jsonl) · [Ground truth](../matrix/esci-10000-384.jsonl)

| Query | Recall@10 on both | SQLite p95 ms | Native p95 ms |
| --- | ---: | ---: | ---: |
| Exact | 1.0000 | 4.79 | 6.96 |
| HNSW | 0.9813 | 1.14 | 2.00 |
| Exact, one-percent filter | 1.0000 | 1.01 | 2.12 |
| Forced HNSW, one-percent filter | 0.4719 | 1.23 | 2.62 |

| Collection operation | SQLite | Native |
| --- | ---: | ---: |
| Durable ingestion, vectors/s | 11,314 | 2,067 |
| 16-vector transaction p95, ms | 2.45 | 9.93 |
| Explicit build, seconds | 6.96 | 7.86 |
| Verify current index against storage, seconds | 0.526 | 0.523 |
| Reported retained index bytes | 51,725,164 | 51,725,164 |
| Whole-process peak RSS, MiB | 44.59 | 49.30 |
| End-of-ingest database root, bytes | 53,613,904 | 62,804,982 |

The retained index estimate includes reserved array capacities. RSS counts resident physical pages. SQLite's VFS recorded 53,735,424 database bytes and 113,535,704 WAL bytes written during ingestion, plus 706 completed xSync calls. Native recorded 42,733,568 data-file bytes, 21,268,233 WAL append bytes, and 625 shared barriers. The counters measure backend writes on the two configured durability profiles. Physical power-loss equivalence and NAND-level traffic require separate tests. [SQLite process counters](sqlite.log) · [Native process counters](native.log) · [Reconciled results](../durable-reconciled.jsonl)

Both stores rejected a stale pagination watermark following an update and deletion, replayed the idempotency receipt after close/reopen, and preserved the current results. Redefining the same collection with a 64 KiB resident-index budget caused the expected build refusal. Full exact scans over the remaining 9,999 authoritative rows completed in 454.85 ms (SQLite) and 469.18 ms (native). Restricting a query to 33 explicit record IDs completed in 1.57 and 1.37 ms. These cold cases ran once each. The 64 KiB limit applies to the derived index. Streaming separately uses bounded request and decode memory. The separate full-text and authenticated shopping controls measure lexical retrieval. Cold keyword p95 on this over-budget vector corpus remains unmeasured. A large lexical collection requires an admitted build. [Full-text controls](../../../../fulltext/BENCHMARKS.md) · [Authenticated shopping workload](../../shopping/)

## Reproduction

Use the extracted ESCI Float32 files described in the parent report. The runner verifies all 310 archived source files and the driver overlay, records the corpus and held-out file digests, and checks the same executable before and after both runs. The timed candidate predates additive typed vector metadata and later hardening of some search plans. It used the legacy metadata path. Sustained rates require longer qualification. [Source overlay inventory](source-overlay.json) · [Pinned runtime](../../runtime/candidate/source.json)

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/source"
tar -xzf docs/benchmarks/phase10-vector-fulltext/runtime/candidate/source.tar.gz -C "$work/source"
tar -xzf docs/benchmarks/phase10-vector-fulltext/vector/durable-10k/source-overlay.tar.gz -C "$work/source"
export CARGO_TARGET_DIR="$work/build" CARGO_INCREMENTAL=0
cd "$work/source"
cargo build --manifest-path experiments/native-storage/Cargo.toml --locked --release --offline --example phase10_durable_vectors
cd "$repo"
python3 scripts/phase10/qualify_durable_vectors.py "$work/source" docs/benchmarks/phase10-vector-fulltext/runtime/candidate/source.json "$work/build/release/examples/phase10_durable_vectors" target/phase10-vector-data "$work/results"
python3 scripts/phase10/report_durable_vectors.py "$work/results" docs/benchmarks/phase10-vector-fulltext/vector/matrix/esci-10000-384.jsonl
```
