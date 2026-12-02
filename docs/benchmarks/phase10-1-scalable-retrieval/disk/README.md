# Persistent scalar disk vector experiments

The release driver uses the same embedded authenticated tenant API as runtime requests. It creates temporary authoritative databases, ingests committed 16-vector batches, builds persistent Int8 and Float16 indexes, verifies every block, and closes and reopens the database before the first timed query. The default backend in the application remains SQLite. Native here uses explicit global WAL. Exact reference ranking is recomputed from the original Float32 fixture for each held-out query. This group isolates index representations and records candidate quality and limits. It does not include HTTP transit.

## Real ESCI embeddings

The 100,000-row control uses the first 100,000 Phase 10 corpus rows and eight of the original held-out queries. Neither codec learns from those queries. Both 384-dimensional modes attained **1.000 mean Recall@10** on this small slice for both budgets tested. All 64 served queries across both backends and codecs completed within the two-second deadline. The code reservation is 512 KiB per active request. Runtime RSS includes the database, OS-mapped pages and the harness's exact reference computation. Filesystem caches and actual device traffic are separate.

| Backend and codec | Artifact bytes | p50 / p95 at ef 64 | p50 / p95 at ef 128 | Rebuild | Verify | Reopen and readiness |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite, Int8 | 42,327,496 | 171.32 / 180.36 ms | 173.94 / 178.75 ms | 8.22 s | 132.66 ms | 10.18 ms |
| SQLite, Float16 | 80,748,556 | 293.18 / 297.92 ms | 299.87 / 304.96 ms | 4.66 s | 258.39 ms | 4.40 ms |
| Native, Int8 | 42,327,496 | 183.77 / 237.16 ms | 190.21 / 207.12 ms | 3.57 s | 148.20 ms | 39.70 ms |
| Native, Float16 | 80,748,556 | 443.41 / 607.96 ms | 425.18 / 838.78 ms | 4.96 s | 282.81 ms | 36.04 ms |

Nearest-rank p95 on eight samples is the maximum. Int8 and Float16 artifacts cover 100,000 authoritative vectors whose raw Float32 payload spans 153.6 MB. Whole-process peak RSS was 9.97 MiB for SQLite and 29.30 MiB for native. SQLite ingestion took 11.63 s and native 45.68 s. Every unbuilt exact control reached its explicit two-second deadline. Reopen readiness covers database open, authentication and validation of the current artifact header. Verify separately reads and checks the full artifact. The first persisted query then scans it, validates the full payload and reranks from the source snapshot.

The release driver records one uncontrolled-filesystem-cache pass per backend on a shared macOS developer machine. Backend runs execute consecutively. Other local development work shared the native timing window. Use the high recall and lower resident footprint as feasibility evidence. The measured sequential scan remains much slower than the Phase 10 resident graph on the 100,000-row corpus.

[SQLite query and build output](esci-100k-sqlite.jsonl) · [Native query and build output](esci-100k-native.jsonl) · [Reconciliation](summary-100k.jsonl) · [Runtime scope and limits](../../../vector/DISK_BACKED_ANN.md)

## One-million-vector availability and deadline test

SQLite and native each committed **1,000,000** clustered Float32 vectors at 384 dimensions, including periodically repeated rows. Both cases used the same binary, exact ordered corpus and four independently drawn holdouts. The fixture seed, array-library version and bytes are fingerprinted. This synthetic fixture is independent of the real ESCI holdouts.

| Backend and codec | Artifact bytes | Build | Verify checksum | Ready after reopen | Offered / accepted | p95 at ef 64 / 128 | Recall@10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite, Int8 | 423,237,880 | 77.93 s | 1.44 s | 11.98 ms | 8 / 8 | 1,897.44 / 1,915.34 ms | 1.000 |
| Native, Int8 | 423,237,880 | 49.74 s | 1.36 s | 55.12 ms | 8 / 8 | 1,940.43 / 1,794.60 ms | 1.000 |
| SQLite, Float16 | 807,448,552 | 74.73 s | 3.09 s | 9.33 ms | 8 / 0 | — | — |
| Native, Float16 | 807,448,552 | 48.52 s | 2.64 s | 56.97 ms | 8 / 0 | — | — |

The 1.536 GB raw Float32 corpus ingested in 171.72 s on SQLite and 502.21 s on native. Whole-process peak RSS was 9.47 and 36.44 MiB respectively. The native arm overlapped workspace verification and release compilation. Both captures used a shared developer workstation. This comparison measures identical logical workloads with different ambient load. Nearest-rank p95 is the maximum of four samples per arm.

Each Int8 query met the two-second limit, with the slowest within 60 ms of its deadline. All 16 successful result lists exactly matched their independent Float32 reference ordering. The Float16 artifact exceeded the 512 MiB read ceiling and the subsequent authoritative exact fallback hit its deadline every time on both backends. These captures demonstrate persistent publication and bounded process memory at a million rows. The linear disk scan has limited latency headroom at that size. Broad exact also reached its deadline twice per backend in the unbuilt controls. [Fixture fingerprints](clustered-fixture.json) · [SQLite capture](clustered-1m-sqlite.jsonl) · [Native capture](native-million/clustered-1m-native.jsonl) · [SQLite summary](summary-1m.jsonl) · [Native summary](native-million/summary.jsonl) · [Native process and exit record](native-million/process-ledger.jsonl)

The SQLite shell wrapper attempted to record its child exit status in zsh's reserved `status` variable and exited with an assignment error. The SQLite child's exit code was unavailable. The raw output contains all expected queries and process counters. Native's Python wrapper recorded subprocess exit zero. [SQLite wrapper metadata](clustered-wrapper.json) · [SQLite process counters](clustered-1m-sqlite.time.log) · [Native process counters](native-million/clustered-1m-native.time.log)

## Wider 10,000-vector controls

Six serial processes used the final v3 release example. Each pair committed the same 10,000 clustered Float32 rows at its designated dimension on SQLite and native. Every dimension used its own deterministic seed and eight independently sampled held-out vectors. The fixture includes periodic duplicates. The driver reduces batch sizes from 16 to 8, 4 and 2 as dimensions rise from the 384-dimensional baseline, keeping embedded atomic transactions within the encoded body limit.

All six processes exited zero, and each acknowledged 10,000 vector events. **All 192 disk results reproduced the exact ordered top ten** across two codecs and two candidate budgets. The table reports p95 at ef128. At eight samples per cell, nearest-rank p95 is the maximum. Every timed query used the two-second ceiling. The six processes ran serially while one Cargo job performed release verification on the same shared workstation.

| Dimensions | Backend | Int8 p95 | Float16 p95 | Int8 / Float16 artifact bytes | Process peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| 768 | SQLite | 46.01 ms | 70.23 ms | 8,078,560 / 15,762,880 | 10.59 MiB |
| 768 | Native | 39.59 ms | 77.54 ms | 8,078,560 / 15,762,880 | 26.38 MiB |
| 1536 | SQLite | 80.70 ms | 127.81 ms | 15,762,880 / 31,131,268 | 11.08 MiB |
| 1536 | Native | 78.37 ms | 134.70 ms | 15,762,880 / 31,131,268 | 28.34 MiB |
| 3072 | SQLite | 172.12 ms | 263.51 ms | 31,131,268 / 61,870,096 | 10.92 MiB |
| 3072 | Native | 154.48 ms | 250.46 ms | 31,131,268 / 61,870,096 | 28.00 MiB |

Unbuilt exact scans completed in the 768- and 1536-dimensional controls. All four unbuilt exact attempts at 3072 dimensions reached the two-second deadline. Both codecs built, verified and reopened ready for all six cases. The raw trace records each query, build, ingestion, reopen and verification operation. The fixtures exercise dimensional scaling and duplicate tolerance. Dedicated-host or general semantic retrieval quality remains outside this screen. [Per-case summaries](wider-v3/summary.jsonl) · [Process exits and fixture hashes](wider-v3/process-ledger.jsonl) · [V3 source, artifact and parity ledger](wider-v3/provenance.json)

## Reproduction

Use the raw Float32 corpus and independent holdouts already generated for Phase 10. The SHA-256 manifest records the corpus, query file, release executable and relevant retrieval sources. Compile in a fresh target directory. Run one backend at a time and capture macOS `time -l` process counters.

```sh
export CARGO_TARGET_DIR="$PWD/target/phase10-1-disk-reproduction"
cargo build --locked --offline --release -p relay-core \
  --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
binary="$CARGO_TARGET_DIR/release/examples/phase10_1_disk_vectors"
data="$PWD/target/phase10-vector-data"
for backend in sqlite native; do
  /usr/bin/time -l "$binary" "$backend" 100000 \
    "$data/esci-products.f32" "$data/esci-heldout.f32" 8 \
    >"esci-100k-${backend}.jsonl" 2>"esci-100k-${backend}.time.log"
done
python3 docs/benchmarks/phase10-1-scalable-retrieval/disk/aggregate.py esci-100k-*.jsonl
```

[Phase 10 fixture creation](../../phase10-vector-fulltext/vector/README.md) · [Build output](build.log) · [Source and executable fingerprints](measurements.sha256) · [Host inventory](hardware.txt) · [Focused tests](tests.log)

For the one-million-row control, generate the deterministic synthetic corpus with NumPy 2.5.5. The intermediate raw arrays and temporary database need several GiB of free disk.

```sh
python3 docs/benchmarks/phase10-1-scalable-retrieval/disk/clustered.py target/phase10-1-clustered-new
/usr/bin/time -l "$binary" sqlite 1000000 target/phase10-1-clustered-new/clustered.f32   target/phase10-1-clustered-new/query.f32 4 > clustered-1m-sqlite.jsonl 2>clustered-1m-sqlite.time.log
```

The ESCI and clustered 384-dimensional controls shared the first release benchmark binary. Subsequent source verification also covers an offline-directory-move cleanup refinement. That refinement leaves the scalar encodings, checksums, query limits and timing work unchanged. The final three disk integration tests and two codec tests passed. [Final integration tests](tests-final-retry.log) · [Encoding tests](codec-tests.log) · [Strict Clippy](clippy-final.log)

The matched native million-vector arm uses the same fixture and original executable. The Python runner records the child return code in a JSON Lines ledger. Use a new output directory.

```sh
capture="$PWD/docs/benchmarks/phase10-1-scalable-retrieval/disk"
python3 "$capture/run_scale.py" native-million target/phase10-1-disk-pinned/million \
  target/phase10-1-disk-clustered "$capture" target/native-million-reproduction \
  --expected-binary-sha256 954e95f7b47c7e0c69fa3115374f301322bfed77977ba441aeae6a63b6ee451a
```

To reproduce the wider screen, build the example from the final v3 source archive in a fresh target. Run this from the repository root. The documented digest identifies the measured executable. A build with a different absolute path or toolchain can produce a different executable digest.

```sh
repo="$PWD"
capture="$repo/docs/benchmarks/phase10-1-scalable-retrieval/disk"
work="$(mktemp -d)"
mkdir "$work/source" "$work/manifests"
tar -xzf "$repo/docs/benchmarks/phase11-graphrag/candidate-v3/source.tar.gz" -C "$work/source"
(
  cd "$work/source"
  CARGO_TARGET_DIR="$work/build" CARGO_INCREMENTAL=0 cargo build --locked --offline --release \
    -p relay-core --features native-multimodel,native-shared-wal --example phase10_1_disk_vectors
)
for dims in 768 1536 3072; do
  python3 "$capture/clustered.py" "$work/data/$dims" --count 10000 --queries 8 \
    --dimensions "$dims" --seed "$((200000 + dims))" > "$work/manifests/clustered-$dims-fixture.json"
done
python3 "$capture/run_scale.py" wider "$work/build/release/examples/phase10_1_disk_vectors" \
  "$work/data" "$work/manifests" "$work/wider"
python3 "$capture/aggregate.py" "$work"/wider/clustered-*.jsonl
```
