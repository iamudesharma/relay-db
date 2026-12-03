# Vector qualification captures

The single-thread Rust matrix ran serially on an Apple M1 Pro with 16 GiB memory. Every admitted case built an index from streamed rows, wrote and synchronized its derived snapshot, dropped the index, reloaded and verified the snapshot, compared search results with exact top-100 and then deleted 100 slots. The raw data records the full returned slot list, eligibility, effort and elapsed time. The four tested efforts were 32, 96, 192 and 512. At the two highest efforts the query requested 100 neighbors. Lower efforts requested ten neighbors. Recall@10 always compares the first ten hits. An indexed query can be incomplete even when it returns K records.

| Corpus | Dimensions | Rows | Build s | Resident arrays MiB | Exact p95 ms | HNSW effort | Recall@10 | HNSW p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ESCI products | 384 | 10,000 | 4.94 | 15.86 | 5.89 | 32 | 0.963 | 0.79 |
| ESCI products | 384 | 100,000 | 71.13 | 158.58 | 80.65 | 96 | 0.978 | 1.82 |
| Uniform synthetic | 384 | 10,000 | 5.93 | 15.86 | 3.31 | 512 | 0.850 | 4.08 |
| Uniform synthetic | 768 | 10,000 | 13.00 | 30.51 | 8.36 | 512 | 0.850 | 7.54 |
| Uniform synthetic | 1536 | 10,000 | 26.08 | 59.80 | 20.46 | 512 | 0.806 | 12.26 |
| Uniform synthetic | 3072 | 10,000 | 52.74 | 118.40 | 46.74 | 512 | 0.750 | 31.86 |
| Uniform synthetic | 384 | 100,000 | 97.16 | 158.58 | 30.89 | 512 | 0.244 | 5.45 |

ESCI has 32 held-out real product embedding queries per case. The synthetic corpus has 16 independent synthetic queries per case. The first 10K or 100K vectors in source order formed the real index. The final 128 rows are disjoint holdouts, and the test uses the first 32. These scores measure approximate-neighbor recall against exact search. Semantic query relevance requires separate human judgments. Exact and ANN queries with a selective one-percent eligibility filter are captured alongside the unfiltered rows. All advertised successful results satisfied their slot-level filter. [All trials with Recall@1/5/10/100, Precision@K, MRR, nDCG, incomplete counts and latency](reconciled.jsonl) · [Ordered source, version and checksums](esci-manifest.json) · [Dataset card and license](https://huggingface.co/datasets/Qdrant/esci-products-multilingual-e5-small-embeddings)

The 256 MiB derived-engine budget refused 100K resident indexes at 768, 1536 and 3072 dimensions and every one-million-row resident configuration. Each case asserted that the constructor returned a bounded refusal before allocating or loading a row. The million-row disk reference completed all four dimensions. The 3072-dimensional file was 12.288 GB, with one four-query exact scan in 15.28 seconds. This research budget and process omit the production catalog's additional metadata, authorization and resource accounting. [Raw matrix and admission outcomes](matrix/) · [Streaming and memory measurements](../../../vector/EXACT_SEARCH.md)

## External controls

An isolated local PostgreSQL 17.11 database with pgvector 0.8.6, Qdrant 1.16.3 and embedded Faiss CPU 1.12.0 used the identical ordered 10K/384 ESCI rows, holdouts and cosine ground truth. The profiles used M=12, construction effort 64 and one indexing worker where configurable. Each stored its own graph or database and returned scored row identifiers. PostgreSQL used a private Unix socket, fsync on, synchronous commits, 64 MiB shared buffers and 128 MiB maintenance work memory. Qdrant used a random API key and HTTP over loopback, one shard and awaited 10,000 indexed rows. The Qdrant release executable archive SHA-256 is `c8590a9b3ec576d7c72e92bbcec449224f880389a5dc470e28b921d6379efa56`. Faiss normalized input rows and queries and ran its CPU HNSW inner-product index on one thread. The Faiss and Rust derived engines omit server transport and authoritative commit handling. No equal hard process-memory ceiling or equivalent device barriers were enforced across all four systems.

| Engine / interface | Recall@10, ef32 | p95 ms, ef32 | Recall@10, ef96 | p95 ms, ef96 |
| --- | ---: | ---: | ---: | ---: |
| RelayDB derived Rust index / embedded | 0.963 | 0.79 | 0.981 | 1.18 |
| pgvector / SQL Unix socket | 0.959 | 1.03 | 0.988 | 1.62 |
| Qdrant / authenticated loopback HTTP JSON | 0.972 | 2.82 | 0.988 | 16.34 |
| Faiss / embedded Python binding | 0.931 | 1.86 | 0.991 | 11.52 |

These single-run p95 observations include scheduling variability on a shared host. Both Qdrant and Faiss had higher observed p95 at ef96 than ef192. The data cannot establish repeatable latency superiority. Requested external graph-vector-text orchestration and matched physical durability were outside these vector-only controls. [pgvector raw rows and actual plans](external-pgvector.jsonl) · [Qdrant raw results](external-qdrant-final.jsonl) · [Faiss raw result IDs](external-faiss.jsonl) · [External driver](../../../../scripts/phase10/external_vectors.py)

The first Qdrant request rejected a full-scan threshold below its supported minimum. The successful fresh run used threshold 10. The first local Cargo unit attempt reused an old target and ran zero matching tests. The fresh isolated build ran all three targeted suites, including scored filters, all metrics, cancellation, replacement/deletion and corrupt or stale snapshots. The Faiss and quantization process timing wrappers encountered sandbox restrictions when requesting supplementary macOS counters after emitting all query rows. Their row-level latencies and counts are available. [Original Qdrant rejection](external-qdrant.log) · [Targeted algorithm tests](algorithm-unit-final.log) · [Strict Clippy](algorithm-clippy.log) · [Faiss timing wrapper](external-faiss.log) · [Quantization output](quantization.jsonl)

## Reproduction

The authenticated embedded collection run persisted 10,000 ESCI vectors on each backend and measured ingestion, index build, verification, exact/ANN queries, deletion, recovery, and streaming over an intentionally undersized resident-index budget. Unfiltered Recall@10 was 0.9813 with 1.14 ms SQLite and 2.00 ms native p95. For a one-percent filter, exact search recovered all ground-truth neighbors, while forcing HNSW yielded 0.4719 recall. [Durable results, workload and reproduction](durable-10k/README.md)

The vector matrix used the archived Phase 9 six-crate baseline plus the measured Phase 10 vector sources and benchmark. Use a fresh build directory. The checked-in live integration adds a public prepared exact scorer, topology checks and an extra cancellation check in link selection. The file hashes in the matrix inventory and source overlay identify the exact initial measured candidate.

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/source" "$work/data"
tar -xf docs/benchmarks/phase9-graph/qualified-source-v2.tar.gz -C "$work/source"
tar -xf docs/benchmarks/phase10-vector-fulltext/vector/measured-vector-code.tar.gz -C "$work/source"
printf '\n#[cfg(feature = "native-multimodel")]\npub mod retrieval_vector;\n' >> "$work/source/crates/relay-core/src/lib.rs"
export CARGO_TARGET_DIR="$work/target"
cargo build --manifest-path "$work/source/experiments/native-storage/Cargo.toml" --example phase10_vector --locked --release
curl -fL 'https://huggingface.co/datasets/Qdrant/esci-products-multilingual-e5-small-embeddings/resolve/5bbbfa8bef61f9e3603205bb0ef2916e78ff1aa7/data/train-00000-of-00001.parquet' -o "$work/data/products.parquet"
python3 scripts/phase10/esci_vectors.py "$work/data" "$work/esci-manifest.json"
cd "$work/source"
python3 scripts/phase10/vector_matrix.py "$work/target/release/examples/phase10_vector" "$work/data" "$work/matrix"
cd "$repo"
OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 python3 scripts/phase10/vector_quantization.py "$work/data" "$work/quantization.jsonl"
OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 python3 scripts/phase10/stream_vector_reference.py "$work/data" "$work/million.jsonl"
```

The Python extraction and research scripts require NumPy and PyArrow. The optional comparison runner also uses psycopg2, an installed pgvector extension, a separately downloaded Qdrant executable in `DATA/qdrant-bin/qdrant`, or a local Faiss CPU wheel. Each temporary server root closes after its test. Capture execution and version data in distinct output files. The archive overlays original Rust code under the workspace MIT license. The separate pgvector, Qdrant and Faiss programs retain their respective PostgreSQL, Apache-2.0 and MIT licenses. [Build and executable hashes](matrix/manifest.json) · [Source overlay](measured-vector-code.tar.gz) · [pgvector license](https://github.com/pgvector/pgvector/blob/master/LICENSE) · [Qdrant license](https://github.com/qdrant/qdrant/blob/master/LICENSE) · [Faiss license](https://github.com/facebookresearch/faiss/blob/main/LICENSE)
