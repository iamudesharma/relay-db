# 10,000-passage retrieval screen

This corpus pools 10,000 deduplicated articles from the pinned HotpotQA validation dataset. It excludes the 176 questions and 1,758 titles used by the two archived evaluation cohorts. The plan selects 32 bridge queries whose supporting sources all occur in the resulting corpus. Embeddings use the pinned multilingual E5 small ONNX weights and tokenizer, 384 Float32 dimensions, pooled and normalized vectors, and the existing input bound. The resumable encoder committed chunks individually. The plan and encoded corpus are retained in the local frozen artifact directory. [Manifest](passage-manifest.json) · [Fixture digests](passage-fixtures.sha256) · [Pinned encoder inputs](passage-encoder.json) · [Earlier 1,120-passage screen](../phase16-parallel-iteration11/passage/README.md)

SQLite WAL/FULL and the SQLite-free Native global WAL executable ran serially. They used the same authenticated, keepalive HTTP workload and the same packed Float32 corpus. The offline exact oracle evaluated all 10,000 vectors per query. Each engine completed all 64 offers, and both reproduced the same ordered top ten for every matched query and profile. Every approximate response reported incompleteness. [SQLite results](passage/sqlite.json) · [Native results](passage/native.json) · [Rank parity](passage/parity.json)

| Profile | Exact-neighbor Recall@10 | Labeled source Recall@10 | SQLite p50 / p95 / p99 | Native p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: |
| Exact Float32 | 100% | 55/64 (85.94%) | 6.45 / 9.24 / 9.41 ms | 6.43 / 6.64 / 7.52 ms |
| HNSW, efSearch 96 | 318/320 (99.38%) | 55/64 (85.94%) | 1.91 / 2.45 / 2.67 ms | 1.88 / 2.28 / 2.42 ms |

The exact-neighbor comparison uses algorithmic agreement with the cosine reference. The labeled score uses HotpotQA supporting annotations. At 32 queries per profile, nearest-rank p99 is the slowest observation. This local test covers the exact and resident HNSW paths. Larger representative corpora, the disk profiles at this scale and concurrent publication remain open. [Captured requests and digests](passage-captures.sha256) · [Preparation](../../../scripts/phase16/prepare_passage_iteration12.py) · [HTTP runner](../../../scripts/phase16/passage_retrieval.py)
