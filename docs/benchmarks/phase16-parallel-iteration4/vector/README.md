# Passage retrieval control

The archived HotpotQA bridge fixture contains 638 unique article passages and 64 queries with independent source judgments. The benchmark reuses the archived 384-dimensional multilingual E5 embeddings and sorts source IDs to derive stable row IDs. It computes exact cosine top tens from Float32 files and reports independently judged gold-source recall separately. There is no model serving or query tuning in this loop.

Each backend completed all 384 configured IVF searches. At 64 probes, both reached 1.000 exact-neighbor Recall@10 and 0.9766 gold-source Recall@10. P95 was 4.83 ms on SQLite and 5.00 ms on Native. The Float32 reference reached the same 0.9766 gold-source Recall@10. This is a small shared passage corpus with archived query labels. Scale and applicability to new passage distributions remain open. The archived million-vector GloVe measurements remain the separate geometry reference. [SQLite raw](sqlite.jsonl) · [Native raw](native.jsonl)

```sh
out=docs/benchmarks/phase16-parallel-iteration4/vector
base=target/phase16-iteration4-dual
for backend in sqlite native; do
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/passage_retrieval.py \
    "$out" target/phase16-iteration4-passage target/phase11-fixtures/hotpot-encoded.jsonl \
    "$base/release/examples/phase10_1_disk_vectors" "$backend"
done
```

[Passage input provenance](../../phase11-graphrag/hotpot-corpus.json) · [Previous GloVe observations](../../phase16-parallel-iteration3/vector/README.md)

## Wider Native geometry checks

Both diagnostic arms use 10,000 records, 24 existing holdouts and exact Float32 reference rankings. All 144 IVF requests per arm completed with zero fallback. The 768-dimensional corpus is the first 10,000 rows of the archived uniform corpus. The 1536-dimensional corpus retains its original mixture of clustered, near-duplicate and uniform vectors. The runs use the frozen release with accelerated checksum support and leave new SIMD scoring, concurrent mutations and wider real passage corpora open.

| 64-probe control | Recall@10 | Local p95 | P95 logical bytes | Peak process RSS |
| --- | ---: | ---: | ---: | ---: |
| Uniform prefix, 768 dimensions | 0.4083 | 11.62 ms | 2,658,348 | 53.45 MiB |
| Mixed, 1536 dimensions | 0.9000 | 25.78 ms | 7,324,490 | 48.56 MiB |

Both recall figures miss the proposed 0.95 target. The macOS swap-out counter held steady during these local arms. The command, corpus digests, ordered results, exact oracle, scan telemetry and all errors or fallbacks are retained. [Wider raw captures](wider/) · [Per-probe summaries](wider/summary.jsonl) · [Input digests](wider/inputs.sha256)
