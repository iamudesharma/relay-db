# HotpotQA routing and source coverage

This is an offline reconciliation of the archived Iteration 4 SQLite and Native IVF runs. It loads the original encoded fixture, reconstructs its Float32 vectors, verifies the archive digests and independently orders all 638 distances for each of the 64 queries. The resulting exact top tens match both stored references. All 768 captured IVF hit lists follow the reconstructed Float32 order over the IDs each list returns. The analysis executes no database requests and makes no new timing measurements. [Per-query results and input fingerprints](summary.json) · [Original capture and reproduction](../../phase16-parallel-iteration4/vector/README.md)

## Findings

| Requested IVF probes | Exact-neighbor recall@10 | Gold-source recall@10 | All gold sources | Missing exact slots | Missing slots provably routed out | Routed rows p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.5641 | 0.6484 | 28/64 | 279 | 279 | 41 |
| 4 | 0.8500 | 0.9141 | 54/64 | 96 | 96 | 104 |
| 8 | 0.9297 | 0.9531 | 59/64 | 45 | 1 | 181 |
| 16 | 0.9703 | 0.9688 | 61/64 | 19 | 0 confirmed | 311 |
| 32 | 0.9906 | 0.9766 | 61/64 | 6 | 0 confirmed | 538 |
| 64 | 1.0000 | 0.9766 | 61/64 | 0 | 0 | 638 |

At 1 and 4 probes, every eligible routed posting reached authoritative Float32 reranking on every query. A missing full-corpus exact top-ten ID therefore fell outside the routed postings. At wider probe settings the Int8 heap can discard eligible postings before Float32 scoring. Where the archive records only candidate counts, the table gives a conservative routing lower bound. The JSON includes per-query routed and reranked counts, actual result IDs, and this bound. Final order agreement verifies the treatment of reported hits. The omitted candidate identities were outside the capture schema.

At 32 probes the returned lists covered the same 125 of 128 judged sources as exhaustive exact top-ten retrieval, despite missing six exact-neighbor slots. At 64 requested probes all 47 lists were visited, and IVF returned the full exact result. The three remaining judged sources ranked 30, 31 and 101 by exhaustive cosine distance. Those labels distinguish the model and top-ten cutoff from posting coverage. The archive's 64-probe p95 was 4.83 ms SQLite and 5.00 ms Native with 350,334 logical bytes read. [Original raw SQLite observations](../../phase16-parallel-iteration4/vector/sqlite.jsonl) · [Original raw Native observations](../../phase16-parallel-iteration4/vector/native.jsonl)

## Reuse boundaries

- Exact mode remains the reference for recall and completeness. The resident planner can choose exact scoring for small or filtered candidate sets, and resident HNSW for eligible approximate requests. [Search planner](../../../../crates/relay-core/src/retrieval/query.rs)
- Disk Linear Int8 uses the existing bounded single-region scan. Disk IVF chooses bounded posting regions. Both apply Int8 scoring before version-checked authoritative Float32 reranking. Their approximate disk responses retain explicit incompleteness, including the 64-probe diagnostic. This capture has only a direct exact reference and IVF probe results. Matched Linear Int8 and HNSW passage timings remain open. [Disk search and response implementation](../../../../crates/relay-core/src/retrieval/disk.rs)
- The corpus unions supplied article contexts from the 64 selected HotpotQA validation bridge questions. Gold source judgments derive from their supporting facts and are separate from the vector ranking. The frozen model is 384-dimensional multilingual E5 small. The fixture manifest records the ONNX, tokenizer and input hashes. The sampled context collection provides limited evidence for a corpus selected independently of its test queries. [Model and judgment provenance](../../phase11-graphrag/hotpot-corpus.json)
- The checked local E5 alternatives include 164,772 ESCI **product** embeddings and the established 100,000-record labeled experiment. The million-vector GloVe experiment uses **word** embeddings. Neither provides the required million-passage collection and independent support judgments. No verified local asset has that combination with a pinned compatible embedding space. The representative million-passage gate remains open. No probe setting or index choice changes from this analysis. [ESCI controls and holdouts](../../phase15-3-stabilization/memory-vector-integration/README.md) · [GloVe comparison](../../phase16-parallel-iteration3/vector/README.md)

## Reproduce

```sh
out=$(mktemp -d)
PYTHONDONTWRITEBYTECODE=1 python3 docs/benchmarks/phase16-parallel-iteration8/retrieval/analyze_hotpot.py \
  target/phase11-fixtures/hotpot-encoded.jsonl \
  docs/benchmarks/phase11-graphrag/hotpot-corpus.json \
  docs/benchmarks/phase16-parallel-iteration4/vector \
  "$out/summary.json"
cmp "$out/summary.json" docs/benchmarks/phase16-parallel-iteration8/retrieval/summary.json
```

Two independent offline invocations produced byte-identical results. A changed fixture was rejected before score computation. [Verification](verification.log) · [Evidence hashes](captures.sha256)
