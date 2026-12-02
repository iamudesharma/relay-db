# Public shopping judgments

The evaluation uses the Qdrant distribution of Amazon's ESCI shopping queries and aligned 384-dimensional multilingual-e5-small product embeddings. The published four-grade judgments distinguish exact matches, substitutes, complements and irrelevant items. The deterministic prespecified sample selects 64 query IDs and all 1,314 distinct products appearing in their 1,315 judgments. Every selection and grade convention appears in the protocol. [Original ESCI dataset and license](https://github.com/amazon-science/esci-data) · [Published vector dataset](https://huggingface.co/datasets/Qdrant/esci-products-multilingual-e5-small-embeddings) · [Protocol](protocol.json)

The query encoder runs outside RelayDB using the model publisher's pinned ONNX model, attention-mask mean pooling, a `query: ` prefix and L2 normalization. One CPU thread encoded all 64 queries. Loading the model plus query encoding took 9.75 seconds on this run. Four products excluded from the judged sample were independently re-encoded with the published `passage: ` convention. Their cosine similarities to the supplied product vectors ranged from 0.99999994 to 1.0. The driver materializes query vectors once and checks their file SHA-256 before querying each backend. No inference runtime is needed by RelayDB. [Encoder and preprocessing](../../../../scripts/phase10/esci_queries.py) · [Model card](https://huggingface.co/intfloat/multilingual-e5-small) · [Model, inputs, query IDs and consistency checks](corpus.json)

The benchmark stores product titles for BM25 and uses the supplied vectors generated from the publisher's full product text. This gives lexical scoring less source material. It compares retrieval over each query's pre-judged candidates and open retrieval over the 1,314-product union. The union contains unjudged cross-query pairs, which the evaluator counts as zero gain. Use the judged-pool results for per-candidate ranking quality. Every search goes through the ordinary authenticated Python HTTP client on loopback. Both backends use the same per-collection graph model, set of vector records, search effort and 64 MiB index limit. [Authenticated evaluation](../../../../scripts/phase10/esci_retrieval.py)

## Reproduce

Obtain the pinned product and judgment parquet files from the published vector dataset. Their SHA-256 digests are recorded in the corpus manifest. Place the official ONNX model and tokenizer under local scratch space. The offline producer requires PyArrow, NumPy, Hugging Face tokenizers and onnxruntime 1.23.2. The online evaluation only needs the standard Python SDK and its websockets dependency.

```sh
src=target/phase10-vector-data
scratch=target/phase10-text
rev=614241f622f53c4eeff9890bdc4f31cfecc418b3
curl --fail --location --output "$scratch/e5-model.onnx" "https://huggingface.co/intfloat/multilingual-e5-small/resolve/$rev/onnx/model.onnx"
curl --fail --location --output "$scratch/e5-tokenizer.json" "https://huggingface.co/intfloat/multilingual-e5-small/resolve/$rev/onnx/tokenizer.json"
python scripts/phase10/esci_queries.py "$src" "$scratch/e5-model.onnx" "$scratch/e5-tokenizer.json" "$scratch/reproduced-shopping" "$scratch/reproduced-manifest.json"
sdks/python/.venv/bin/python scripts/phase10/esci_retrieval.py --relaydb /path/to/frozen/relaydb --backend sqlite "$scratch/reproduced-shopping" target/esci-sqlite-new
sdks/python/.venv/bin/python scripts/phase10/esci_retrieval.py --relaydb /path/to/frozen/relaydb --backend native "$scratch/reproduced-shopping" target/esci-native-new
```

The repository stores only IDs, derived timings, numerical metrics and checksums. Original product texts, embedding weights and source parquet files stay in scratch space.

## Authenticated results

Both fresh roots completed 640 measured searches, indexed all 1,314 vectors, and verified the derived indexes. Every returned list matched across stores. The frozen executable SHA-256 was `f993b563243d2c8c06af37bfe0b543dba58816505a3b4b8244b2fabee0466834`. Each search included SDK serialization, query analysis, loopback HTTP, authentication, database work and response decoding. All hits carried the expected scoped product evidence. Every filtered hit satisfied the supplied candidate-ID constraint. [SQLite summary](sqlite/summary.json) · [Native summary](native/summary.json) · [SQLite raw requests](sqlite/requests.jsonl) · [Native raw requests](native/requests.jsonl)

| Pool | Method | nDCG@10 | E/S Recall@10 | E/S Precision@10 | E/S MRR@10 | Exact-grade hit@1 | p95 SQLite / native ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| judged | bm25 | 0.724 | 0.514 | 0.773 | 0.871 | 0.672 | 4.64 / 4.17 |
| judged | exact | 0.808 | 0.596 | 0.858 | 0.915 | 0.672 | 3.97 / 5.41 |
| judged | hnsw | 0.808 | 0.596 | 0.858 | 0.915 | 0.672 | 4.90 / 4.93 |
| judged | rrf | 0.801 | 0.587 | 0.855 | 0.926 | 0.688 | 4.69 / 5.74 |
| judged | normalized | 0.801 | 0.587 | 0.853 | 0.935 | 0.672 | 5.35 / 4.61 |
| union | bm25 | 0.689 | 0.484 | 0.723 | 0.861 | 0.656 | 4.09 / 4.66 |
| union | exact | 0.740 | 0.518 | 0.767 | 0.885 | 0.672 | 5.99 / 5.60 |
| union | hnsw | 0.738 | 0.515 | 0.766 | 0.883 | 0.672 | 4.74 / 5.11 |
| union | rrf | 0.743 | 0.526 | 0.781 | 0.889 | 0.641 | 5.86 / 6.05 |
| union | normalized | 0.752 | 0.529 | 0.791 | 0.915 | 0.656 | 5.98 / 6.20 |

On the complete 1,314-product union, HNSW returned a mean 0.9953 Recall@10 against exact Float32 ground truth, with 4.74 ms SQLite and 5.11 ms native p95. This meets the proposed recall and latency thresholds on this particular fixture. Within the narrow judged pools, ten queries actually used HNSW, and 54 used exact filtering. The combined mean Recall@10 against exact search was 1.0. The response flags all 64 union approximate searches and rank-window-truncated fusion results as incomplete.

The derived text/vector index reported 17,695,854 retained bytes on each store. Rebuild/verify took 778/75 ms on SQLite and 811/49 ms on native. Those durations include one loopback request per operation. The limits, candidate counts, full returned IDs and score denominators are in the raw traces. These results apply to the sampled query groups, cached derived snapshots and their specific retrieval methods.
