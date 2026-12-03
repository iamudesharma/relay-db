# Phase 11 · Unified GraphRAG

RelayDB now stages, publishes, replaces and deletes knowledge sources through the existing authenticated runtime. One partition transaction publishes each source version together with its text chunks, graph facts, stored Float32 embeddings and search invalidations. Context queries return attributable evidence, paths, ranking and temporal validity. SQLite remains the production default. The same API is available on experimental native storage. [Architecture](graphrag/ARCHITECTURE.md) · [Ingestion](graphrag/INGESTION.md)

## Publish and query a source

Use a graph-enabled server and a writer credential for the collection. An application can supply its own text, structured fields, entities, temporal relationships and compatible embeddings. This Python example uses lexical retrieval and an exact catalog identifier.

```python
await client.graphrag("knowledge", {"op": "configure", "definition": {
    "source": "nodes", "model": "catalog", "model_version": "1", "dimensions": 384,
    "max_records": 512, "max_index_bytes": 8 << 20,
}})
job = {"source_id": "dock-manual", "job_id": "dock-v1"}
await client.graphrag("knowledge", {"op": "begin", **job, "version": 1, "parts": 1,
    "locator": "catalog/manuals/dock"})
await client.graphrag("knowledge", {"op": "stage", **job, "part": 0, "data": {
    "text": "The travel dock supports 65 W charging.", "identifiers": ["SKU/42"],
    "entities": ["travel-dock"], "properties": {"power_w": 65},
}})
await client.graphrag("knowledge", {"op": "publish", **job})
context = await client.graphrag("knowledge", {"op": "context", "query": {
    "valid_at": 0, "retrieval": {"mode": "identifier", "id": "SKU/42"},
    "limits": {"max_records": 4, "max_bytes": 8192, "max_tokens": 8192, "timeout_ms": 250},
}})
assert context["evidence"][0]["source_id"] == "dock-manual"
```

`status` reports current publication, monotonic source versions, recent job states and staged part numbers. Retrying a stage with unchanged content is idempotent. `cancel` retires an unpublished draft. `delete` checks the expected current version. An optional provider may propose text structure and vectors. Optional reranking can reorder existing authorized evidence. Neither step is required to use the database. [Provenance and corrections](graphrag/PROVENANCE.md) · [Evidence and voice integration](graphrag/CONTEXT_ASSEMBLY.md)

The CLI, MCP, Agent Skills and Studio expose the same scoped workflow through their existing discovery surfaces. The embedded Rust API and authenticated Python, JavaScript and Dart SDKs share the typed command. [Tool and SDK surfaces](graphrag/RETRIEVAL.md) · [Evaluation and execution evidence](graphrag/BENCHMARKS.md)

On 64 independently labeled HotpotQA bridge questions, exact vector retrieved 82.0% of gold source articles in its top three. Hybrid fusion retrieved 77.3%, BM25 64.8% and graph-filtered vector 53.1%. Every returned quotation matched its recorded source. The graph signals in this fixture come from exact title mentions. [Quality, latency and coverage](graphrag/BENCHMARKS.md)

Both backends completed every arrival in the matched three-minute 60-workflow/s mixed run. Fenced context p95 was 8.78 ms on SQLite and 8.26 ms on native. The 180-workflow/s runs met the context latency target and missed the acceptance gate because of driver scheduling and bounded admission. [Mixed workload and recovery](graphrag/BENCHMARKS.md#mixed-load-at-180-workflows-per-second)

Each source is bounded to six 4 KiB chunks and one shard transaction. The current projection removes obsolete quotations on replacement and deletion. Historical version status and existing temporal graph fields remain available under their retention limits. Archived quotations for retired source versions, automated global summarization and dedicated-host native production qualification remain open. [Production gates](native/PRODUCTION_READINESS.md)
