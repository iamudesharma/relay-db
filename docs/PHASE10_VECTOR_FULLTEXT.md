# Phase 10 · Vector, text and multi-model retrieval

A graph-enabled RelayDB server now ranks documents, graph nodes and authoritative Float32 embeddings on SQLite or the experimental native backend. Clients can combine exact or approximate neighbors, positional BM25 and temporal graph eligibility in one authenticated request. SQLite remains the production default. The [Phase 9 graph measurements](graph/BENCHMARKS.md) and the [native storage qualification](PHASE8_6.md) remain separate baselines.

## Use the API

Build the CLI with `cargo build --release -p relay-cli --features graph`. Provision a tenant or use an existing partition credential with a collection grant. The following Python example assumes an authenticated `RelayClient` named `client`. It creates a collection definition, a vector and a product document in one shard-local transaction. Supply embeddings from the application's model. The one-hot vector here makes the example reproducible.

```python
embedding = [1.0] + [0.0] * 383
space = {"model": "demo", "model_version": "1", "dimensions": 384, "metric": "cosine"}
await client.graph_transact("products", [
    {"op": "define_search_index", "value": {
        **space, "source": "documents", "max_records": 512, "max_index_bytes": 4 << 20}},
    {"op": "upsert_vector", "value": {
        "id": "v-dock", "values": embedding, "metadata": {"model": "demo", "model_version": "1"}}},
    {"op": "document", "value": {"op": "upsert", "collection": "products", "document": {
        "id": "dock", "body": {"text": "folding travel dock", "identifiers": ["SKU-84.A"],
        "in_stock": True, "price": 49, "evidence": "catalog/dock", "embedding_id": "v-dock"}}}},
], idempotency_key="catalog-import-1")
await client.search("products", {"op": "rebuild"})
result = await client.search("products", {"op": "query", "query": {
    "valid_at": 1, "text": {"mode": "phrase", "text": "travel dock"},
    "vector": {"model": "demo", "model_version": "1", "distance": "cosine", "embedding": embedding},
    "filter": {"equal": {"in_stock": True}, "ranges": [{"field": "price", "max": 50}]},
    "mode": "auto", "fusion": "rrf", "limit": 5, "timeout_ms": 250,
}})
assert [hit["id"] for hit in result["hits"]] == ["dock"]
```

The same `search` command is available to JavaScript, Dart and Rust clients. Python, JavaScript and Dart use the existing authenticated SDK transport. The Rust `send_search` example uses the WebSocket dispatcher. Responses include the executed plan, embedding-space identity, watermark, completeness flag, candidate count and per-hit vector and text scores. A subsequent page carries `next_offset` and the original `expected_watermark`. A changed collection returns `RESYNC_REQUIRED`. [Typed request](../crates/relay-core/src/retrieval/mod.rs) · [SDK verification](benchmarks/phase10-vector-fulltext/verification/README.md)

| Operation | Contract |
| --- | --- |
| `graph_transact` with `define_search_index` | Configure one source, model version, dimension, metric, record limit and memory allowance per tenant, partition and collection. Existing data is checked during read or build. |
| `graph_transact` with `put_vector` and `search` with `get_vector` | Commit typed vector properties with the authoritative Float32 record and read them by ID under the collection grant. |
| `search` with `query` | Rank authorized candidates using `exact`, `hnsw` or `auto` and optional BM25. `terms`, `all`, `phrase`, `prefix` and case-sensitive `identifier` modes are available. |
| `status`, `rebuild`, `verify`, `release` | Inspect source/index watermarks, build on a maintenance worker, check source and graph integrity, or free the resident index. The three maintenance commands require a collection writer. |
| `index_turn` | Project a finalized, fenced conversation turn into the private `voice` collection with evidence and an optional existing embedding. A context query can carry a live generation and turn fence. |

## Engineering results

| Question | Measured outcome |
| --- | --- |
| Which graph resource refused operations? | Both instrumented 60-second controls attributed every graph refusal to two shared foreground search permits. Native recorded 277 and SQLite 806. Both verified 499,200 events after reopening. [Rejection sites and retained WAL](benchmarks/phase10-vector-fulltext/hardening/README.md) |
| Does approximate search meet 0.95 Recall@10? | For 100,000 real 384-dimensional product vectors the resident Rust index reached 0.978 at 1.82 ms p95, consuming 158.58 MiB. Its footprint exceeds the authenticated runtime's 96 MiB per-index ceiling. The 100,000-row uniform synthetic test reached 0.244 even at search effort 512. [Vector benchmarks](vector/BENCHMARKS.md) |
| Does filtering change ANN quality? | At 10,000 durably stored ESCI rows, unfiltered HNSW reached 0.981 Recall@10. Forcing HNSW with a 1% filter reached 0.472. Exact filtered retrieval recovered every reference hit at 1.01 ms p95 on SQLite and 2.12 ms on native. [Durable results](benchmarks/phase10-vector-fulltext/vector/durable-reconciled.jsonl) |
| Does full-text search retrieve judged documents? | Across 300 SciFact queries and 5,183 articles, RelayDB BM25 reached 0.791 Recall@10 and 0.662 nDCG@10. Tantivy reached 0.661 nDCG@10 with lower latency and memory use in the embedded controls. [Full-text evaluation](fulltext/BENCHMARKS.md) |
| What happens when similar products violate customer constraints? | Across 32 preregistered customer scenarios, graph-filtered RRF reached 0.990 nDCG@3 and zero hard violations. All 49 hits had supporting relationships. Authenticated p95 reached 57.81 ms on SQLite and 20.32 ms on native. [Customer scenarios](benchmarks/phase10-vector-fulltext/customer/README.md) |
| Does hybrid search always improve real shopping relevance? | For 64 externally judged queries, exact semantic ranking led the restricted judged pool at 0.808 nDCG@10. Across the 1,314-product union, normalized fusion reached 0.752 versus 0.740 for exact vectors. The union contains unjudged pairs. [ESCI results](benchmarks/phase10-vector-fulltext/shopping/README.md) |
| Can the authenticated runtime serve 10,000 vectors? | The final release completed all 512 queries across both backends. For 384-dimensional ESCI vectors at efSearch 96, broad HNSW reached 0.981 Recall@10 at 5.17 ms p95 on SQLite and 6.86 ms on native. Warm full exact scans reached 10.10 and 13.70 ms p95. [HTTP scale results](benchmarks/phase10-vector-fulltext/vector/http-scale/README.md) |
| How did retrieval behave during sustained writes and background rebuilds? | Each backend completed a 20-minute authenticated embedded window with zero refusals or missed arrivals and recovered 12,000 events. Fenced context p95 was 5.07 ms SQLite and 4.91 ms native. Peak sampled RSS was 11.39 and 13.44 MiB. The fixture used a small catalog and two foreground arrivals per second. [Sustained capture and workload](benchmarks/phase10-vector-fulltext/mixed/README.md) |

## Implementation and scope

- **Vector storage and execution.** The existing Float32 records remain authoritative. Flat exact search preserves the scalar reference scores. The rebuildable HNSW handles insertions, replacement, tombstones and bounded traversal, including filtered queries. The service exposes freshness and fallback choices. Disk-resident ANN and default quantization require additional qualification. [Architecture and licensing](vector/ARCHITECTURE.md) · [Exact search](vector/EXACT_SEARCH.md) · [HNSW](vector/HNSW.md) · [Quantization](vector/QUANTIZATION.md)
- **Graph and lexical retrieval.** Graph eligibility, relationship evidence and ranking share one transaction snapshot. A lexical prefix or phrase operates on positional postings. Applications can look up exact identifiers including punctuation. Weighted reciprocal rank and normalized score fusion operate on bounded candidate windows. [Filtering and explanations](vector/FILTERING.md) · [Text architecture](fulltext/ARCHITECTURE.md) · [BM25](fulltext/BM25.md)
- **Recovery and operations.** Collection definitions and invalidations commit with records and outbox events. Derived indexes recover by rebuilding. The database limits resident bytes, maintenance concurrency, query deadlines, scan work and output size. The authenticated network and embedded sustained workload captures measure different paths. [Consistency and memory budgets](vector/CONSISTENCY.md) · [Sustained mixed workload](benchmarks/phase10-vector-fulltext/mixed/README.md) · [Source and reproduction](benchmarks/phase10-vector-fulltext/README.md)

The earlier six synthetic graph scenarios and the new benchmarks have different datasets, cutoffs and judgments. Neither the graph feature nor these retrieval measurements establish dedicated-host storage performance, physical power-loss safety, or production promotion. [Production gates](native/PRODUCTION_READINESS.md)
