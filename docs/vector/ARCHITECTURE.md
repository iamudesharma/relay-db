# Vector and text retrieval architecture

RelayDB stores each authoritative Float32 vector in its existing tenant, logical partition and collection. A writer configures one search definition per collection in a shard-local model transaction. The definition fixes the source, model name, model version, dimension, distance metric, index capacity, memory allowance and HNSW settings. The same transaction can include documents, vectors, labeled nodes, relationships, receipts and durable events. The default database remains SQLite. The optional graph build enables the same typed search API with the experimental native adapter. [Transaction engine](../../crates/relay-core/src/native_tenant.rs) · [API and wire examples](../PHASE10_VECTOR_FULLTEXT.md)

| Source | Indexed identity and metadata |
| --- | --- |
| `nodes` | Graph node ID, typed properties, labels, valid interval, evidence, record version and recording timestamps. The optional `embedding_id` resolves inside the same collection. |
| `documents` | Document ID, version and JSON fields. Optional `text`, string array `identifiers`, `embedding_id`, `evidence`, `valid_from` and `valid_until` supply search data. The document API does not store creation and modification times. |
| `vectors` | Embedding ID, version, Float32 values and legacy string metadata. The additive `put_vector` operation also stores typed JSON properties on the vector. These support scalar equality and range filters, a validity interval, searchable text and exact identifiers. Writes after definition creation record modification times and known creation times. Older creation times remain unknown. |

Stable IDs, model identities, dimensionality and finite components are checked. Supported dimensions are 384, 768, 1536 and 3072. A zero-norm stored vector is eligible for text retrieval and excluded from cosine ranking. Cosine queries require a nonzero norm. Search uses descending similarity, dot product or negative Euclidean distance. Every numeric result identifies its embedding space and contributing vector version. SQLite uses the existing Float32 little-endian document representation and native uses its binary vector envelope. [Storage implementation](../../crates/relay-core/src/native_models.rs) · [Exact scoring](EXACT_SEARCH.md)

`put_vector` accepts an `embedding` in the existing wire format and a separate `properties` object with up to 32 fields and 8 KiB of encoded JSON. A typed field must have a unique name across both maps. Model identity and evidence stay in the embedding's metadata. Optional integer `valid_from` and `valid_until` form a half-open interval. An omitted or null endpoint is unbounded. Use strings for exact identifiers in the `identifiers` array. A legacy `upsert_vector` fully replaces the record, clearing prior typed properties. Both operations use the same collection authorization, transaction, event and search watermark. [Round-trip and rollback tests](../../crates/relay-core/tests/phase10_vector_properties.rs)

SQLite persists the property object alongside the vector. Native stores it inside the existing length-delimited metadata section under a reserved NUL-prefixed key. The Phase 10 reader removes the internal key before returning legacy embedding metadata and charges nested JSON decoding on bounded retrieval. Existing native vector files remain readable. Typed writes require a Phase 10-aware writer and reader to preserve and interpret the extension. [Native encoding](../../crates/relay-core/src/native_models.rs)

Use a reader credential granted access to the collection to look up a vector by ID. The lookup reads the record, collection definition and watermark from one storage snapshot. It checks finite values, model version and dimensions before returning the full vector. The result also identifies the tenant, partition, collection and metric. A lookup returns the stored validity properties even for an expired record. Use a search with `valid_at` for temporal eligibility. [Typed query and result](../../crates/relay-core/src/retrieval/mod.rs)

```javascript
const {record, watermark} = await client.search("products", {op: "get_vector", id: "sku-42"});
const {embedding, properties, version, created_at_ms, modified_at_ms} = record;
```

## Algorithm decisions

| Source | Decision |
| --- | --- |
| Hierarchical navigable small-world graphs | Bound degree, build effort, search effort, live capacity and working memory. Keep exact search available and measure approximate recall against it. [Malkov and Yashunin](https://arxiv.org/abs/1603.09320) · [Rust implementation assessment](HNSW.md) |
| pgvector, Qdrant and filter-aware graph search | Select exact scoring for a small eligible set. Bounded graph search can navigate through an ineligible record inside an authorized collection, and only eligible candidates may enter results. Measure the quality of selective filters separately. [pgvector](https://github.com/pgvector/pgvector) · [Qdrant filtering](https://qdrant.tech/documentation/search-design/vector-search-filtering/) · [ACORN research](https://arxiv.org/abs/2403.04871) |
| Faiss, USearch and DiskANN | Keep bounded resident HNSW and page-wise authoritative exact fallback. Vector-source collections can opt into persistent Int8 or Float16 candidate scans with exact Float32 reranking. Disk graph navigation and product-codebook training remain research. [Faiss](https://github.com/facebookresearch/faiss) · [USearch](https://github.com/unum-cloud/usearch) · [DiskANN](https://github.com/microsoft/DiskANN) · [Disk design and measurements](DISK_BACKED_ANN.md) |
| Tantivy, SQLite FTS5 and BM25 | Use an in-process positional posting list and reuse the memory service's Unicode tokenization. Scope term statistics to the collection. Compare ranking against the independent implementations. [Tantivy](https://github.com/quickwit-oss/tantivy) · [SQLite FTS5](https://sqlite.org/fts5.html) · [Lexical architecture](../fulltext/ARCHITECTURE.md) |
| Reciprocal Rank Fusion | Combine ranks from validated candidate lists using weighted reciprocal rank with a fixed constant of 60. Also offer weighted min–max normalization over the returned lists. Hard filters run before ranking. [Original RRF paper](https://cormack.uwaterloo.ca/cormack/cormacksigir09-rrf.pdf) · [Query execution](FILTERING.md) |

RelayDB's retrieval and storage integration uses the workspace MIT license and existing Rust dependencies. The comparison programs and their separate licenses do not become RelayDB runtime dependencies. The vector and lexical reports identify benchmark-only libraries, tool versions and data sources. [HNSW dependencies and references](HNSW.md) · [Text components](../fulltext/ARCHITECTURE.md) · [Repository license](../../LICENSE)
