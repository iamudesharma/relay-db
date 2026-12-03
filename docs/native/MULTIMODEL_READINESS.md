# Experimental graph and exact-vector records

Enable `relay-core/native-multimodel` and select native storage on a dedicated root. The embedded `Tenant` methods use the same authentication, collection grants, partition routing, work queues, byte admission and commit coordinator as the existing runtime. The graph and vector record namespaces cannot be addressed through public document collection names. Indirect reads stay within the caller's model collection and partition. Point lookups and traversals run on native snapshots. SQLite returns an explicit unsupported response for model operations.

## Shard-local transaction

`Tenant::model_transact(collection, operations, idempotency)` accepts 1–32 ordered operations. It can write ordinary documents in authorized collections, nodes, directed edges and Float32 vectors in one partition. Adjacency, declared document indexes, the receipt, and ordered outbox events share the same logical commit. Endpoint checks see nodes created earlier in that request. A missing endpoint or unique conflict rolls back the entire request. Identity and routing come from one authenticated partition handle. The API cannot express a cross-shard atomic operation.

Nodes and edges have separate unique IDs. Facts carry a half-open validity interval, source evidence and an inferred flag. Nodes carry JSON properties. Edge updates replace stale adjacency in both directions. `graph_node` and `graph_edge` return the full recorded fact. `traverse` uses incoming or outgoing adjacency keys and optional relationship type. It filters edges and endpoint nodes by the caller's time, deduplicates visited vertices and emitted edges, and supports one or two hops. The caller chooses a result limit up to 100 and an examination limit up to 4,096 adjacency records. Exceeding the work limit returns overload. Graph deletion, general path expressions and openCypher are outside this experimental API.

## Exact vector retrieval

The authoritative record contains length-prefixed JSON metadata and contiguous little-endian Float32 components in the existing overflow-capable B+tree. Supported dimensions are 384, 768, 1536 and 3072. Replacement and deletion are transactional. Input contains at most 16 bounded metadata fields. Exact search scans eight records at a time from one pinned root, applies dimension and metadata-equality filters, and retains up to 100 neighbors. All distances use scalar Float64 accumulation. Higher scores rank first, including negative Euclidean distance, with ascending vector ID for ties. Cosine rejects a zero query and skips zero-norm candidates. Results include the vector ID and score. The `embedding` method retrieves metadata and values.

Exact search and traversal reserve native scratch memory and use the runtime's bounded memory-reader slots. The caller owns returned values. Searching for cosine neighbors has linear cost in eligible vectors and dimension. Tests compare cosine, dot product and Euclidean output against the pre-existing reference scorer. The graph fixture checks incoming and outgoing paths, temporal changes, redirected edges, malformed transactions, tenant isolation, collection grants and backup restoration of graph, index and vector records.

## Reproduction

```bash
cargo test -p relay-core --features native-multimodel --test native_models --test native_indexes
cargo test -p relay-core --features native-storage interrupted_build_resumes
python3 scripts/benchmark_phase82_models.py --output "$(mktemp -d)"
```

The benchmark uses a fresh native data root for every trial. It records the binary and build-input hashes, host load, peak process RSS, user/system CPU, request latency and throughput for each operation. The one-shard fixture contains 129 nodes, 128 edges and 128 vectors. It covers low- and high-degree adjacency, bounded two-hop traversal, temporal edge changes, batched embedding insertions, random lookup, filtered exact retrieval, 3072-dimensional replacement, deletion, and concurrent searches and writes. The footprint includes the shard data file and uncheckpointed WAL, including indexes and durable events. Its denominator counts authoritative node and edge JSON and vector payload bytes. This is a small, warm embedded fixture. It does not establish graph retrieval quality or a comparative production performance claim.

The trial manifests identify the executables and build inputs by SHA-256. Some historical source versions are absent from the archived patches. The command above takes a new source snapshot from the current checkout and writes the new trials to a separate directory. [Final model trials](../benchmarks/phase8-2-native/models-final) · [Final build manifest](../benchmarks/phase8-2-native/models-final/build.json) · [Earlier model trials](../benchmarks/phase8-2-native/models)

### November 30 Apple Silicon observations

Three independent release-process trials completed with the runtime memory accounting enabled. One-minute host load averages at trial start ranged from 34.1 to 38.7 during concurrent qualification. The table gives the median of each trial's request p95. A traversal request can return multiple edges.

| Operation | Request p95 |
| --- | ---: |
| Indexed node lookup | 29.9 µs |
| Durable atomic edge insertion | 55.18 ms |
| Outgoing 64-edge scan | 406 µs |
| Bounded two-hop traversal returning 100 edges | 734 µs |
| Random embedding lookup | 37.1 µs |
| Scalar filtered cosine top-5 | 290 µs |
| Durable four-vector insertion | 46.06 ms |
| Concurrent search and durable replacement, both complete | 40.95 ms |

Peak process RSS ranged from 9,732,096 to 10,387,456 bytes. The live shard occupied 12,288 data-file bytes and 5,021,036 WAL bytes at the populated-fixture measurement, or 6.50 bytes per byte of fixture model payload. This includes events and superseded WAL frames before checkpoint. The raw files include every sample count, throughput and host load average.
