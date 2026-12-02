# Phase 10.1 · Scalable retrieval

RelayDB can now admit a larger vector collection through opt-in persistent Int8 and Float16 candidate files. The authorized query planner chooses among identifier lookup, structured and graph filtering, exact vectors, resident HNSW, disk candidates and lexical ranking. SQLite is the production default. Native storage remains experimental. [Phase 10 baseline](PHASE10_VECTOR_FULLTEXT.md) · [Production gates](native/PRODUCTION_READINESS.md)

## Observed results

| Workload | Result |
| --- | --- |
| 10,000 and 100,000 real ESCI vectors across eight selectivity levels | With 1% eligibility and efSearch 96, forced ANN Recall@10 reached 0.609 and 0.378 respectively. Exact search preserved all reference hits. The planner favors exact for sets up to 128 vectors or at most 10% selectivity. |
| Uniform 100,000-vector comparison | The default index reproduced 0.24375 on the original 16 queries at efSearch 512. On 32 new holdouts, RelayDB reached 0.272 and Faiss 0.353 under matched M and effort. The explicit RelayDB graph reached all nodes from its entry. Lower retained degree and pruning differences remain relevant to the quality gap. |
| 100,000 real ESCI vectors, disk codecs | All 64 queries completed with Recall@10 of 1.000 across eight holdouts per arm. Int8 at ef128 reached 178.75 ms p95 SQLite and 207.12 ms native under shared-host conditions. The serialized code file used 42.33 MB. |
| One million clustered 384-dimensional vectors, SQLite and native | Int8 reached Recall@10 of 1.000 on four held-out queries per effort. SQLite measured 1.897–1.915 s p95 and 9.47 MiB peak process RSS. Native measured 1.795–1.940 s p95 and 36.44 MiB peak RSS. The Int8 file occupied 423,237,880 bytes on each backend. Float16 verified on both and exceeded the query read cap. All 16 affected exact fallback requests reached the two-second deadline. |
| 10,000 clustered vectors at 768, 1536 and 3072 dimensions | Across both backends and codecs, all 192 served queries reproduced the ordered exact top ten. At ef128, Int8 p95 ranged from 39.59–46.01 ms at 768 dimensions to 154.48–172.12 ms at 3072 dimensions. These runs shared the host with one Cargo release job. |
| SciFact, 5,183 articles and 300 labeled queries | Compact lexical charge fell from 345,811,479 to 64,515,339 bytes. Ordered top-ten matches were identical on all 300 queries. The authenticated embedded catalog built and verified on both stores under the existing 96 MiB ceiling, retaining 84,315,036 charged bytes including metadata and reserved vector arrays. |

[Planner and uniform-vector analysis](vector/QUERY_PLANNER.md) · [Persistent vector captures](benchmarks/phase10-1-scalable-retrieval/disk/README.md) · [SciFact and independent controls](fulltext/SCALABILITY.md)

## Configure and inspect

A vector-source `define_search_index` accepts `vector_storage` set to `resident`, `disk_int8`, or `disk_float16`. SQLite and native use the same authenticated search contract. Build the derived file with `search` and `rebuild`. Check source and indexed watermarks, readiness, retained bytes and persistent bytes with `status`. `verify` performs a full file validation. A request can set `require_complete` or a `min_recall` floor to require exact ranking within its budget. The response reports its selection and fallback through `plan_details` alongside `approximate` and `incomplete`.

The disk candidate engine scans bounded contiguous blocks and reranks a bounded set of IDs against the authoritative Float32 rows. It uses a portable sequential scan rather than a disk-resident graph traversal. Snapshot files bind to database root, collection and source watermark. Corruption, source mutations and budget exhaustion lead to an explicit exact fallback or bounded refusal. Resident HNSW continues as the default and has a separately tested snapshot codec. Compact lexical posting lists remain rebuildable in memory. [Disk design and limits](vector/DISK_BACKED_ANN.md) · [Snapshot validation and privacy](vector/INDEX_SNAPSHOTS.md) · [Quantization](vector/QUANTIZATION.md)

The measured large disk scans serve memory-constrained workloads with looser deadlines. Million-vector real embeddings and wider collections, disk graph traversal, disk-backed lexical segments and dedicated-host qualification remain open. The historical 384–3072 dimension and exact disk-streaming matrix is preserved. [Baseline and capture inventory](benchmarks/phase10-1-scalable-retrieval/README.md)
