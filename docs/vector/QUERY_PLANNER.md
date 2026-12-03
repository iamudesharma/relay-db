# Cost-based retrieval planning

The authenticated query uses one authorized collection and source snapshot. The planner first resolves bounded graph eligibility and explicit record IDs. For node equality and label criteria, it probes the existing ordered index before choosing a bounded metadata scan. Typed, temporal and graph filters remain mandatory. Identifier-only requests read the literal identifier dictionary and validate each matching row's full eligibility. Lexical-only requests evaluate postings without scoring vectors. Hybrid requests rank each requested component and merge only the configured rank windows. [Planner](../../crates/relay-core/src/retrieval/query.rs) · [Typed protocol](../../crates/relay-core/src/retrieval/mod.rs)

## Exact and approximate selection

- An explicit exact mode, `require_complete`, or a vector `min_recall` floor selects exact scoring. Any valid floor between zero and one requires an exact path because an arbitrary query has no general HNSW recall guarantee. Hybrid `require_complete` returns a bounded overload when the component windows would truncate its fusion.
- Small eligible sets and graph-selected candidates use exact scoring. Automatic mode protects sets of 128 or fewer vectors and filters covering at most 10% of live vectors. Explicit HNSW remains useful for diagnostic measurements with strict filtering at result selection.
- For broader candidates, the planner compares eligible count × dimensions with an effort × connectivity × dimensions proxy. The deadline branch estimates 500 score components per microsecond from the cost range of resident exact retrieval in the measured profile. Exact costs over twice the graph proxy favor ANN. The estimate orders choices. It is separate from the enforced deadline, permission checks, record limits and index admission.
- A compatible, ready resident or configured disk candidate index can serve the source watermark. Otherwise, the query falls back to authorized exact streaming or a small read-snapshot lexical rebuild where the request permits it. Resource limits remain in force. [Index readiness and snapshots](INDEX_SNAPSHOTS.md) · [Disk candidates](DISK_BACKED_ANN.md)

Responses retain the existing `plan`, `eligible`, `watermark`, `approximate` and `incomplete` fields. Additive `plan_details` reports the selection reason and candidate source, participating vector cardinality and a scoring-work estimate where available, and the fallback reason where applicable. The identifier eligible count is the exact-key matches surviving all hard conditions. A returned approximate result remains labeled incomplete even when it contains K rows. [Planner acceptance and consistency tests](../../crates/relay-core/tests/phase10_1_planner.rs)

## Evidence from eight selectivity levels

Both cohorts used 32 disjoint held-out E5 product vectors, cosine distance, M=12, construction effort 64 and efSearch 96. The same deterministic eligibility partition was applied to exact source slots and graph results. Counts were computed from all eligible slots before scoring. Exact timings start after that list is prepared. Rust low-level search omits database authorization, transport and storage overhead. Each case runs on a shared development host. [Configuration and SHA-256 inventory](../benchmarks/phase10-1-scalable-retrieval/planner/esci/manifest.json) · [Raw queries and recall reconciliation](../benchmarks/phase10-1-scalable-retrieval/planner/esci/summary.jsonl)

| Selectivity | 10K exact p95 ms | 10K forced ANN p95 ms / Recall@10 | 100K exact p95 ms | 100K forced ANN p95 ms / Recall@10 |
| --- | ---: | ---: | ---: | ---: |
| 0.01% | 0.002 | 2.055 / 0.188 | 0.047 | 3.567 / 0.013 |
| 0.1% | 0.113 | 2.407 / 0.131 | 0.396 | 3.706 / 0.075 |
| 1% | 0.107 | 1.827 / 0.609 | 2.553 | 1.365 / 0.378 |
| 5% | 0.669 | 0.880 / 0.875 | 8.773 | 2.671 / 0.753 |
| 10% | 1.169 | 1.045 / 0.928 | 11.404 | 3.734 / 0.916 |
| 25% | 2.232 | 1.384 / 0.966 | 20.231 | 4.887 / 0.984 |
| 50% | 3.245 | 1.576 / 0.978 | 99.285 | 2.994 / 0.991 |
| 100% | 6.421 | 3.623 / 0.991 | 63.512 | 2.951 / 0.997 |

Recall divides by the smaller of ten and the available exact matches. None of the forced ANN queries returned an ineligible ID. At 10K with 1% eligibility, 23 of 32 forced probes returned ten results. At 100K with 1% eligibility, only 15 of 32 did. These results motivate an exact preference for sparse filters even when the graph path appears faster. At 25% and above, the measured real corpus generally traded little recall for faster queries. The 96 MiB runtime limit still constrains which resident indexes can admit 100,000 rows. [Phase 10 scale baseline](BENCHMARKS.md) · [Filter-aware graph research](https://arxiv.org/abs/2403.04871)

## Uniform-vector recall investigation

The comparator generates each 384-D coordinate with the Phase 10 deterministic integer generator. Queries 0–15 reproduce the historical experiment, 16–31 are development controls and 32–63 are held out. RelayDB scores cosine with its existing Float32 records and Float64 accumulation. Faiss 1.12.0 normalizes the same Float32 rows and uses inner product. It uses one thread and the same insertion order, M, construction effort and search effort. Both result lists are compared against RelayDB's exact top ten from the same files. The exploratory timing ran with other local development load. [Matched corpus hashes and commands](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/manifest.json) · [Comparative HNSW source](https://github.com/facebookresearch/faiss/blob/main/faiss/impl/HNSW.cpp)

The default RelayDB graph reproduced 0.24375 Recall@10 on the original 16 queries at efSearch=512. On the 32 held-out queries, RelayDB reached 0.27188 and Faiss reached 0.35313 at the same M=12 and efConstruction=64. Both missed 0.95 on this uniform corpus. The comparator observed a distinct quality gap despite identical source vectors. At level zero, RelayDB retained an average 18.27 links per slot compared with Faiss's 23.98, and its measured sampled pairwise cosine between neighbor vectors was 0.0286 compared with 0.0248. RelayDB's explicit links could reach every record from the entry point. Faiss reached 99,999 via explicit links. Reachability alone cannot account for the recall gap. The lower realized branching factor and differing reverse-edge pruning, level assignment and search policies are candidates for follow-up. The comparison does not isolate their respective effects. [RelayDB topology](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/uniform-100k-topology.json) · [Faiss topology and query rows](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/uniform-100k-faiss.jsonl)

A separate 10K uniform control changed only the insertion order. Held-out Recall@10 at efSearch=512 moved from 0.9000 in ascending order to 0.9313 in reverse. This effect is measured at 10K and does not establish how insertion order changes the 100K failure. The Phase 10 matrix also removed 100 entries per built index and enforced exclusion from subsequent results. The new held-out quality controls used fresh graphs. [Insertion-order controls](../benchmarks/phase10-1-scalable-retrieval/planner/insertion-order/summary.jsonl) · [Phase 10 deletion controls](../benchmarks/phase10-vector-fulltext/vector/matrix/)

The stronger configuration raised both M and construction effort. Mean explicit level-zero degree rose to 37.45 for RelayDB and 47.98 for Faiss. Both could reach all 100,000 entries. The strongest probe improved absolute recall for both implementations and still missed 0.95. The configuration also increased construction time and retained RelayDB graph bytes from 166,286,096 to 175,840,640, above the authenticated runtime's 96 MiB ceiling. The automatic planner uses the measured selectivity findings. Default HNSW settings are unchanged. [M24 RelayDB topology](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/uniform-100k-m24-topology.json) · [M24 Faiss topology](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/uniform-100k-m24-faiss.jsonl)

| Index and build configuration | Build s | efSearch 32 | efSearch 96 | efSearch 512 | efSearch 1024 |
| --- | ---: | ---: | ---: | ---: | ---: |
| RelayDB, M12 / efConstruction64 | 118.2 | 0.016 | 0.063 | 0.272 | 0.453 |
| Faiss, M12 / efConstruction64 | 68.3 | 0.053 | 0.109 | 0.353 | 0.547 |
| RelayDB, M24 / efConstruction128 | 314.2 | 0.066 | 0.181 | 0.484 | 0.703 |
| Faiss, M24 / efConstruction128 | 376.4 | 0.072 | 0.219 | 0.575 | 0.794 |

All recall columns use the 32-query holdout. The controls reproduced the original 16 exact and 16 efSearch512 top-ten lists with the same ordered IDs. [Held-out recall, timing and original-query cohorts](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/summary.jsonl) · [Original query parity](../benchmarks/phase10-1-scalable-retrieval/planner/uniform/phase10-parity.json)

## Hybrid ranking controls

Authenticated search exposes the fusion algorithm, positive lexical and vector weights, and a bound on the number of ranks from each component. A narrower fusion window can change the ranking even when both components are exact. The planner reports `incomplete` when a participating component has additional matches outside that window. `require_complete` continues to enforce exact, untruncated fusion within the supplied budget. Each hit carries its participating component ranks and scores. [Query and response types](../../crates/relay-core/src/retrieval/mod.rs)

A 64-case HotpotQA development sweep evaluated four window sizes and four lexical weights for each of the existing fusion algorithms. The highest development nDCG@3 used normalized fusion, a five-candidate window and lexical weight 0.25 with vector weight 1. Its nDCG@3 was 0.834 versus 0.779 for equal-weight RRF and 0.832 for exact vector. Exact vector recovered every support source for 41 questions, compared with 40 for the selected fusion profile. Equal-weight RRF itself varied nonmonotonically across the window sweep. [Split, raw scores and controls](../benchmarks/phase10-2-retrieval-performance/hybrid/)

The fixed development profile improved holdout nDCG@3 relative to equal-weight RRF. Its score exceeded exact vector by 0.0037 with identical Recall@3 and supporting-sentence recall. Its five-candidate window truncated all 64 held-out rankings, and measured latency moved in opposite directions across the two backends. The existing fusion options and defaults remain in service. [Protected holdout results](../benchmarks/phase10-2-retrieval-performance/hybrid/fixed-holdout-summary.json)
