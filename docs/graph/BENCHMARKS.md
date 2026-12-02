# Graph benchmarks

On six labeled product scenarios, graph-plus-vector retrieval achieved Recall@2 of 1.000 with zero hard-constraint violations and supporting graph evidence for every returned product. The graph-only result was 0.917 with the same constraint and evidence coverage. Both backends completed all 96 foreground context assemblies under concurrent graph, vector and event work. [Quality scores](../benchmarks/phase9-graph/release-quality-scores.jsonl) · [Mixed workload](../benchmarks/phase9-graph/release-mixed.jsonl)

At 10,000 nodes and 100,000 edges, both backends completed all 896 measured reads and passed their cached lookup and traversal latency targets. The original native loads at both million-edge sizes stopped at an ingest refusal. The bounded-retry diagnostic finished all four matched cases and recorded one native first-attempt refusal per size when retained WAL approached 512 MiB. SQLite remains the production default. [Original outcomes](../benchmarks/phase9-graph/release-measured.jsonl) · [Durable retry accounting](../benchmarks/phase9-graph/scale-retry/attempts.jsonl)

Run `python3 scripts/benchmark_phase9_graph.py OUTPUT.jsonl BACKEND/MODE/NODES/EDGES ...` from the repository root. The runner builds the locked release example, checks its source hashes before and after compilation and writes one fresh capture. Supply `sqlite` or `native` as the backend. The `scale` mode creates the specified number of graph records and edges in a single tenant partition on a four-shard database. The `quality`, `voice` and `mixed` modes use their own labeled product catalog. Supply `16/16` for their two unused size arguments.

## Measurement definitions

- Scale runs batch at most 32 durable mutations with a distinct retry key. They time cached uniform and skewed point reads, edge lookup, one to three hops, high-degree neighborhoods and repeated updates to hot edges. Every sixteenth generated edge starts at the hub. Each query has an explicit result limit. The capture records visited nodes, examined edges, result counts, work-budget rejections and individual nanosecond samples.
- Quality runs also time 128 complete preference lookups and check the active fact IDs for every response. They use the same six products, Float32 model/version and evidence on both backends. Binary relevance labels and hard exclusions are specified before retrieval. Scenarios cover changing preferences, conflict between an inferred claim and an explicit correction, limited validity, budget, stock, accessory compatibility and semantic intent among eligible products. Exact SKU resolution and an ambiguous brand name are checked separately.
- The vector baseline performs exact cosine ranking. The structured baseline retrieves a bounded explicit set of product records, applies direct price, stock and currency checks, then uses deterministic ID ordering. The graph method adds relationships, temporal policy and exclusions. The hybrid method ranks with exact vectors after the same hard constraints. The fixture uses deterministic synthetic embeddings and measures retrieval mechanics independently of a provider.
- `report_phase9_graph.py` computes Recall@2, Precision@2, MRR and binary nDCG@2 from returned IDs. Precision divides by two even when only one item qualifies. Violation rates and graph-evidence coverage divide by the number of returned items. The report separately records products incompatible with corrected preferences and explicitly returned stale facts. Methods which return no facts have an unavailable stale-fact rate. Results are macro-averaged across scenarios.
- The `voice` control runs the same 96 fenced turns and context requests without concurrent background work. Mixed runs overlap finalized voice turns and context assembly, transactional document/graph/vector updates and event replay. Native runs issue three explicit checkpoints and report coordinator busy time, barriers and physical write bytes. The SQLite research VFS counts completed writes and synchronization calls by file class. Logical input bytes, file length and backend write traffic have separate denominators. These are database measurements within one process.

[Raw captures and reproduction](../benchmarks/phase9-graph/) · [Query limits](QUERY_ENGINE.md) · [Voice context](VOICE_INTEGRATION.md)

## Measured release results

The release example used archived source `a7919ff98b8ccc2690450d6230c0dfcc687ca18f2330e05d3114efa57e5a4674` and executable `9701ced2f48845801925ae3a7f30f35a37ddee766c4de1400701df313318c1c4`. The machine reported arm64, 10 logical CPUs and macOS 27.2.1. Each backend opened a new database. The tests used seed 7204 and four shards with one reader per shard. The scale and quality read loops issued one query at a time. The scale, quality and voice/mixed graph queries used a depth limit of four, 256 nodes, 2,048 edges, 4,096 intermediate results, a 2 MiB query budget, a 128 KiB response budget and a 250 ms deadline. The OS page cache was uncontrolled.

The same release executable returned identical complete one-hop data at the 128 KiB and 2 MiB limits on both backends, including after 20 graph updates and reopening the database. The 4 KiB query exceeded its budget as expected. The build log records compilation of the core and the example in an empty Cargo target. [Warm-history probes](../benchmarks/phase9-graph/release-history-probe.jsonl) · [Release build log](../benchmarks/phase9-graph/release-history-probe-console.log)

### Cached graph reads

The 10,000-node and 100,000-node fixtures average ten outgoing edges per node. The million-node fixture averages one. Every sixteenth edge originates at the hub. Each read plan attempted 128 measured requests following one warm-up. Latencies are nearest-rank p95 milliseconds for successful reads. The last column counts requests rejected by admission or work budgets across all seven plans. A proposed target passes only when its p95 is below the threshold and every measured request for that plan succeeded.

| Nodes / edges | Backend | Hub degree | Uniform ID <1 | Skewed ID <1 | Edge ID | One hop <1 | Hub <1 | Two hops <5 | Three hops | Rejected / offered |
|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 / 100,000 | native | 6,260 | 0.050 | 0.041 | 0.074 | 0.272 | 0.088 | 0.622 | 0.646 | 0 / 896 |
| 10,000 / 100,000 | SQLite | 6,260 | 0.050 | 0.030 | 0.094 | 0.244 | 0.151 | 1.69 | 1.14 | 0 / 896 |
| 100,000 / 1,000,000 | SQLite | 62,510 | 0.291 | 0.037 | 0.657 | 2.04 | 0.164 | 1.43 | 0.712 | 0 / 896 |
| 1,000,000 / 1,000,000 | SQLite | 62,501 | 0.792 | 0.077 | 0.874 | 0.445 | 0.163 | 0.290 | 0.291 | 0 / 896 |

SQLite one-hop p95 at 100,000 nodes and one million edges was 2.04 ms against the 1 ms target. All 128 reads completed. Native refused an ingest batch before reaching the timed reads in both million-edge fixtures.

An independent ring-and-hub reference calculation reconciled every offered result count across the four original scale cases that reached the read phase. All 3,584 measured reads completed and returned 20,720 rows in total. The limit-8 neighbors query counts parallel relationships, while breadth-first traversal returns distinct reached nodes up to its limit of 16. [Cardinality checks](../benchmarks/phase9-graph/release-cardinality-checks.jsonl)

### Durable graph write traffic

Node and edge rates divide batched durable mutations by time inside their commit calls. Hot update p95 covers 128 single-edge changes. Amplification divides bytes written during ingestion by serialized input mutation bytes. WAL and data columns cover each entire case. Native counters measure appended WAL and data-file writes. SQLite columns measure successful VFS writes to WAL and database files. The raw SQLite counters also include journal or other reported file classes. RSS is the whole-process high-water mark. File length is the sum of files immediately before the temporary database closed.

| Nodes / edges | Backend | Nodes/s | Edges/s | Hot update p95 ms | Ingest amplification | WAL / data MiB | File MiB | CPU s | RSS MiB |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 / 100,000 | native | 3,677 | 3,893 | 9.01 | 25.34× | 113.8 / 404.9 | 247.1 | 9.0 | 22.2 |
| 10,000 / 100,000 | SQLite | 26,129 | 18,967 | 1.22 | 65.91× | 999.8 / 354.9 | 95.2 | 5.5 | 10.4 |
| 100,000 / 1,000,000 | SQLite | 19,524 | 14,936 | 0.346 | 66.66× | 10,014.0 / 3,589.3 | 899.7 | 59.0 | 10.0 |
| 1,000,000 / 1,000,000 | SQLite | 20,039 | 15,868 | 0.451 | 57.85× | 17,498.9 / 3,660.0 | 1,512.0 | 92.7 | 9.9 |

Synchronization counts cover the whole process measurement interval following tenant provisioning. Native records completed coordinator barriers and completed checkpoints. The SQLite VFS records calls to xSync across all file classes.

| Nodes / edges | Backend | Barriers or xSync calls | Native busy | Native sync occupancy | Native checkpoints |
|---|---|---|---|---|---|
| 10,000 / 100,000 | native | 3566 | 55.3% | 53.9% | 18 |
| 10,000 / 100,000 | SQLite | 4305 | — | — | — |
| 100,000 / 1,000,000 | SQLite | 41878 | — | — | — |
| 1,000,000 / 1,000,000 | SQLite | 75580 | — | — | — |

### Labeled recommendations

Six scenarios use six candidate products, 384-dimensional Float32 vectors, independent relevance labels and two requested results. Per-method scores are macro means over the scenarios. Each latency column gives the slowest of six scenario p95s in milliseconds. Each scenario and method had one warm-up and 16 timed repetitions.

| Method | Recall@2 | Precision@2 | MRR | nDCG@2 | Hard violations | Stale preference violations | Stale returned facts | Evidence | SQLite p95 | Native p95 |
|---|---|---|---|---|---|---|---|---|---|---|
| vector | 0.250 | 0.250 | 0.333 | 0.269 | 75.0% | 16.7% | — | 0.0% | 0.210 | 0.735 |
| structured | 0.417 | 0.417 | 0.417 | 0.360 | 50.0% | 16.7% | — | 0.0% | 0.094 | 0.147 |
| graph | 0.917 | 0.833 | 0.917 | 0.898 | 0.0% | 0.0% | 0.0% | 100.0% | 0.392 | 0.179 |
| hybrid | 1.000 | 0.917 | 1.000 | 1.000 | 0.0% | 0.0% | 0.0% | 100.0% | 0.451 | 0.694 |

Both backends resolved exact SKU `P-500` to `e-battery`. The name `Orion` returned both `alt-maker` and `maker` as separate candidates. The current-preference read asserted all three expected active relationship IDs on every iteration.
Ranks, returned fact IDs, stale-fact IDs and evidence coverage matched across backends for all 24 method–scenario pairs.

### Database-side voice and background ingestion

A foreground loop commits 96 finalized turns and requests scoped history plus graph-and-vector product context. The mixed fixture concurrently makes 192 transactional document, preference and vector changes and performs 96 event replay calls. The native mixed case also requests three checkpoints. Values below are p95 milliseconds. Each background phase includes the application checks and admitted calls in the raw fixture.

| Backend / fixture | Finalized turn | History + context <50 | Bulk graph commit | Event replay | Explicit checkpoint | CPU s | RSS MiB | Writes MiB | Native busy |
|---|---|---|---|---|---|---|---|---|---|
| native / voice | 7.96 | 3.32 | — | — | — | 0.25 | 10.0 | 0.43 | 79.4% |
| SQLite / voice | 0.336 | 0.676 | — | — | — | 0.13 | 9.2 | 4.69 | — |
| SQLite / mixed | 0.958 | 1.12 | 0.963 | 0.554 | — | 0.23 | 9.7 | 19.07 | — |
| native / mixed | 15.23 | 3.16 | 16.11 | 0.134 | 13.94 | 0.53 | 11.0 | 2.81 | 75.9% |

SQLite current-preference p95 was 0.208 ms across 128 measured calls against the 5 ms target.
Native current-preference p95 was 0.220 ms across 128 measured calls against the 5 ms target.

These voice measurements cover database work inside a single process. Each backend contributed one release run per fixture. The captures contain per-plan timings, process samples and synchronization data. The Phase 8 sustained CRUD and two-hour observations are reported separately.

### Unsuccessful cases

| Case | Exit status | Error |
|---|---|---|
| native/scale/100000/1000000 | 1 | `Overloaded` |
| native/scale/1000000/1000000 | 1 | `Overloaded` |


[Raw captures and reproduction](../benchmarks/phase9-graph/) · [Per-query measurements and gate accounting](../benchmarks/phase9-graph/release-measured.jsonl) · [Scored scenarios](../benchmarks/phase9-graph/release-quality-scores.jsonl) · [Release source selection](../benchmarks/phase9-graph/release-source-selection.json)

### Apache AGE comparison

A disposable PostgreSQL 17.11 / Apache AGE 1.7.0 database held the same six-product graph. A read-role session executed a parameterized current-preference request at valid time 20. All 128 measured reads returned the expected relationship IDs, types, targets, evidence and validity. AGE also returned both distinct `Orion` entities and resolved `P-500` to the expected product. PostgreSQL client p50/p95/p99 over a private Unix socket were 0.167/0.246/0.738 ms. The corresponding embedded RelayDB p95s were 0.208 ms on SQLite and 0.220 ms on native. AGE’s output projects the application fact fields. RelayDB also returns scoped storage-version metadata. The trace covers one tiny cached catalog and two different request interfaces. [Matched fields and SQL](../benchmarks/phase9-graph/age/) · [All AGE samples](../benchmarks/phase9-graph/age/private-postgres.jsonl)

## Million-edge follow-up

The same graph and kernel sources ran with bounded retries and refusal instrumentation. The diagnostic executable SHA-256 was `275ac6eba83ff3f0c23edb26913e967ca20981e3f4e6c9549c8f7725af7a910d`. Combined latency includes the full logical batch, including retry-key reuse, diagnostics, pauses and resubmission. All four matched cases reached their read phase.

| Nodes / edges | Backend | Completed ingest batches | Refused submissions | Node commit p95 / p99 ms | Edge commit p95 / p99 ms | Affected batch total, ms | Wall s | CPU s | Peak RSS MiB |
|---|---|---|---|---|---|---|---|---|---|
| 100,000 / 1,000,000 | SQLite | 34,375 | 0 | 4.07 / 6.87 | 5.69 / 9.21 | — | 74.2 | 61.1 | 10.4 |
| 100,000 / 1,000,000 | native | 34,375 | 1 | 10.45 / 14.67 | 13.69 / 20.34 | 273.54 | 309.5 | 78.7 | 20.0 |
| 1,000,000 / 1,000,000 | native | 62,500 | 1 | 11.93 / 16.07 | 12.90 / 18.97 | 113.54 | 547.0 | 148.7 | 19.3 |
| 1,000,000 / 1,000,000 | SQLite | 62,500 | 0 | 5.66 / 11.89 | 7.08 / 14.35 | — | 171.8 | 120.0 | 9.9 |

| Nodes / edges | Backend | Uniform ID p95 ms | Skewed ID p95 ms | Edge ID p95 ms | One hop p95 ms | Hub p95 ms | Two hops p95 ms | Three hops p95 ms | Rejected / offered reads |
|---|---|---|---|---|---|---|---|---|---|
| 100,000 / 1,000,000 | SQLite | 0.375 | 0.058 | 0.262 | 0.642 | 0.182 | 1.13 | 0.799 | 0 / 896 |
| 100,000 / 1,000,000 | native | 0.474 | 0.054 | 0.739 | 4.59 | 0.129 | 2.38 | 1.78 | 0 / 896 |
| 1,000,000 / 1,000,000 | native | 1.18 | 0.064 | 0.941 | 0.547 | 0.122 | 0.446 | 0.372 | 0 / 896 |
| 1,000,000 / 1,000,000 | SQLite | 1.24 | 0.150 | 1.69 | 0.655 | 0.201 | 0.325 | 0.413 | 0 / 896 |

| Nodes / edges | Backend | Nodes/s | Edges/s | Ingest amplification | WAL / data MiB | File MiB | Native coordinator busy |
|---|---|---|---|---|---|---|---|
| 100,000 / 1,000,000 | SQLite | 19,392 | 15,029 | 66.66× | 10,014.0 / 3,589.3 | 899.7 | — |
| 100,000 / 1,000,000 | native | 3,989 | 3,560 | 26.38× | 1,307.9 / 4,078.5 | 1,431.2 | 56.1% |
| 1,000,000 / 1,000,000 | native | 3,826 | 3,609 | 15.66× | 2,272.7 / 3,455.3 | 2,657.1 | 56.2% |
| 1,000,000 / 1,000,000 | SQLite | 13,822 | 10,392 | 57.85× | 17,498.9 / 3,660.0 | 1,512.0 | — |

The four follow-up cases accepted all 3,584 reads. The independent graph model verified their 16,608 returned rows by cardinality. Three p95 targets were missed in this diagnostic series. Native one-hop at 100,000 nodes took 4.587 ms against 1 ms. Uniform node lookup at one million nodes took 1.177 ms on native and 1.244 ms on SQLite against 1 ms. [Cardinality evidence](../benchmarks/phase9-graph/scale-retry/cardinality.jsonl) · [All plan and persistence metrics](../benchmarks/phase9-graph/scale-retry/measured.jsonl)

Both native sizes recorded one rejected durability group. At the medium size, native retained 536,856,080 of 536,870,912 WAL bytes when edge batch 404,352 first failed. The batch reported its refusal at 6.848 ms and completed durably at 273.541 ms. At the largest size, node batch 483,552 encountered 536,863,147 retained bytes, first reported refusal at 3.779 ms and completed at 113.537 ms. Both observations showed eight segment rotations, zero segment reclamations, zero preparation rejections, zero failed checkpoints and an operational durability domain. The single extra submission in each case reused the original idempotency key. The aggregate p99 values include these batches, whose individual latency was above p99. [Refusal accounting](../benchmarks/phase9-graph/scale-retry/attempts.jsonl) · [Raw medium](../benchmarks/phase9-graph/scale-retry/medium.jsonl) · [Raw large](../benchmarks/phase9-graph/scale-retry/large.jsonl)

Native reclamation requires checkpoint coverage from every shard represented in the oldest sealed WAL segment. Rejection triggers checkpoint notifications to lagging members. The recorded active-shard checkpoint frontier/published-sequence pairs were 15,717/15,763 and 15,032/15,113. The shared limit and counters locate the observed rejections at retention capacity. The unobserved per-member frontiers prevent attribution to a particular lagging shard. [Recovery ordering and measured limits](../benchmarks/phase9-graph/scale-retry/)

## Phase 15.3 concurrent adjacency regression

The local integration test started with a 66-edge hub. It interleaved 32 neighbor reads with 24 atomic paired edge replacements and a paired delete on SQLite and Native. Reads retained all 64 stable neighbors and observed complete paired revisions or the committed deletion. A request with a 16-edge budget surfaced overload. A separate tenant could not resolve the fixture's edge. Both backends passed. The test qualifies snapshot correctness and isolation at its recorded degree. Concurrent million-edge performance remains open. [Regression and output](../../crates/relay-core/tests/phase9_query.rs) · [Focused log](../benchmarks/phase15-3-stabilization/verification/graph-concurrent.log)
