# Phase 10.2 · Retrieval performance

SQLite remains the production default. Native remains experimental. Phase 10.2 requalified the existing frozen V3 binary before measuring new code. [V3 source, executable and drivers](benchmarks/phase10-2-retrieval-performance/v3/provenance.json)

## Frozen V3 comparison

V3 returned the same ordered source and chunk IDs as V2 in all 384 HotpotQA profile queries per backend. Exact vector Recall@3 remained 0.820 and equal-weight hybrid remained 0.773. Both V3 SDK and MCP probes verified correction, deletion, fenced history and delegated write denial. [Hotpot and interoperability captures](benchmarks/phase10-2-retrieval-performance/v3/processes.jsonl)

| V3 matched three-minute window | SQLite | Native |
| --- | ---: | ---: |
| 60 workflows/s, completed / offered | 10,800 / 10,800 | 10,800 / 10,800 |
| 60 workflows/s, context p95 / sampled peak RSS | 8.04 ms / 24.08 MiB | 7.55 ms / 32.23 MiB |
| 180 workflows/s, completed / offered | 32,374 / 32,400 | 32,378 / 32,400 |
| 180 workflows/s, context p95 / sampled peak RSS | 5.57 ms / 25.30 MiB | 6.09 ms / 32.50 MiB |
| 180 workflows/s, driver misses / returned errors | 8 / 18 | 0 / 22 |

The original Phase 11 gate requires at least 99% completed arrivals, zero scheduling misses and context p95 below 50 ms. V3 passed 60 workflows/s without errors on both stores. Native cleared the V3 180-workflow/s gate with 22 refusals. SQLite missed that gate because of eight driver scheduling misses. Both 360-workflow/s screens failed. These are separate shared-host samples. [60-workflow/s reconciliation](benchmarks/phase10-2-retrieval-performance/v3/baseline-summary.json) · [Higher-rate reconciliation and WAL data](benchmarks/phase10-2-retrieval-performance/v3/higher-summary.json)

## Indexed disk candidate files

`disk_ivf_int8` adds a versioned posting directory and bounded list probing to the existing disk candidate lifecycle. Authoritative Float32 records determine final scores. The existing Int8 and Float16 sequential formats remain available. Required completeness and minimum recall use the existing exact path or an explicit resource refusal. [Design and measurements](vector/DISK_BACKED_ANN.md) · [Publication and recovery](vector/INDEX_SNAPSHOTS.md)

On 100,000 real 384-D ESCI vectors and 24 unseen queries, 32 probes measured 0.950 mean Recall@10 with 18.08% of artifact bytes at p95. Query p95 was 39.33 ms SQLite and 85.18 ms native. The matched sequential Int8 p95 durations were 193.06 and 207.26 ms. The lowest individual recall at 32 probes was 0.500. This profile missed the 30 ms proposal on both backends.

On one million clustered 384-D records, all 144 indexed requests per backend reproduced the exact ordered top ten across six probe counts. With one probe, both read 0.68% of the artifact at p95. Native reached 68.94 ms p95 and SQLite 246.92 ms. The sequential native control reached 1,903.70 ms with all 24 served. The sequential SQLite control reached 1,989.17 ms among the nine completed queries and recorded 15 deadline failures. The two scale arms shared the host. Wider million-scale and independent real million-vector latency remain open. [Disk experiment ledger and recreation](benchmarks/phase10-2-retrieval-performance/disk/README.md)

A separate serial screen at 100,000 uniform 768-D vectors exposes the distribution limit. At 64 probes, observed mean Recall@10 was 0.2958 on both backends, including a worst query of zero. P95 reached 82.87 ms on SQLite and 78.45 ms on native, reading 20.53% of the artifact. The linear controls reproduced all 48 exact ordered top tens at 344.12 and 344.69 ms p95. IVF remains opt-in. [Uniform fixture and captures](benchmarks/phase10-2-retrieval-performance/disk/uniform-768/README.md)

## Hybrid ranking

An independent 64-question development set evaluated 32 combinations of component windows, lexical weights and fusion algorithms. The selected configuration uses normalized scores, five candidates per component and a 0.25 lexical weight. With that configuration frozen, the 64-question qualification set reached 0.8201 nDCG@3 and 0.8203 Recall@3. Equal-weight RRF reached 0.7768 and 0.7734 respectively. Exact vector reached 0.8164 nDCG@3, the same recall and slightly higher MRR. The selected blend truncated every broad candidate window and had inconsistent latency across the two backends. Existing ranking defaults therefore remain in place. [Hybrid data, decision and strict-filter proofs](benchmarks/phase10-2-retrieval-performance/hybrid/README.md)

## Resource attribution

The direct authenticated HTTP command accepts the opt-in `X-RelayDB-Timing: 1` header. Its response separates authorization, request decoding and dispatch, plus cumulative reader queue and service time for work observed before response. Reader admission refusals are counted separately. The operator endpoint retains the writer queue, graph, context, retrieval, maintenance and native durability counters. The timing path adds no queue slots or permits. The mixed driver independently measures client scheduling, connection establishment, connection pool waiting and returned errors. [Benchmark drivers and evidence](benchmarks/phase10-2-retrieval-performance/README.md)

The Phase 12 executable ran four matched 45-second arms at 180 workflows/s. Each included four tenants, memory queries and revisions, finalized turns, GraphRAG reads and background source maintenance. The only driver setting changed between transport arms was whether to reuse up to 16 HTTP connections. All arms shared the host with other benchmark or build activity.

| Backend and transport | Completed / offered | Scheduling misses | Bounded admission refusals | Memory recall p95 | Memory correction p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite fresh | 8,070 / 8,100 | 1 | 29 | 9.49 ms | 14.94 ms |
| SQLite reused | 8,063 / 8,100 | 16 | 21 | 6.14 ms | 8.40 ms |
| Native fresh | 7,934 / 8,100 | 78 | 88 | 15.12 ms | 40.62 ms |
| Native reused | 8,030 / 8,100 | 29 | 41 | 12.12 ms | 29.10 ms |

Pool reuse reduced memory recall connection-setup p95 from 0.546 to 0.0004 ms on SQLite and 0.446 to 0.0003 ms on native. The traced reader queue recorded zero admission refusals, as did the maintenance lane. The operator's context, graph, retrieval and memory permit counters fully reconcile the returned failures in all four arms. Context reader queue p95 ranged from 0.131 to 0.357 ms. Every 180-workflow/s arm still missed the gate. Scheduling and bounded shared admission therefore remain visible alongside the saved connection setup. [Transport commands and raw traces](benchmarks/phase10-2-retrieval-performance/transport/README.md)
