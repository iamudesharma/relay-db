# GraphRAG evaluation

The HotpotQA distractor evaluation uses 64 held-out bridge questions with ten authorized candidate paragraphs each. Selection uses SHA-256 order over case IDs with a fixed domain prefix. Input eligibility depends on question type, distinct article titles and the database's source limits. Query text and article text determine links and search inputs. Publisher supporting-fact labels are used only after retrieval. [HotpotQA paper](https://aclanthology.org/D18-1259/) · [Dataset and license](https://hotpotqa.github.io/) · [Fixture identities and checksums](../benchmarks/phase11-graphrag/hotpot-corpus.json)

Each source stores one bounded paragraph and its title. Exact title mentions produce inferred entity links. The benchmark uses multilingual E5 query and passage embeddings from the same pinned ONNX model. Encoding all inputs took 168.3 seconds, including model loading, before starting either database. The runtime does not call the model. The holdout contains English Wikipedia questions. The separate authored interoperability fixture tests a French quotation, a source correction, expiry and an unanswered identifier. [Preprocessing](../../scripts/phase11/prepare_hotpot.py) · [Interoperability driver](../../scripts/phase11/verify.py)

The six profiles compare structured lookup, BM25, exact vector retrieval, graph expansion, exact vector ranking of graph candidates and hybrid fusion with optional expansion. All use the same authorized, currently valid source pool and output budgets. The graph-filtered profile includes the graph candidate collection time. The results report missing entity anchors and incomplete responses. Precision and nDCG use the labeled top-three document identities. Supporting-sentence recall checks the returned quotation against the actual labeled sentence. Every quotation must match its attributed source version and locator. The evaluator retains IDs, counts and checksums. Source text stays with the licensed fixture. There is no answer-generation score because this experiment evaluates evidence retrieval. [Evaluation implementation](../../scripts/phase11/hotpot_bench.py)

| Profile | Recall@3 | Precision@3 | MRR | nDCG@3 | Supporting-sentence recall | Evidence precision | SQLite HTTP p95 | Native HTTP p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Structured exact source | 0.281 | 0.188 | 0.563 | 0.345 | 0.280 | 0.563 | 5.27 ms | 4.79 ms |
| BM25 | 0.648 | 0.432 | 0.826 | 0.662 | 0.660 | 0.432 | 15.36 ms | 6.89 ms |
| Exact vector | 0.820 | 0.547 | 0.927 | 0.816 | 0.833 | 0.547 | 11.30 ms | 8.50 ms |
| Graph | 0.500 | 0.333 | 0.602 | 0.509 | 0.508 | 0.435 | 21.44 ms | 8.86 ms |
| Graph-filtered exact vector | 0.531 | 0.354 | 0.643 | 0.545 | 0.536 | 0.456 | 30.91 ms | 11.68 ms |
| Hybrid with optional expansion | 0.773 | 0.516 | 0.904 | 0.777 | 0.786 | 0.516 | 19.37 ms | 15.22 ms |

The backends reproduced the same quality scores. Exact vector ranking led on this holdout. The inferred links were available from 46 of the 64 questions. An unavailable graph request contributes zero to quality metrics and is excluded from its latency percentile. Each backend returned 854 attributed quotations, all verified against the corresponding source bytes. All 64 BM25, vector and hybrid responses reported incomplete context because more eligible records remained outside the three-record output window. Graph-filtered vector reported 15 incomplete responses and graph reported 49 unavailable or incomplete cases. The latency measurements share the development host and come from separate, serial captures. [SQLite raw and summary](../benchmarks/phase11-graphrag/hotpot-sqlite/summary.json) · [Native raw and summary](../benchmarks/phase11-graphrag/hotpot-native/summary.json)

The English QA corpus emphasizes cross-document bridging. The authored SDK and core cases cover French text, expired and superseded sources, conflicting facts, exact IDs, cross-tenant rejection and no matching evidence. No broad multilingual holdout, unsupported-answer generation evaluation or optional model reranking comparison has been completed. [Correctness traces](../benchmarks/phase11-graphrag/README.md)

## Hybrid ranking development and final holdout

The Phase 10.2 experiment used 64 new bridge questions selected with a separate salt from the HotpotQA distractor validation split. Selection excluded all 64 Phase 11 holdout IDs. The four window sizes were 3, 5, 8 and 16 ranks per component. The four lexical weights were 0.25, 0.5, 1 and 2 with vector weight 1. The authenticated driver captured both exact component rankings and verified replay against the server's equal-weight RRF and normalized fusion. Development selection used nDCG@3, supporting-sentence recall and Recall@3 in that order. [Manifest and development observations](../benchmarks/phase10-2-retrieval-performance/hybrid/)

| Development ranker | Recall@3 | nDCG@3 | Supporting-sentence recall | Questions with every support source |
| --- | ---: | ---: | ---: | ---: |
| BM25 | 0.6641 | 0.6766 | 0.6797 | 24 / 64 |
| Exact vector | 0.8125 | 0.8316 | 0.8099 | 41 / 64 |
| Equal-weight RRF, window 16 | 0.7500 | 0.7789 | 0.7500 | 32 / 64 |
| Equal-weight normalized, window 16 | 0.7656 | 0.7874 | 0.7656 | 34 / 64 |
| Selected normalized, window 5, lexical weight 0.25 | 0.8125 | 0.8341 | 0.8099 | 40 / 64 |

For the 48 development cases with entity anchors, optional graph expansion preserved the evidence ranking and supporting-sentence recall. It added 127 validated paths. Shared-host SQLite p95 rose from 4.21 ms to 13.18 ms for that paired subset. The measured benefit is additional path evidence. Context requests retain explicit control over expansion. [Paired expansion and online context metrics](../benchmarks/phase10-2-retrieval-performance/hybrid/development-summary.json)

The selected configuration was fixed before scoring the frozen 64 cases through authenticated search. SQLite and experimental native storage returned identical ordered targets. The table scores full source paragraphs for the three ranked records before context packaging. The earlier GraphRAG table measures the returned context and its quotation budget. [Fixed profile and per-backend observations](../benchmarks/phase10-2-retrieval-performance/hybrid/fixed-holdout-summary.json)

| Frozen holdout ranker | Recall@3 | nDCG@3 | MRR | Supporting-sentence recall | Truncated fusion |
| --- | ---: | ---: | ---: | ---: | ---: |
| BM25 | 0.6484 | 0.6622 | 0.8255 | 0.6599 | 0 / 64 |
| Exact vector | 0.8203 | 0.8164 | 0.9271 | 0.8333 | 0 / 64 |
| Equal-weight RRF, window 16 | 0.7734 | 0.7768 | 0.9036 | 0.7865 | 0 / 64 |
| Selected normalized, window 5, lexical weight 0.25 | 0.8203 | 0.8201 | 0.9245 | 0.8333 | 64 / 64 |

The selected profile raised nDCG@3 by 0.0433 over current RRF and by 0.0037 over exact vector. It tied exact vector on recall and had slightly lower MRR. Its SQLite search p95 was 1.99 ms versus 2.88 ms for RRF. Its native search p95 was 4.72 ms versus 2.44 ms for RRF. The request timings overlap separate disk-index workloads on the development host. The smaller window did not establish a consistent latency benefit. Across development and holdout, all 256 authenticated strict queries with a three-ID hard filter returned exactly those IDs. The current hybrid defaults remain in service. [Development checks](../benchmarks/phase10-2-retrieval-performance/hybrid/development-verification.json) · [Timing order and contention](../benchmarks/phase10-2-retrieval-performance/hybrid/)

The frozen V2 and V3 GraphRAG comparison reproduced all 384 ordered query results per backend, with identical source and chunk IDs, quality metrics and 854 attributed quotations in each arm. Every returned quotation passed source verification. [Four-arm parity and executable fingerprints](../benchmarks/phase10-2-retrieval-performance/hybrid/frozen-parity.json)

The mixed fixture uses four authenticated tenants with 80 separately indexed sources each, durable conversation turns, fenced history joins, graph and lexical reads, ANN queries, document writes, replay, and periodic source replacement and rebuilding. It reports scheduling misses and driver backpressure separately from transport, rate-limit, graph, search and context refusals. Application arrival rates include multi-request workflows. The OS process I/O counters cover the complete server process. Native WAL counters come from the trusted operator scope. These tests run on a shared developer host. [Mixed workload source](../../scripts/phase11/mixed.py) · [Raw captures and commands](../benchmarks/phase11-graphrag/README.md)

## Mixed load at 180 workflows per second

Both backends cleared a 20-second screen and advanced to a three-minute qualification attempt. The gate requires at least 99% completed arrivals, no scheduler misses and context p95 below 50 ms. Both reached the throughput fraction and latency target. Both missed the scheduling condition. Search slots remained bounded throughout. The 120-workflow/s SQLite screen also recorded a transient scheduling burst, so the screens do not establish a monotonic capacity curve. [Reconciled windows and refusal attribution](../benchmarks/phase11-graphrag/mixed-180-summary.json)

| Sustained three-minute measurement | SQLite | Native |
| --- | ---: | ---: |
| Completed in-window / offered | 32,221 / 32,400 | 32,233 / 32,400 |
| Driver scheduling misses / queue refusals | 63 / 0 | 68 / 0 |
| Context / graph / retrieval permit refusals | 92 / 2 / 20 | 78 / 1 / 19 |
| Source-watermark resync requests | 2 | 1 |
| Fenced hybrid context p95 / p99 | 7.04 / 16.63 ms | 6.64 / 13.88 ms |
| ANN p95 / BM25 context p95 | 3.69 / 4.99 ms | 4.31 / 6.21 ms |
| Graph context p95 / durable turn p95 | 4.76 / 7.44 ms | 5.12 / 21.28 ms |
| Sampled peak server RSS / physical footprint | 24.33 / 21.20 MiB | 30.94 / 36.89 MiB |
| Mean server CPU cores / peak pending workflows | 0.250 / 5 | 0.206 / 7 |
| OS process data read / written | 0.70 / 465.95 MiB | 1.26 / 422.86 MiB |
| Index maintenance workflows completed | 17 | 17 |

There were no drain completions. At index rebuild completion, the maintained collection reached 1,260,194 charged bytes on both backends. Native spent 25.43% of the window inside the coordinator, recorded 9,101 commit barriers and appended 261.92 MiB to the WAL. Its retained WAL ended at 73.97 MiB and peaked at 116.08 MiB through setup and the timed run. The resync replies occurred during concurrent source maintenance and prevented mixed-version evidence. At 360 workflows/s, the 20-second screens completed 6,823 of 7,200 SQLite arrivals and 6,795 of 7,200 native arrivals. Rate limits and search admissions both contributed. The corrected driver resumed 9 SQLite and 6 native turns without idempotency conflicts during that screen. [SQLite operations and recovery](../benchmarks/phase11-graphrag/mixed-sqlite-resume.jsonl) · [Native operations and recovery](../benchmarks/phase11-graphrag/mixed-native-resume.jsonl) · [Mach CPU time calibration](../benchmarks/phase11-graphrag/hardware.json)

After the complete screen and sustained series, SQLite replayed 9,578 events and verified all 5,584 acknowledged document writes. Native replayed 9,590 events and verified all 5,596. Each tenant's latest acknowledged voice turn and rebuilt index were checked after an orderly reopen. Successful evidence retrieval checked source ownership and the exact revision text. The corpus and arrival pattern model database work and support no inference about live call capacity.

## Matched 60-workflow/s qualification

Both backends completed a fresh 20-second screen and three-minute sustained window. They completed all 10,800 sustained arrivals in-window with zero missed arrivals, refusals or returned errors. Each backend reached a maximum of one sampled pending foreground workflow. [Window and recovery reconciliation](../benchmarks/phase11-graphrag/mixed-60-summary.json)

| Sustained three-minute measurement | SQLite | Native |
| --- | ---: | ---: |
| Fenced hybrid context p95 / p99 | 8.78 / 12.39 ms | 8.26 / 11.67 ms |
| ANN p95 / BM25 context p95 | 5.11 / 7.28 ms | 6.24 / 7.94 ms |
| Sampled peak server RSS / physical footprint | 23.23 / 18.95 MiB | 27.84 / 25.19 MiB |
| Mean server CPU cores | 0.121 | 0.095 |
| Process data written | 166.72 MiB | 142.48 MiB |
| Events replayed after both windows / acknowledged documents verified | 2,616 / 1,440 | 2,616 / 1,440 |

Native coordinator occupancy was 8.57%. The global WAL recorded 3,075 barriers and 85.12 MiB of appends. Retained WAL ended at 53.93 MiB. These small-catalog measurements establish one passing arrival rate on this host. At 180 workflows/s, admission and scheduling remain separate limits that need a dedicated-host repeat. [SQLite raw operations](../benchmarks/phase11-graphrag/mixed-sqlite-60.jsonl) · [Native raw operations](../benchmarks/phase11-graphrag/mixed-native-60.jsonl) · [Production qualification](../native/PRODUCTION_READINESS.md)

## Phase 15 shared-corpus screen

The frozen Phase 12 release put the 64 English HotpotQA cases' 638 distinct sources in a single authorized collection. The original labels, embeddings and context limits remained fixed. Both arms served the 192 warm requests with identical ordered evidence and verified all 576 quotations per backend. All returned contexts reported explicit truncation. The 1,276-node index included 638 vectors and retained 12,831,031 bytes on each host run. [Methods, fingerprints and raw results](../benchmarks/phase15-stabilization/graphrag/README.md)

At three returned records, BM25, exact-vector and hybrid Recall@3 were 0.594, 0.805 and 0.719 compared with 0.648, 0.820 and 0.773 for isolated ten-source collections. The measurement supports exact vector as the strongest of these profiles for this English fixture. Broader sources from other questions are unlabeled for the current query. Larger independent corpora, multilingual relevance and archived quotations are still open.

The corrected support source supplied version 1 during staging and version 2 after publish. Identifier, structured and selective exact-vector paths returned no deleted quotation after rebuilding and reopening. Before rebuilding the cold collection, identifier lookup returned `OVERLOADED` on both backends and the other two routes returned no deleted evidence. A separate smoke exposed a 96 MiB per-index rebuild refusal when old and new reservations exceed the 128 MiB pool. The successful runs reserved 48 MiB per index. [Revision and admission observations](../benchmarks/phase15-stabilization/graphrag/README.md)

## Phase 15.3 ranking attribution and source consistency

An offline comparison of the frozen 64-question captures matched ordered source and chunk IDs across SQLite and Native in both settings. In the fixed-candidate search holdout, equal-weight RRF displaced ten labeled sources from exact vector's top three and introduced four. All ten displaced labels had lexical ranks six through ten. In the shared 638-source context screen, hybrid displaced 15 labeled top-three sources and introduced four. None of the 15 appeared in the captured BM25 top three, and the shared archive does not include their full lexical ranks. The shared comparison measures fusion with optional graph expansion and context packaging together. These observations support preserving current defaults while broader independent tests remain open. [Per-case analysis, source digests and reproduction](../benchmarks/phase15-3-stabilization/graphrag/README.md)

A deterministic test on SQLite and Native global WAL held context assembly immediately before its final source check. Concurrent correction or deletion changed the observed watermark and returned `RESYNC_REQUIRED`. A full retry returned the current corrected quotation or no deleted evidence, and deletion remained effective after reopening. Concurrent derived-index rebuild kept the source watermark stable. These are isolated correctness checks with no throughput claim. [Core test output](../benchmarks/phase15-3-stabilization/graphrag/context-watermark.log) · [Retry behavior](CONTEXT_ASSEMBLY.md)
