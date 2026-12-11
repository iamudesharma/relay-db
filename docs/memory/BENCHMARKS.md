# Persistent memory benchmark results

## Authenticated retrieval quality

The matched quality run used the same pinned Phase 12 release on SQLite and experimental native storage. Each backend completed 225 queries across 45 authored cases. Five cases each cover positive and negative preferences, expiry, correction, forgetting, conflicting statements, similar cross-project text, project policy changes, and missing answers. The driver fixed seed `982027`, result limit 3, valid time 1,000 ms, and one credential for a disposable test tenant with four physical shards. Each case stored at most three eligible current records. Text and eight-dimensional embeddings are synthetic. The query labels identify 55 current relevant facts and five expected conflict groups per backend. [Executable and build fingerprint](../benchmarks/phase12-memory/release-final.json) · [Quality driver](../../scripts/phase12/memory_quality.py)

| Profile | Retrieval and common eligibility |
| --- | --- |
| Conversation history | Read committed turns and apply the fixture's current-revision and scope guard in the application. |
| Exact vector | Use the persistent-memory recall API with exact cosine ranking and structured filters. |
| Graph | Read one-hop neighbors from an authored projection of the current memory revisions and apply the same application scope guard. Version and source reference come from the returned graph edge. |
| Temporal | Use the persistent-memory recall API with structured and temporal predicates. |
| Unified | Run authenticated graph traversal, followed by BM25 and exact vector recall with the temporal and structured predicates. The application admits only returned IDs and revisions present in the graph reply. |

The common eligibility rule covers subject, category, typed audience property, valid time and current revision. History and graph use the driver oracle to enforce it after reading their upstream results. The three memory recall profiles apply it in the runtime. The unified graph guard runs in the application across two authenticated requests. Dedicated integration and interoperability tests exercise tenant and private-scope isolation, source deletion and voice fencing. [Memory correctness tests](../../crates/relay-core/tests/phase12_persistent_memory.rs) · [Authentication and recovery evidence](../benchmarks/phase12-memory/README.md)

### Relevance and evidence

Every profile recovered all 55 labeled facts, returned 95 records per backend and produced empty results for all five missing cases. Micro Recall@3 was 1.000 and micro Precision@3 was 0.579. A hit requires both the expected ID and revision. Macro precision was 0.611 when correctly empty responses received full credit. MRR and nDCG@3 measure the ordering of current labeled facts over the 40 answerable cases. [Summary and per-family results](../benchmarks/phase12-memory/quality-summary.json)

| Profile | MRR | nDCG@3 | Matching source references | Expected conflicts reported |
| --- | ---: | ---: | ---: | ---: |
| Conversation history | 0.500 | 0.654 | 0 / 95 | Unavailable |
| Exact vector | 0.500 | 0.654 | 95 / 95 | 5 / 5 |
| Graph | 1.000 | 0.970 | 95 / 95 | Unavailable |
| Temporal | 0.988 | 0.992 | 95 / 95 | 5 / 5 |
| Unified | 1.000 | 1.000 | 95 / 95 | 5 / 5 |

The unified profile put labeled facts before the eligible decoy in every answerable case. Temporal recall placed a decoy before a supported conflict group in one case per backend. The affected cases differed, leaving identical aggregate ranking scores and exact ordered result parity on 223 of 225 paired queries. Both captures returned the same record sets and the same preferred and opposing claims. [SQLite raw capture](../benchmarks/phase12-memory/quality-sqlite.jsonl) · [Native raw capture](../benchmarks/phase12-memory/quality-native.jsonl)

On each backend the history guard excluded 115 upstream entries, including 20 obsolete revisions, expired items or forgotten records. The graph baseline guard excluded 95 out-of-scope upstream entries. All final profiles had zero ineligible or stale records and zero duplicates. The unified guard dropped zero records. The three recall profiles reported zero unexpected conflicts and all unified requests used BM25. Source-reference coverage compares returned references with the authored fixture. Graph uses references on the returned edges, memory recall uses stored user-supplied references, and the history transcript projection carries only ID and revision. [Reconciliation implementation](../../scripts/phase12/summarize_memory.py) · [Reconciliation tests](../benchmarks/phase12-memory/quality-reconciler-tests.log)

### Request latency and size

Timing covers authenticated loopback calls and local projection, with pacing and fixture setup outside each request. Unified includes both graph and recall calls. Byte counts use compact UTF-8 JSON re-encoding of SDK replies. Final-response bytes count the last SDK reply and application-response bytes sum both replies for unified. The quality runs shared the host with forward-only QA and both million-vector disk experiments. The nearest-rank p95 values describe these 45 requests per profile and backend. [Runtime and captured requests](../benchmarks/phase12-memory/README.md) · [Concurrent disk experiment](../benchmarks/phase10-2-retrieval-performance/disk/processes.jsonl)

| Profile | SQLite p95 | Native p95 | Final response p95 | All replies p95 |
| --- | ---: | ---: | ---: | ---: |
| Conversation history | 1.688 ms | 1.109 ms | 1,595 B | 1,595 B |
| Exact vector | 2.093 ms | 1.145 ms | 2,202 B | 2,202 B |
| Graph | 2.261 ms | 1.056 ms | 2,217 B | 2,217 B |
| Temporal | 1.665 ms | 1.299 ms | 2,175 B | 2,175 B |
| Unified | 3.363 ms | 3.760 ms | 2,264 B | 4,478 B |

This fixture measures current-fact ordering, explicit exclusions and evidence references for small layered retrieval workflows. Production-scale ranking, independent user transcripts, model inference and audio latency require separate measurements.

The final release repeated all 450 quality requests after adding exact same-source duplicate suppression. All five profiles still recovered all 55 labeled current facts on each backend. Unified recall and nDCG@3 remained 1.000, with zero stale or ineligible results. Ordered parity was 224 of 225 pairs. One temporal pair differed in position, and temporal nDCG@3 was 0.9847 SQLite and 0.9923 native. The retained duplicate, separate-source and contradiction behaviors are covered by a separate integration fixture. [Final paired quality](../benchmarks/phase12-memory/quality-complete-summary.json) · [Complete executable](../benchmarks/phase12-memory/release-complete.json)

## Progressive screens and sustained memory mix

The initial Phase 12 candidate ran 20-second screens at 12, 60, 120, 180 and 360 workflows/s, then matched three-minute 60-workflow/s windows. It used four tenants, 80 GraphRAG sources per tenant, bounded HTTP reuse and a frequently corrected memory per tenant. The workload included ANN, lexical, graph and memory reads, finalized turns, memory corrections, replay, document writes and periodic source and index maintenance. One workspace release build shared the host. [SQLite windows](../benchmarks/phase12-memory/sustained/sqlite-summary.json) · [Native windows](../benchmarks/phase12-memory/sustained/native-summary.json)

| Three-minute 60-workflow/s window | SQLite | Native |
| --- | ---: | ---: |
| Completed / offered | 10,797 / 10,800 | 10,787 / 10,800 |
| Driver misses / server refusals | 0 / 3 | 6 / 7 |
| Fenced GraphRAG context p95 | 5.22 ms | 4.63 ms |
| Memory recall / correction p95 | 3.73 / 4.34 ms | 4.64 / 20.76 ms |
| Sampled server RSS / footprint peak | 26.47 / 20.27 MiB | 32.03 / 31.78 MiB |
| Replayed events after the complete series | 4,708 | 4,706 |
| Acknowledged documents verified | 2,469 | 2,464 |

SQLite passed the sustained gate, which permits bounded refusals. Native missed it because of driver scheduling misses. All latest acknowledged memory revisions and finalized voice turns survived reopen. The native coordinator occupied 14.70% of the measurement window. SQLite cleared the 180-workflow/s short screen with seven refusals. Native completed 3,587 of 3,600 in its corresponding screen and recorded eight scheduling misses. Both 360-workflow/s screens failed amid tenant rate limits and shared admissions. These rates describe the mixed database workload. [HTTP timing attribution](../benchmarks/phase10-2-retrieval-performance/transport/README.md)

### Final release repeat

The final locked release ran a fresh 20-second screen and three-minute window at 60 workflows/s on each backend. Both screens completed 1,200 of 1,200 workflows. Both sustained windows passed the gate of at least 99% completion, zero scheduling misses and context p95 below 50 ms. A workspace build overlapped part of the SQLite window and ended early in the native series. [SQLite repeat](../benchmarks/phase12-memory/sustained-repeat/sqlite-summary.json) · [Native repeat](../benchmarks/phase12-memory/sustained-repeat/native-summary.json) · [Process ledger](../benchmarks/phase12-memory/sustained-repeat/processes.log)

| Final three-minute 60-workflow/s window | SQLite | Native |
| --- | ---: | ---: |
| Completed in window / offered | 10,797 / 10,800 | 10,796 / 10,800 |
| Scheduling misses / server refusals | 0 / 3 | 0 / 4 |
| Fenced GraphRAG context p95 | 7.30 ms | 7.19 ms |
| Memory recall / correction p95 | 5.07 / 6.08 ms | 6.26 / 12.36 ms |
| Peak sampled server RSS / footprint | 25.89 / 19.34 MiB | 33.41 / 26.45 MiB |
| Replayed events after both windows | 2,376 | 2,376 |
| Acknowledged documents verified | 1,200 | 1,200 |

All refusals reconciled with admission counters. SQLite recorded three context permit refusals. Native recorded two context, one graph and one retrieval permit refusal. Neither run recorded a reader queue refusal. Both verified the latest acknowledged memory revision and finalized voice turn for all four tenants. Native coordinator occupancy was 10.06%, with 113.71 MiB peak retained WAL and 74.67 MiB at the end of the sustained window. These short shared-host runs leave long-duration memory and higher admission rates open.

### Reproduce

Use the pinned runtime and fresh output files. Both arms use the same seed and case limits. Earlier smoke captures record the history response-envelope corrections and the per-case graph receipt fix. [Release build](../benchmarks/phase12-memory/release-final.json) · [Early smoke](../benchmarks/phase12-memory/quality-smoke.log) · [Response-envelope smoke](../benchmarks/phase12-memory/quality-smoke-final.log) · [Graph receipt smoke](../benchmarks/phase12-memory/quality-smoke-reconciled.log)

```sh
binary=target/phase12-runtime-final/relaydb
sdks/python/.venv/bin/python scripts/phase12/memory_quality.py quality-sqlite.jsonl \
  --relaydb "$binary" --backend sqlite --cases 45 --seed 982027
sdks/python/.venv/bin/python scripts/phase12/memory_quality.py quality-native.jsonl \
  --relaydb "$binary" --backend native --cases 45 --seed 982027
python3 scripts/phase12/summarize_memory.py quality-sqlite.jsonl quality-native.jsonl quality-summary.json
```

## Phase 15 indexed candidate qualification

The pinned Phase 15 release repeated the 45-scenario authored holdout on both backends. All five retrieval profiles again recovered all 55 labeled current facts per backend. Unified micro precision remained 0.579 and nDCG@3 remained 1.000. Both arms recorded zero stale or ineligible results and returned all five expected conflict groups. The unified profile still uses two authenticated requests, with the graph guard following the existing application contract. The measured data preserves relevance under indexed discovery. Improving precision without losing relevant facts needs separate evidence. [Final paired quality and raw files](../benchmarks/phase15-stabilization/quality/summary.json)

A legacy SQLite fixture written by the frozen Phase 12 release contained 72 records. The upgrade indexed them in 18 bounded pages and found a record outside the old scan prefix. A reader could not run reindex and a separate tenant could not retrieve the record. The old writer refused the upgraded catalog and opened the pre-upgrade archive after restore. Both backends also verified acknowledged writes after a forced process exit and checked scope isolation in the scheduled expiry path. [Upgrade evidence](../benchmarks/phase15-stabilization/verification/upgrade.log) · [Related verification](../benchmarks/phase15-stabilization/README.md#checks-and-reproduction)

An independent prototype filtered the existing context response by literal matches, with exceptions for negative assertions and conflict members. On 12 authored holdouts, it raised micro precision from 0.559 to 0.824 and reduced the serialized record array from 21,446 to 10,950 bytes. Recall fell from 1.000 to 0.737 because five paraphrase-only relevant facts were removed. The existing ranking remains active. [Prototype and raw evidence](../benchmarks/phase15-stabilization/memory-ranking/README.md)

### Bounded selective recall at 100,000 records

The embedded authenticated probe grew one private collection from 1,000 to 10,000 to 100,000 records, with eight bounded writers and a fresh root per backend. Each stage checked the first 64 physical records, then selected 24 targets known to be outside that prefix. On both backends, every subject query and every rare-term lexical query ranked the intended record first and reported complete. Unfiltered recall still explicitly reported incomplete. Reopen verified tenant isolation and the latest two revisions, and forgetting removed the retained history. [SQLite capture and resource usage](../benchmarks/phase15-stabilization/memory-confirmed/sqlite-summary.json) · [Native capture and resource usage](../benchmarks/phase15-stabilization/memory-confirmed/native-summary.json)

| Records | SQLite subject / lexical p95 | Native subject / lexical p95 |
| --- | ---: | ---: |
| 1,000 | 0.114 / 0.777 ms | 0.392 / 2.669 ms |
| 10,000 | 0.110 / 0.706 ms | 0.584 / 1.158 ms |
| 100,000 | 0.226 / 0.827 ms | 0.278 / 1.288 ms |

Whole-child RSS peaks were 14.75 MiB on SQLite and 36.44 MiB on experimental native. The confirmation arms ran during other local work. The first raw arms also reached the recovery assertions, with Apple `/usr/bin/time -l` unable to read a machine counter after the child run. A second series captured actual child exits and peak RSS through `resource.getrusage`. These fixtures exercise highly selective discovery, without measuring broad memory search, graph expansion, a full-corpus BM25 score or network latency. [Initial timing-wrapper evidence](../benchmarks/phase15-stabilization/memory/processes.log)

```sh
python3 scripts/phase15/run_memory_scale.py new-memory-scale \
  target/phase15-frozen/phase15_memory_scale sqlite 100000
python3 scripts/phase15/run_memory_scale.py new-memory-scale \
  target/phase15-frozen/phase15_memory_scale native 100000
```

### Phase 15.1 frozen-candidate repeat

The pinned Phase 15.1 example repeated the same three sizes serially after the HTTP comparisons. At each size and on each backend, all 24 subject queries and all 24 rare-term queries ranked the expected memory first with complete results. The selected records were beyond the original 64-record prefix. All six unfiltered cases explicitly returned incomplete results. Reopen verified scope isolation, both retained revisions and removal after forgetting. The default ranking remains active. [SQLite raw evidence](../benchmarks/phase15-1-stabilization/embedded-memory/sqlite.jsonl) · [Native raw evidence](../benchmarks/phase15-1-stabilization/embedded-memory/native.jsonl)

| Records | SQLite subject / lexical p95 | Native subject / lexical p95 |
| --- | ---: | ---: |
| 1,000 | 0.115 / 0.169 ms | 0.064 / 0.096 ms |
| 10,000 | 0.108 / 0.102 ms | 0.057 / 0.066 ms |
| 100,000 | 0.184 / 0.140 ms | 0.070 / 0.087 ms |

Whole-child RSS peaked at 13.44 MiB on SQLite and 34.83 MiB on Native. These are embedded results for selective queries on this host. Concurrent reindex and retrieval under production traffic, broader relevance, and a matched embedded mixed workload remain qualification items. [SQLite summary](../benchmarks/phase15-1-stabilization/embedded-memory/sqlite-summary.json) · [Native summary](../benchmarks/phase15-1-stabilization/embedded-memory/native-summary.json) · [Matched three-minute HTTP results](../benchmarks/phase15-1-stabilization/local-controls/report.md)

## Phase 15.3 shared-corpus holdouts

The final Phase 15.3 releases exercised eight authored multi-session holdouts across a shared change-policy category and embedding cohort. At 10,041 private records, all 24 current labels were beyond the first 64 pageable records on both backends. Scoped semantic and hybrid requests recovered 24 of 24, scoped historical requests recovered 16 of 16, and the two-request graph-assisted workflow recovered 23 of 24. Its one miss came from a graph guard that referenced a different ID from the same-source duplicate selected by memory recall. Scoped hybrid p95 was 5.83 ms on SQLite and 10.67 ms on Native across eight observations per backend. The matched windows used authenticated local HTTP and finalized conversation evidence. [Measurements and reproduction](../benchmarks/phase15-3-stabilization/memory/README.md)

Broad lexical requests at the larger size found 2 of 24 current facts. Broad semantic and historical requests found 0 of 24 and 0 of 16, respectively. Every broad request across the paired 1,041- and 10,041-record screens reported incomplete. There were zero stale, out-of-scope or mismatched-source results across all 384 attempted recall workflows. Reopen checks preserved authorized history and same-mutation retry, and rejected stale or altered decisions and cross-tenant access. Broader recall remains qualification pending. The ranking defaults and earlier failed literal-filtering experiment remain part of the record. [Raw evidence and limits](../benchmarks/phase15-3-stabilization/memory/README.md) · [Literal-filtering holdout](../benchmarks/phase15-stabilization/memory-ranking/README.md)

### Phase 15.3 continuation

The same seeded authenticated workload recovered all 24 current labels with broad semantic recall on both backends. The 10,041-record p95 was 4.57 ms on SQLite and 5.47 ms on Native. The approximate plan disclosed incomplete discovery for all broad queries. The time-only profile recovered eight of 16 labels on both engines by preferring retained revisions. Its identical requests each returned eight records. Scoped history still recovered 16 of 16, and the graph-assisted profile recovered 24 of 24 by applying its exact memory IDs and versions before same-source deduplication. Broad lexical remained at two of 24. Across both sizes, all 256 recall attempts returned context with zero observed stale, out-of-scope or mismatched-source results. [Per-label attribution, raw captures and recovery](../benchmarks/phase15-3-stabilization/continuation/memory/README.md)

An independent 51-dimensional synthetic embedded workload exercised 24 queries per size through 100,000 records. Both engines recovered all 12 aligned exact top-one labels at rank one and missed all 12 labels whose strongest coordinate shifted outside the probes. Mean exact-set Recall@10 was 0.450 at 100,000. SQLite broad query p95 was 2.70 ms and Native p95 was 102.14 ms during a shared-host arm with increased swap-outs. The cause of the tail remains unverified. All 24 historical queries with a distinctive term ranked their expected version first and completed. Representative broad semantic qualification remains open. [Embedded results, exact comparison and process samples](../benchmarks/phase15-3-stabilization/continuation/memory/README.md#embedded-holdouts-through-100000-records)

### Phase 15.3 retrieval quality and latency isolation

The frozen binary repeated the archived independent workload twice on each backend at 10,000 and once at 100,000. Native p95 on the larger matched repeat was 2.98 ms, with zero observed new host swap-outs. The SQLite arm measured 10.03 ms. The original Native 102.14 ms p95 coincided with 177,716 new host swap-outs and did not reproduce in these controls. This evidence leaves storage-specific causation unverified. [Frozen matched controls](../benchmarks/phase15-3-stabilization/retrieval-availability/README.md#failure-attribution-and-frozen-controls)

The next retrieval control uses new independent synthetic seeds and newly encoded 384-dimensional E5 queries with externally assigned ESCI judgments. Exact-vector overlap, candidate discovery, attributed exclusions and judged relevance are separate metrics. The embedded diagnostic includes worker queue, snapshot, storage, decoding, evidence, exact similarity, ranking and response timings. VFS reads and resident cache pages are sampled separately on Native. These observations do not enter authenticated wire responses. [Protocol and reproduction](../benchmarks/phase15-3-stabilization/retrieval-availability/memory/README.md)

On the new E5 holdout, the compact route reached 1.000 warm Recall@10 on both engines at 10,000 records. At 100,000 it reached 0.9875 on Native and 0.7083 on SQLite. Warm p95 was 1,201.18 ms Native and 1,556.91 ms SQLite. The short profile reached 0.0042 exact recall on the larger fixture. SQLite spent 1,440.96 ms p95 reading posting pages and all 24 warm scans exhausted their work slice. Native scored the full range on 23 of 24 warm queries. The single first request after runtime reopen reached 0.600 recall Native and 0.200 SQLite. Every broad response reported explicit incompleteness. Judged E/S precision and nDCG remain separate quality measures. SQLite and runtime-first broad relevance still miss the target. [Raw evidence and stage diagnostics](../benchmarks/phase15-3-stabilization/retrieval-availability/memory/README.md#measured-e5-controls)

Separate synthetic holdouts reached 1.000 warm Recall@10 at 10,000 and 100,000 on both engines across the aligned, changed-dominant, uniform and clustered families. At 100,000, the 24-query exact overlap rose from 0.050 in the short profile to 1.000 in the long profile. The long p95 was 143.47 ms on SQLite and 184.15 ms on Native. All long queries returned the labeled opposing facts, and mean graded nDCG@10 was 0.9642. Both embedded processes passed the scoped revision, reopen and forgetting checks. The claims are scoped to the independent synthetic data and the explicitly longer request profile. [Synthetic evidence and host limits](../benchmarks/phase15-3-stabilization/retrieval-availability/memory/README.md#independent-synthetic-holdouts)

### Persistent-memory Linear Int8 integration

The embedded memory API reused the existing Linear Int8 candidate reader on the archived and 24 additional E5 holdouts. At 100,000 records, authorized candidate Recall@10 reached 1.000 on both backends for the 1,000 and 2,000 ms budgets. Returned Recall@10 was 0.9896. Result limits accounted for the difference. The 1,000 ms p95 was 206.45 ms SQLite and 204.94 ms Native, compared with the previous 2,000 ms compact-scan p95 of 1,556.91 ms and 1,201.18 ms. The six first-after-reopen probes per engine each recovered the exact top ten with the OS cache retained. Prepared artifact size was 44,728,756 bytes per engine. [Fixture, environment and stage timings](../benchmarks/phase15-3-stabilization/memory-vector-integration/README.md)

The 250 ms profile reached 0.9083 recall on the initial SQLite arm and 0.8646 on Native. Deadline-limited scans fell back to the existing bounded coordinate plan. The short-budget 0.95 and sub-100 ms stretch targets remain open. Judged ESCI relevance stays separate from exact-neighbor recall. [Per-query evidence](../benchmarks/phase15-3-stabilization/memory-vector-integration/runs/)

The SQLite resource repeat preserved 0.9896 warm recall at the 1,000 and 2,000 ms budgets. It reached 0.9479 at 250 ms with two scan-deadline fallbacks. All six first requests at 100,000 records reached 1.000 exact recall in 181–237 ms. The initial SQLite 476–489 ms first-request tails coincided with authoritative hydration and did not reproduce. Whole-process peak RSS was 39.77 MiB in the SQLite repeat and 63.75 MiB in the Native arm. These peaks include corpus setup and benchmark process state. [Resource and readiness captures](../benchmarks/phase15-3-stabilization/memory-vector-integration/README.md)

At 100,000 records on the independent 64-dimensional synthetic fixture, both backends reached 1.000 exact recall at 250, 1,000 and 2,000 ms. Warm p95 ranged from 54.87 to 56.85 ms. Each backend returned both independently sourced opposing facts in every required case. Whole-process peak RSS was 13.95 MiB SQLite and 45.31 MiB Native. The recorded Native load coincided with host swap activity. The narrower synthetic file is about 12.7 MB and serves as a separate control for the 44.7 MB E5 scan. [Synthetic controls](../benchmarks/phase15-3-stabilization/memory-vector-integration/README.md)

### Iteration 2 short-budget E5 repeat

With unchanged budgets and the archived 100,000-record E5 holdouts, the shared Int8 scorer and bounded hydration path reached 0.9896 Recall@10 on SQLite and 0.9688 on Native at 250 ms. SQLite p95 was 218.90 ms and Native p95 was 188.78 ms. One Native scan expired and used the bounded coordinate fallback. All 12 first-after-reopen probes recovered the exact top ten with the OS cache retained. Both backends passed the local quality objective and reported explicit incompleteness for all approximate results. [Arm details, recovery and host metrics](../benchmarks/phase16-parallel-iteration2/stabilization/README.md#100000-record-e5-results)

At 1,000 ms, both engines returned 0.9896 Recall@10. SQLite p95 was 213.47 ms and Native p95 was 187.04 ms. Checksumming the 44.7 MB candidate file took 134.29 and 131.71 ms p95 respectively. Authoritative hydration took 54.54 and 20.35 ms p95. SQLite's hydration and overall p95 were higher than the archived run. The captured host activity and combined code changes leave the tail cause open. The sub-100 ms objective and representative concurrent HTTP qualification remain outstanding. [Recall sources and timing breakdown](../benchmarks/phase16-parallel-iteration2/stabilization/memory-e5/)

### Iteration 3 accelerated integrity repeat

At the original 250 ms budget, the opt-in 100,000-record E5 repeat reached 0.9688 SQLite and 0.9896 Native Recall@10 per offered query. SQLite returned 47 of 48 queries and Native returned all 48. The SQLite deadline counted as zero recall. Response p95 was 77.18 ms and 73.61 ms respectively, down from 218.90 ms and 188.78 ms on the previous portable control. All 12 first-after-reopen probes recovered the exact top-ten neighbors with the OS cache retained. Whole-process Native RSS peaked at 71.34 MiB, above the previous 53.88 MiB sample. Peak attribution and sustained concurrent HTTP qualification remain open. [Breakdown, failures and recovery](../benchmarks/phase16-parallel-iteration3/foundations/README.md#short-budget-persistent-memory-repeat)

### Iteration 10 conversational context ranking

On eight new authored multi-session cases, fixed and adaptive context each returned all 24 current facts, eight conflicts and 24 graph evidence links on both retained Iteration 9 executables. Adaptive selection reduced reported logical storage reads from 22 to 10 per request. Both modes ranked two eligible literal distractors ahead of the relevant group, for Recall@3 of 0.333. An offline reorder raised nDCG@3 from 0.235 to 0.469 with the same Recall@3. These observations establish a ranking limitation on the fixture, and leave a larger independently judged application workload open. [Relevance, provenance and timings](../benchmarks/phase16-iteration10-context-quality/README.md)
