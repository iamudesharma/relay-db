# Phase 15.3 GraphRAG correctness and ranking attribution

## Context and maintenance interleaving

The checkpoint test uses a request-local test hook immediately before the existing final source watermark read. It pauses a fully assembled lexical context, waits for a writer or index rebuild, then lets the original read reach the guard. Each case runs with SQLite and Native global WAL where compiled. In the captured rerun both backends observed watermark heads 1 to 1 during rebuild, 1 to 3 during correction and 3 to 4 during deletion. The logs retain the full tokens and relative event offsets for the disposable datasets. The test runner's elapsed time provides no latency or sustained throughput evidence. [Raw observations and assertions](context-watermark-observations.log) · [Initial focused result](context-watermark.log) · [Test fixture](../../../../crates/relay-core/src/graphrag/context/trace_tests.rs)

| Concurrent operation | Source watermark | Outcome and subsequent checks |
| --- | --- | --- |
| Derived resident index rebuild | Stable | Index reports ready and the original version 1 quotation remains valid. |
| Publish corrected source version 2 | Changed | `RESYNC_REQUIRED`. A fresh context returns only the authorized version 2 quotation and the new observed watermark. |
| Delete source version 2 | Changed | `RESYNC_REQUIRED`. A fresh context returns no evidence. After close and reopen, it still returns no evidence and observes the deletion watermark. |

The private permit trace stores up to eight GraphRAG observations and limits each watermark to 64 bytes. It marks the trace lost on limit violations. `context_start` and `context_final` carry the observed source tokens. `ranking_resync` records a resync outcome during ranked search with no final observation. `rerank_final` carries the final token when the optional embedded reranking path runs. `source_publish_acknowledged` and `source_delete_acknowledged` record an acknowledged version and relative timestamp. The acknowledged version does not establish the watermark written by an individual commit. The historical Phase 15.2 Native context outcome occurred near a publish for the same tenant. Its capture lacks either context watermark, so that exact incident remains unattributed to a specific guard. [Trace implementation](../../../../crates/relay-core/src/permit_timing.rs) · [HTTP diagnostic boundary test](../verification/diagnostic-boundary.log) · [Archived incident](../../phase15-2-stabilization/permit-diagnostics/report.md#original-mixed-workload-diagnostic-repeat) · [Client guidance](../../../graphrag/CONTEXT_ASSEMBLY.md)

```sh
CARGO_TARGET_DIR="$PWD/target/phase10-runtime-qa" \
  cargo test --locked --offline --jobs 2 -p relay-core --all-features --lib \
  final_context_watermark_fences_concurrent_publication_and_deletion -- --nocapture
```

## Archived ranking attribution

The offline analysis uses the frozen 64-case HotpotQA corpus and asserts the corpus digest in both capture pairs. It scores paired top-three source identities using the original support labels. Both backends matched ordered source and chunk identities and all quote hashes available in the shared capture. The comparison uses existing profiles and chooses no settings. [Per-case comparisons and digests](archived-hybrid-displacement.json) · [Original fixed holdout](../../phase10-2-retrieval-performance/hybrid/README.md) · [Original shared corpus](../../phase15-stabilization/graphrag/README.md)

| Captured evaluation | Labeled exact vector / hybrid top-three hits | Lost / gained labels | Questions with fewer / more labeled hits | Questions with a different top-three set |
| --- | ---: | ---: | ---: | ---: |
| Fixed candidate search with equal-weight RRF | 105 / 99 of 128 | 10 / 4 | 10 / 3 | 38 / 64 |
| Shared 638-source contexts with hybrid and optional expansion | 103 / 92 of 128 | 15 / 4 | 14 / 4 | 39 / 64 |

The ten labels displaced by RRF on fixed candidates were at lexical ranks six through ten. In the shared capture all 15 displaced labels were absent from the recorded BM25 top three. That archive cannot distinguish an absent lexical candidate from a candidate below the recorded cutoff. The shared comparison also includes optional expansion and context packaging. The results do not isolate the separate effects of each stage or relabel documents introduced from other questions. The established quotation-integrity checks remain distinct from retrieval relevance and answer correctness. [Baseline evidence and caveats](../../../graphrag/BENCHMARKS.md)

```sh
python3 scripts/phase15_3/analyze_graphrag_holdout.py \
  target/phase11-fixtures/hotpot-encoded.jsonl /tmp/relaydb-archive-displacement.json
```
