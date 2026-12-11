# Representative passage qualification

## Source and scale

The reusable 10,000-passage cohort retains the original HotpotQA texts and E5 Float32 vectors. The pinned validation and train shards are CC BY-SA 4.0. The plan excludes earlier benchmark question IDs and verifies all text and encoder identities before reusing the vectors. The wide plan joins the retained 10,000 with 90,000 additional passages and has no duplicate normalized texts. It includes 32 development and 32 holdout questions with disjoint labeled source sets. The completed checkpoints contain 11,636 passage vectors and all 64 query vectors. The larger plan and the partly encoded checkpoint are separate artifacts. [Dataset source](https://huggingface.co/datasets/hotpotqa/hotpot_qa) · [Pinned training shard](https://huggingface.co/datasets/hotpotqa/hotpot_qa/discussions/9/files) · [Plan and encoder fingerprints](passage/)

At 100,000 passages, the raw resident Float32 vectors alone require 153,600,000 bytes, about 146.5 MiB. The current per-index budget ceiling is 96 MiB. Evaluating HNSW at that scale requires a different capacity profile or representation. The existing streaming-exact and disk-vector paths have their own admission and latency constraints. [Index bounds](../../../crates/relay-core/src/retrieval/mod.rs) · [Existing disk paths](../../vector/BENCHMARKS.md)

## Disk profiles and hybrid controls

The 10,000-passage disk screen uses the original 32 queries on the same corpus on both final packages. It checks the plan, committed watermark, ordered IDs, independently accumulated Float32 cosine ground truth, and separately annotated supporting-source relevance. The exact result must match the oracle. Disk results can be approximate and must disclose incompleteness. A clean process reopen repeats the first two valid queries per disk profile with their original expected watermarks. These samples include a cold in-process index state and a warm repeat. The operating system file cache can survive that reopen.

The 10,000-passage hybrid fixture combines three separately labeled 32-question cohorts in one authenticated workload. The original Iteration 12 questions provide a matched relevance comparison. The fresh development and holdout questions have disjoint gold source sets. Text and same-source E5 vectors use the existing document catalog, BM25 positional index and vector search. The arms cover exact vector, HNSW, lexical BM25, RRF with exact or HNSW candidates, normalized fusion, and the existing adaptive vector planner with RRF. The hybrid candidate window is 32 and the response limit is ten. The harness checks result identity, current source watermarks, and the flags that describe approximation and fusion truncation. [Runner](../../../scripts/phase16/run_passage_iteration13.sh) · [Cohort join](../../../scripts/phase16/merge_passage_holdouts_i13.py) · [HTTP contract assertions](../../../scripts/phase16/passage_retrieval.py)

Search agreement measures the overlap with the exact Float32 oracle. Supporting-source recall measures the fraction of known answer sources in the top ten. The original and independent cohorts have separate relevance totals. The HotpotQA fixture supplies passages and labels. Graph evidence is exercised in separate integration tests, and representative joint graph retrieval remains open.

## 10,000-passage disk results

| Strategy | Exact-neighbor Recall@10 | Labeled sources | SQLite p95 / p99 (ms) | Native p95 / p99 (ms) |
|---|---:|---:|---:|---:|
| Exact Float32 | 100.00% | 55/64 | 6.330 / 6.431 | 6.090 / 6.694 |
| Linear Int8 | 100.00% | 55/64 | 13.009 / 15.547 | 11.416 / 19.072 |
| IVF, 4 probes | 68.75% | 42/64 | 9.021 / 67.882 | 6.514 / 10.076 |
| IVF, 64 probes | 95.00% | 54/64 | 9.524 / 19.656 | 8.447 / 10.108 |

Both packages returned identical ranked IDs and plans on all 128 profile/query pairs. They reproduced the observed ranks and watermarks on all 24 restart reads. The charged resident index used 37,501,792 bytes. The Linear Int8 and IVF files used 4,236,436 and 4,866,184 bytes respectively on both engines. Linear Int8 matched the exact oracle and was slower than resident exact on these local warm requests. The four-probe IVF setting traded substantial recall for scan reduction. At 32 samples per arm, nearest-rank p99 is the slowest observed request. [SQLite](passage/http/disk/sqlite.json) · [Native](passage/http/disk/native.json) · [Parity](passage/parity.json)

| Storage | SQLite rebuild / verify (ms) | Native rebuild / verify (ms) |
|---|---:|---:|
| resident | 4546.7 / 404.5 | 4435.7 / 325.4 |
| disk_int8 | 398.4 / 3.2 | 301.0 / 3.1 |
| disk_ivf_int8 | 877.5 / 4.7 | 666.4 / 4.3 |

## Hybrid ranking across three 32-query cohorts

| Strategy | Original labels / 64 | Development labels / 64 | Holdout labels / 64 | SQLite p95 / p99 (ms) | Native p95 / p99 (ms) |
|---|---:|---:|---:|---:|---:|
| Exact Float32 | 55 | 55 | 54 | 6.709 / 7.892 | 6.573 / 8.661 |
| HNSW | 55 | 55 | 53 | 2.299 / 2.545 | 2.185 / 3.366 |
| BM25 | 51 | 51 | 53 | 3.482 / 4.161 | 3.708 / 4.891 |
| Exact + RRF | 55 | 56 | 55 | 9.557 / 10.195 | 9.340 / 17.528 |
| HNSW + RRF | 55 | 56 | 54 | 4.816 / 8.286 | 5.022 / 8.328 |
| Exact + normalized | 56 | 56 | 54 | 9.212 / 11.836 | 9.382 / 15.223 |
| Adaptive vector + RRF | 55 | 56 | 54 | 4.781 / 10.299 | 4.568 / 5.107 |

Both packages matched on all 672 profile/query pairs. The best development score was 56/64 and included exact-vector RRF. Exact-vector RRF found 55/64 on the independent holdout, one more than exact vector alone. Normalized fusion found 56/64 on the original cohort and tied exact vector on the independent holdout. The adaptive arm chose its HNSW path in 96 of the 96 cases with the lower-cost reason. [SQLite](passage/http/hybrid/sqlite.json) · [Native](passage/http/hybrid/native.json) · [Parity](passage/parity.json)

The hybrid resident catalog retained 99,793,395 bytes per backend, leaving about 0.83 MiB below its 96 MiB configuration ceiling. The vector-only resident catalog retained about 35.8 MiB. The catalog delta covers the document and lexical metadata associated with the hybrid workload. Existing synthetic planner tests exercise the filter-aware exact path. The representative adaptive arm exercised the broad, unfiltered path. [SQLite catalog](passage/http/hybrid/sqlite.json) · [Native catalog](passage/http/hybrid/native.json) · [Filter-aware planner tests](../../../crates/relay-core/tests/phase10_1_planner.rs)

## Disk lexical boundary

The measured resident charge makes lexical storage a separate scaling question. A candidate disk format can reuse the sorted token and exact-identifier dictionaries, delta-encoded positions and document lengths, tied to the same source watermark as its BM25 statistics. A reader needs compatible statistics and postings from one committed source generation. Exact identifier lookup and phrase adjacency remain defined by the current tokenizer and position rules. A bounded build needs to account for spool space, posting list size and construction memory per term. A checkpointed manifest can reuse the existing derived-index publication fence, checksums and restart validation. Concurrent writes require a bounded overlay or a fresh authoritative fallback when the indexed generation cannot serve the requested watermark. The format design, representative filter-aware graph expansion and million-passage joint objective remain open. [Text index implementation](../../../crates/relay-core/src/retrieval_text.rs) · [Derived index journal](../../../crates/relay-core/src/retrieval/journal.rs)

## Concurrent update and disk publication at 10,000 passages

Each final package built IVF, read the baseline ranks, and overlapped a pinned-watermark query with an authenticated update on a separate connection. The update replaced a previously unranked vector with the query vector itself. An old-watermark concurrent read can return the unchanged baseline ranks before the commit, or receive a resync response. After acknowledgement, a read pinned to the old watermark must receive resync. A fresh read must rank the replacement first and use the new watermark. Rebuild and verification must publish that same watermark.

| Backend | Concurrent read | Reader / writer time (ms) | Fresh read (ms) | Verified rebuild (ms) |
|---|---|---:|---:|---:|
| SQLite | Baseline ranks | 7.434 / 1.507 | 8.392 | 23.8 |
| Native | Baseline ranks | 6.003 / 6.611 | 6.659 | 22.6 |

Both operations overlapped on each engine. Both engines rejected the stale watermark after acknowledgement and returned the new first-ranked vector under the verified publication. This fixture contains one interleaving per backend. Sustained concurrent mutation throughput remains open. [Raw update and publication evidence](passage/concurrent-mutation/)
