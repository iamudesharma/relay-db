# HotpotQA preparation and retrieval

## Resumable preparation

The pinned 100,000-passage HotpotQA plan retains the validation and train
shards under CC BY-SA 4.0, the multilingual E5 small weights and tokenizer,
384-dimensional normalized embeddings, and both disjoint labeled query
cohorts. Iteration 14 kept the plan and existing chunk identities. Two
CPU encoding passes added 2,160 and 1,680 unique passages, at approximately
11.8 and 8.3 passages/s including each run's initialization and verification.
The completed prefix now contains 15,476 passages and all 64 query
embeddings. It retains a resume point with 84,524 passages pending. The
prefix text and packed vector JSONL occupy approximately 9 MiB and 120 MiB
respectively. These runs did not capture peak encoder memory.
[Prior provenance and licensing](../phase16-parallel-iteration13/PASSAGE.md) ·
[First resume](passage/wide-encode-first.log) ·
[Second resume](passage/wide-encode-second.log) ·
[Parent encoder inputs](passage/parent-encoder-inputs.json) ·
[Prefix and parent identities](passage/fixtures.sha256)

The prefix verifier checks chunk coverage, stable source IDs, and finite,
correctly shaped vectors before packing. The full plan stays eligible for
later resumption with the same model and input truncation. At the full scale,
raw resident Float32 vectors need about 146.5 MiB against the current 96 MiB
per-index ceiling. The larger workload needs to test available disk and
streaming strategies under their own limits.
[Prefix preparation](../../../scripts/phase16/prepare_passage_iteration12.py)

## Matched retrieval workload

The two engines receive identical source rows, Float32 vectors and judgments
through authenticated HTTP. All strategy arms use one shard and the existing
durability settings. The index ceiling is 64 MiB for vector-only and 96 MiB
for text and hybrid. The lightweight text arm ingests documents without
creating embedding rows. The oracle accumulates cosine using `math.fsum`
and ranks with a deterministic source-row tie break. Subsequent arms verify
the oracle's fixture, implementation and query identities before reusing
it. Binary relevance uses the labeled supporting passages. Precision divides
retrieved gold rows by ten and nDCG discounts later ranks with `log2`.
[Workload runner](../../../scripts/phase16/run_passage_iteration14.sh) ·
[HTTP contract checks](../../../scripts/phase16/passage_retrieval.py)

## Results at 15,476 passages

Both packages agreed on ordered IDs and plans for all 320 matched
profile/query pairs. Exact Float32 agreed with the independent oracle on all
64 queries. Gold precision is conservative because the supporting passage
labels are sparse. All 128 known relevant passages were eligible.

| Strategy | Exact-neighbor Recall@10 | Gold found / 128 | Gold P@10 | Mean nDCG@10 | SQLite p50 / p95 / p99 (ms) | Native p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Exact Float32 | 100.00% | 107 | 16.72% | 0.818 | 7.702 / 8.559 / 8.698 | 8.637 / 9.228 / 9.261 |
| Resident HNSW | 95.00% | 101 | 15.78% | 0.770 | 1.687 / 2.039 / 5.043 | 1.565 / 1.802 / 2.021 |
| Linear Int8 | 100.00% | 107 | 16.72% | 0.818 | 13.211 / 15.415 / 21.227 | 13.482 / 14.491 / 14.819 |
| IVF, 4 probes | 57.81% | 67 | 10.47% | 0.531 | 6.710 / 7.573 / 7.877 | 5.262 / 5.891 / 6.088 |
| IVF, 64 probes | 94.69% | 104 | 16.25% | 0.798 | 8.362 / 9.228 / 10.128 | 7.335 / 7.931 / 8.345 |

Each cohort contributed 32 queries and 64 gold references. Exact and
Linear Int8 recovered 51 development and 56 holdout references. The
development and holdout counts were 47 and 54 for HNSW, 34 and 33 for
four-probe IVF, and 51 and 53 for 64-probe IVF. Both backends produced the
same per-cohort counts.

| Index | Retained bytes | Persistent bytes | SQLite rebuild / verify (ms) | Native rebuild / verify (ms) |
| --- | ---: | ---: | ---: | ---: |
| Resident | 57,921,000 | — | 6,883.6 / 607.9 | 6,574.4 / 487.9 |
| Linear Int8 | 0 | 6,554,080 | 575.5 / 4.4 | 445.8 / 4.4 |
| IVF Int8 | 0 | 7,234,308 | 1,227.9 / 5.9 | 1,008.2 / 6.6 |

Rebuild time includes publication. The reported bytes are per-index charges
and file sizes. Server RSS sampled after the queries was 91,072 KiB on
SQLite and 113,072 KiB on Native. All 24 clean-reopen checks returned the
original ranks, plans and watermarks. Process reopen can retain OS cache.
The first Linear Int8 reopen queries were 15.900 ms on SQLite and 13.034 ms
on Native. Their immediate repeats took 12.974 ms and 10.437 ms.
[SQLite results](passage/http/vector/sqlite.json) ·
[Native results](passage/http/vector/native.json) ·
[Independent oracle and gold rows](passage/http/exact-reference.json)

The full-text inputs committed on both packages. Rebuilding the resident
lexical-only index and the hybrid index returned HTTP 503 `OVERLOADED` on
each package under the configured 96 MiB ceiling. The responses did not
identify the specific reservation. This workload has no lexical or hybrid
relevance timings at 15,476 passages. The earlier 10,000-passage controls
remain available. The gold judgments describe source passages. The real
Voice Duplex graph traversal evidence uses a separate application fixture.
[Budget refusal captures](passage/http/) ·
[10,000-passage lexical and hybrid results](../phase16-parallel-iteration13/PASSAGE.md#hybrid-ranking-across-three-32-query-cohorts)

## Mutation and filter checks

On both engines the forced reader and writer intervals overlapped. The
original IVF64 reader returned its pinned ranks. After acknowledgement,
the old watermark returned `RESYNC_REQUIRED`, the fresh search ranked the
updated row first, and a verified generation published the new watermark.
The same fixture tested two explicit-ID filters on two queries. At 64 rows
(0.41%) both backends chose exact search. At 4,096 rows (26.47%) they chose
HNSW. The eight resulting rankings matched the corresponding restricted
Float32 oracle. SQLite responses took 0.71–0.77 ms and 2.39–2.49 ms
respectively. Native responses took 0.61–0.70 ms and 2.29–2.33 ms.
[SQLite checks](passage/mutation-and-filters/mutation/sqlite.json) ·
[Native checks](passage/mutation-and-filters/mutation/native.json)
