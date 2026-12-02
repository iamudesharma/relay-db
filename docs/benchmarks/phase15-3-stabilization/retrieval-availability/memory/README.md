# Phase 15.3 memory retrieval qualification

## Candidate failure attribution

The archived 100,000-record runs had 12 shifted targets per backend whose signed dominant coordinate fell outside the four query probes. Every one of those targets also fell outside the model's ordered 64-record fallback prefix. The targets never reached materialization, exact cosine, temporal validation, source checks, deduplication or ranking. Their ground-truth vectors became nearest neighbors despite a different dominant coordinate because cosine measures the whole direction. In contrast, aligned archived targets entered discovery and all 12 ranked first. [Archive and per-label misses](../../continuation/memory/README.md#embedded-holdouts-through-100000-records)

An independently seeded diagnostic reproduces the index's one-coordinate selection and its per-bucket and overall candidate caps. It compares each selected row with full Float32 cosine truth and classifies misses as an unprobed coordinate, a posting or candidate cap, or downstream materialization/ranking. The model prefix has random stored IDs and is excluded from this offline projection diagnostic. The authenticated runtime captures measure the full baseline plan. In the independent development data at 100,000, the clustered family had 1.000 posting reachability and 0.000 projected Recall@10 because none of the nearest rows survived the bucket cut. Changed-dominant cases had 0.383 reachability and 0.050 projected Recall@10. [Development diagnostic](fixtures/synthetic-development-projected.json) · [Fixture hashes and schema](fixtures/manifest.json)

## Existing mechanism comparison

The authoritative Flat32 ranker scores at most 64 materialized memory records. The offline full Float32 scan supplies ground truth. Moving that scan to the product path would change document hydration limits. The existing resident HNSW comparator accepts 384, 768, 1,536 or 3,072 dimensions and uses the same 96 MiB per-collection admission cap. This benchmark zero-pads 64-dimensional vectors to 384 for the comparison, preserving their cosine scores. Larger resident instances above the cap report the estimated allocation and a refusal. The comparator measures index geometry and has no production persistence or authority role.

The library's measured HNSW search used M=12, construction effort 64 and query effort 128. At 10,000 records it retained 16,628,960 bytes. Build took 3.32 seconds for synthetic development and 4.29 seconds for external E5 vectors. Across 24 queries each, Recall@10 was 0.850 at 0.76 ms p95 on synthetic development and 0.9583 at 0.83 ms p95 on E5. These are in-memory timings. At 100,000, the existing estimator required 166,309,488 bytes and exceeded the 100,663,296-byte cap on both fixtures. [Synthetic HNSW capture](runs/hnsw-development.jsonl) · [E5 HNSW capture](runs/hnsw-esci.jsonl)

The previously measured vector-source disk implementation reached 1.000 Recall@10 with linear Int8 and 0.950 with 32-probe IVF on another 100,000-by-384 ESCI holdout. The corresponding SQLite p95 values were 193.06 ms and 39.33 ms, and Native p95 values were 207.26 ms and 85.18 ms. The IVF minimum per-query recall was 0.500. On the independent 768-dimensional uniform control, 64-probe IVF reached 0.2958 while linear Int8 reached 1.000. The file-based indices require vector-source collections with their own managed lifecycle and approved dimensionality. The selected memory path reuses the same Int8 scalar codec and bounded authoritative reranking through existing scoped model postings, with no second vector source. These archived disk latencies describe a different storage path. [Existing disk and exact controls](../../../phase10-2-retrieval-performance/disk/README.md)

## Test protocol

The development and held-out synthetic datasets use disjoint seeds, 64-dimensional Float32 and 24 independently specified queries per size. Each size contains six aligned, six changed-dominant, six uniform and six clustered queries. Near-duplicate assertions within the target groups preserve positive and negative facts from separate sources. Paraphrased questions provide authored relevance labels. The requests themselves use vectors only. The dataset includes otherwise identical vectors in another authorized project collection and verifies that the selected collection never returns them. Historical controls correct one known fixture fact, query both effective times after reopen, check denial across tenants and forget it. The archived authored HTTP fixture remains a separate application regression.

The external judged control uses Amazon ESCI labels and 384-dimensional published Float32 vectors from Qdrant's pinned dataset. A salted hash groups queries into disjoint development and holdout sets before selection. The earlier 64 shopping query IDs are excluded. The first 24 eligible holdout queries have an exact or substitute product in the smaller prefix. Product titles remain in disposable fixture storage. A pinned local multilingual-e5-small model encoded the new query text with its published attention-masked mean pooling. Embedding inference is outside the database timing. Open-pool judgments are sparse. Unjudged results receive zero gain in the reported precision, MRR and nDCG. Exact-vector Recall@10 is calculated independently for the complete indexed prefix. [Prior offline encoding recipe and provenance](../../../phase10-vector-fulltext/shopping/README.md) · [Holdout IDs, revisions and input hashes](fixtures/manifest.json)

The trusted embedded example uses normal tenant and collection authorization. It alternates legacy-sized 1,000 ms requests and 2,000 ms semantic scan requests on the same corpus and query. Each size measures the first request after reopening separately for both modes. The operating-system cache is left intact. Warm queries rotate their order and alternate which mode runs first. The recorded wall times include the private diagnostic collection and are separate from prior authenticated HTTP timings. Permit traces, candidate selection, page reads, hydration, eligibility, decode, similarity, ranking and response construction are captured separately. Native VFS bytes and cache page counts are owner samples, separate from logical serialized candidate bytes and the process RSS. Per-candidate identities appear only after authoritative permission and source verification, so misses without a materialized identity remain attributed to the earliest observable stage.

## Measured E5 controls

At 10,000 records, all 24 SQLite and all 24 Native warm compact queries scored the full posting range and reached 1.000 exact Recall@10. The old short plan reached 0.0167 on SQLite and 0.0208 on Native. Compact p95 was 72.99 ms SQLite and 65.23 ms Native. Both compact arms achieved 0.1250 E/S Precision@10, 0.6736 judged Recall@10, 0.5414 MRR and 0.4954 nDCG@10. These judgments remain separate from exact-vector overlap.

At 100,000 records on SQLite, all 24 warm long requests returned, each with incomplete discovery. Exact Recall@10 rose from 0.0042 to 0.7083 and missed the 0.95 objective. Every compact scan reached its time allocation and fell back to a union with coordinate postings. The scans averaged 68,433 codes and ranged from 25,300 to 93,900. Candidate recall after authority and before ranking equaled final recall, so downstream ranking did not add losses. Long p95 was 1,556.91 ms, with storage accounting for 1,440.96 ms p95. Decode, ranking and response assembly were each below 1 ms p95. The SQLite arm peaked at 39.19 MiB RSS, with no observed new host swap-outs. [SQLite raw, stage diagnostics and labels](runs/esci-sqlite.jsonl) · [SQLite summary](runs/esci-sqlite-summary.json)

On Native at the same size, all 24 warm long requests returned with incomplete discovery. Final exact Recall@10 rose from 0.0042 to 0.9875. Candidate recall before ranking was 0.9917. The one query that reached its time allocation scanned 85,200 rows. The other 23 scored the whole posting range. Of 240 exact hits, two missing results did not materialize and one was marked response-limited. Native long p50/p95/p99 was 628.25/1,201.18/1,508.31 ms, with 885.28 ms p95 for storage read calls. Native peak RSS was 66.67 MiB and host swap-outs stayed level. The Native 100,000-record warm and first-short windows accumulated approximately 4.73 GB of data bytes read at the storage VFS. Those counters measure application-level file reads, including OS cache service. Both warm arms recorded zero temporal, property or source rejections. [Native raw, stage diagnostics and labels](runs/esci-native.jsonl) · [Native summary](runs/esci-native-summary.json)

| Warm 100,000-record E5 metric | SQLite long | Native long |
| --- | ---: | ---: |
| Exact Recall@10 | 0.7083 | 0.9875 |
| Hydrated candidate recall after authority | 0.7083 | 0.9917 |
| E/S labeled Precision@10 | 0.2875 | 0.3458 |
| E/S labeled Recall@10 | 0.2408 | 0.2998 |
| E/S labeled MRR | 0.6754 | 0.6647 |
| Graded nDCG@10 | 0.3701 | 0.4084 |
| Warm p95 long / short | 1,556.91 / 221.74 ms | 1,201.18 / 21.56 ms |

The single first long request after runtime reopen reached Recall@10 of 0.200 on SQLite and 0.600 on Native at 100,000. It scanned 20,000 and 52,800 codes respectively and returned with the compact time limit exhausted at 1,525.99 and 1,520.89 ms. These probes preserve the OS cache and show that the warm Native result does not qualify runtime-first recall. Both processes verified cross-tenant exclusion, exact ID and version at requested times, and forgetting after reopen. The aggregate real E5 gate remains open on SQLite and on the runtime-first path.

## Independent synthetic holdouts

The compact path scored every code for all 24 warm queries per size and backend. Candidate and final Recall@10 were 1.000 on each aligned, changed-dominant, clustered and uniform family. The 100,000-record short profile reached 0.050 on each backend, including 0.0167 on changed-dominant targets alone. All 24 long requests at 100,000 returned the two labeled opposing facts and reported a conflict. At that size, mean labeled MRR was 0.9444 and nDCG@10 was 0.9642. Observed authoritative materialization in the long profile was at most 56 records. Every query still disclosed incomplete discovery.

| Warm synthetic metric | SQLite | Native |
| --- | ---: | ---: |
| 10,000 short / long p95 | 2.60 / 16.26 ms | 1.69 / 17.98 ms |
| 100,000 short / long p95 | 2.96 / 143.47 ms | 5.64 / 184.15 ms |
| First 100,000 long after runtime reopen | 137.62 ms | 211.63 ms |
| Whole process peak RSS | 14.78 MiB | 49.03 MiB |
| Last 90,000 inserts | 95.50 s | 378.18 s |

Both first-after-reopen synthetic long requests at 100,000 returned Recall@10 of 1.000. Neither embedded synthetic arm added host swap-outs. Time and memory results are local to the frozen binary and environment. Both arms verified cross-tenant exclusion, versioned historical authorization and forgetting following reopen. The 0.95 objective passed for this synthetic fixture on both backends. Representative E5 qualification remains separate. [SQLite raw](runs/synthetic-sqlite.jsonl) · [SQLite summary](runs/synthetic-sqlite-summary.json) · [Native raw](runs/synthetic-native.jsonl) · [Native summary](runs/synthetic-native-summary.json)

Across all four embedded memory arms, 400 queries returned context and explicitly reported incomplete discovery. There were no query failures, empty results or observations of returned data from the other project. All four processes exited successfully and rechecked startup, historical revision identity and forgetting. Preflight and per-process samples observed no compilers or new host swap-outs. The recorded RSS includes fixture metadata, database load and query phases. [Timing and process ledger](runs/processes.log) · [Executable and fixture hashes](runs/fingerprints.sha256) · [Repeated hash checks](runs/fingerprints-check.log)

## Reproduce

Prepare only from the existing offline assets with NumPy, PyArrow, tokenizers and ONNX Runtime. The workspace benchmark used NumPy 2.5.5, PyArrow 26.0.0, tokenizers 0.23.3 and ONNX Runtime 1.23.2. Run candidate pairs serially on disposable roots and collect host swapping, CPU load, and storage availability before and after each process.

```sh
out=target/phase15-3-avail-memory-new
mkdir -p "$out"
python3 scripts/phase15_3/memory_quality_fixture.py "$out/synthetic-development" development
python3 scripts/phase15_3/memory_quality_fixture.py "$out/synthetic-holdout" holdout
python3 scripts/phase15_3/memory_quality_fixture.py "$out/esci-holdout" holdout \
  --esci target/phase10-vector-data --model target/phase10-text
cargo build --locked --offline --release -p relay-core \
  --features native-multimodel,native-shared-wal --example phase15_memory_scale
binary=target/release/examples/phase15_memory_scale
"$binary" --qualification-hnsw "$out/synthetic-development/fixture.json" > "$out/hnsw.jsonl"
/usr/bin/time -l "$binary" --qualification sqlite "$out/synthetic-holdout/fixture.json" \
  100000 1 > "$out/holdout-sqlite.jsonl" 2> "$out/holdout-sqlite.time.log"
python3 scripts/phase15_3/summarize_memory_quality.py "$out/holdout-sqlite.jsonl" \
  "$out/holdout-sqlite-summary.json"
```
