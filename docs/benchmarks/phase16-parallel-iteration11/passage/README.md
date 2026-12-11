# Intermediate passage retrieval

The corpus pools the supplied distractor-context passages from 112 HotpotQA validation bridge questions. The SHA-256 ordering comes from the archived preparation policy. The run skips the exact first 64 archived question IDs and uses the first 32 of the next 112 as the predeclared holdout. Preflight found 1,120 distinct passage texts across 1,120 title identities. The new cohort shares zero question IDs and zero passage-title IDs with the archived cohort. All 265 supporting-sentence references resolve within the 112 source cases. The expected-source labels are the set of distinct annotated supporting titles within each evaluated question. [Dataset](https://hotpotqa.github.io/) · [Original fixture manifest](../../phase11-graphrag/hotpot-corpus.json) · [Selection preflight](preflight.json)

HotpotQA's authors distribute the dataset under CC BY-SA 4.0. The encoder is the MIT-licensed multilingual E5 small at revision `614241f622f53c4eeff9890bdc4f31cfecc418b3`. Encoding uses its archived ONNX weights and tokenizer, 384 Float32 dimensions, mean pooling with the attention mask, L2 normalization, query and passage prefixes, and a 512-token input ceiling. The preparation records the model, tokenizer and input hashes. Full licensed source text and the encoded working files remain under the local scratch path. [HotpotQA license and attribution](https://hotpotqa.github.io/) · [Pinned E5 model card](https://huggingface.co/intfloat/multilingual-e5-small/tree/614241f622f53c4eeff9890bdc4f31cfecc418b3)

Each SQLite WAL/FULL and Native global-WAL arm runs on a fresh single shard under the same authenticated persistent HTTP fixture. The corpus and query vectors match across backends. Resident exact Float32, HNSW, Linear Int8 and IVF Int8 reuse the existing RelayDB paths. The fixture retains the archived effort values, including 4- and 64-probe IVF arms. It checks index readiness, watermarks, result identity and disclosed incompleteness. The reference stores independently computed top-ten cosine ranks over the packed Float32 inputs, with separate HotpotQA supporting-source judgments. This larger local sample still uses a union of supplied question contexts. Independent million-passage qualification remains open.

The local encoder produced the 1,120 passage and 112 query embeddings in 152.55 seconds including model load. Release compilation overlapped fixture generation. The offline Float32 reference recovered 61 of 64 labeled supporting sources across the 32 holdouts. It found both sources in 29 questions and at least one source in every question. The packed passage vectors occupy 1,720,320 bytes. [Encoding manifest](hotpot-corpus.json) · [Host after encoding](encode-host-after.log) · [Offline exact ranks and judgments](offline-reference.json) · [Corpus overlap and relevance check](reference-generation.log)

## Authenticated HTTP results

The final dual and Native-only builds completed 160 of 160 queries each. Both reproduced the offline exact results and returned the same ordered top ten for every matched query and strategy. All 256 approximate responses disclosed incompleteness. Replies matched the current verified index watermarks. Both servers and the wrapper exited zero. [SQLite summary](sqlite.json) · [Native summary](native.json) · [Parity verification](parity.log) · [Fingerprints](search-executables.sha256) · [Exit accounting](search.status)

| Strategy | Exact-neighbor Recall@10 | Labeled source Recall@10 | SQLite p50 / p95 / p99 (ms) | Native p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Exact Float32 | 1.000 | 0.953 | 1.42 / 1.85 / 2.18 | 1.45 / 1.93 / 1.96 |
| HNSW, efSearch 96 | 1.000 | 0.953 | 1.49 / 2.02 / 2.04 | 1.58 / 2.18 / 2.22 |
| Linear Int8 | 1.000 | 0.953 | 7.74 / 11.12 / 11.15 | 7.21 / 8.69 / 8.85 |
| IVF, 4 probes | 0.756 | 0.844 | 5.56 / 8.27 / 10.93 | 4.96 / 6.97 / 7.26 |
| IVF, 64 probes | 1.000 | 0.953 | 7.49 / 10.01 / 11.74 | 6.88 / 8.34 / 8.40 |

Four-probe routing visited 156 IVF rows and 195,752 logical bytes at p95. The 64-probe arm visited 1,039 rows and 571,421 logical bytes at p95. Both engines reported the same charged resident index size of 4,389,568 bytes and persistent files of 478,144 bytes for Linear Int8 and 606,224 bytes for IVF. Query completion RSS sampled once after all strategies was 29,856 KiB on SQLite and 41,296 KiB on Native. Resident, Linear Int8 and IVF rebuilds took 332.96, 60.81 and 103.83 ms on SQLite and 317.08, 46.49 and 80.18 ms on Native. [SQLite raw timings and profiles](sqlite.jsonl) · [Native raw timings and profiles](native.jsonl)

This serial local run used a 10-core ARM64 macOS host with 16 GiB of physical memory and 77 GiB of available disk space. The first load average moved from 5.09 to 5.06, swap in use moved from 8,813 to 8,781 MiB, and system swapins increased during the window. The host snapshots showed no active compiler, inference or RelayDB process at the boundaries. The sample contains 32 queries per strategy, making each nearest-rank p99 the maximum. Physical I/O and peak RSS were outside this HTTP screen. Exact search was faster than disk strategies at this corpus size, and four-probe IVF lost relevant sources. Results leave larger independent passage tests, representative million-scale joint recall and latency, and concurrent mutation qualification open. [Host before](search-host-before.log) · [Host after](search-host-after.log)

## Reproduce

Restore the pinned offline Python dependencies described in `dependencies.log` and the model and Parquet files at the paths used by the existing encoder. Supply frozen CLI paths and a new evidence directory. Keep the encoding and serving phases separate so the timed runs remain isolated.

```sh
evidence=/path/to/new-passage-evidence
scratch=/path/to/local-passage-scratch
bash scripts/phase16/run_passage_iteration11.sh encode "$evidence" "$scratch"
bash scripts/phase16/run_passage_iteration11.sh search "$evidence" "$scratch" \
  /path/to/frozen/relaydb-dual /path/to/frozen/relaydb-native
```
