# Shared-corpus persistent-memory recall

The authenticated loopback driver grows one tenant's private collection through 1,041 and 10,041 live records. The counts include 41 fixture records and either 1,000 or 10,000 distractors. Forgotten tombstones and the separate shared record are excluded from those counts. The corpus includes repeated operational language, staging records, expired facts, independently sourced claims and conflicting assertions. Eight authored holdouts use known source identities and versioned relevance labels. Each case has two actual finalized voice sessions for the original and amended statements. The distractor histories and eight-dimensional embeddings are synthetic.

The broad profiles share a category and embedding-model cohort with the distractors. Their quality metric asks how many labeled facts a broad request returned. The scoped profiles add subject and production-environment predicates, so the broad and scoped comparison reflects the combined effect of eligibility and ranking. The graph-assisted profile uses the existing two-request client workflow. It applies a graph ID-and-version guard to the same scoped hybrid query and returns the intersection.

Results use the fixed 64-candidate discovery ceiling and an eight-record response limit, 16 KiB byte cap, 4,096 estimated tokens and a one-second query deadline. The driver validates valid time, visible scope, source identity and source verification for each returned labeled claim. It treats exact repeats from the same source as one labeled fact. The first 64 pageable visible records are recorded as the conservative diagnostic prefix. The runtime generates independent physical record order keys on fresh roots. Broad ranking results can therefore differ between otherwise matched arms. The latency samples are per-case end-to-end loopback measurements, including an extra round trip for graph-assisted retrieval.

## 1,041-record pair

All 64 requests per backend returned a context. Both verified after reopen that the authorized history had versions 2 and 1, forgotten history stayed empty, private and shared records stayed hidden from the unrelated tenant, and a repeated correction replayed version 2. A changed payload with the same mutation ID returned `IDEMPOTENCY_CONFLICT`. A stale expected version with a new mutation ID returned `VERSION_CONFLICT`. Nineteen current SQLite labels and 22 Native labels were beyond the diagnostic prefix. There were zero stale, out-of-scope or mismatched-source results in either arm. [SQLite raw](sqlite-1000/capture.jsonl) · [SQLite summary](sqlite-1000/summary.json) · [Native raw](native-1000/capture.jsonl) · [Native summary](native-1000/summary.json)

| Profile | SQLite labels found | Native labels found | SQLite p95 | Native p95 |
| --- | ---: | ---: | ---: | ---: |
| Broad lexical | 2 / 24 | 2 / 24 | 7.99 ms | 9.27 ms |
| Broad semantic | 5 / 24 | 2 / 24 | 5.00 ms | 5.18 ms |
| Broad historical | 0 / 16 | 0 / 16 | 5.30 ms | 8.05 ms |
| Scoped lexical | 9 / 24 | 9 / 24 | 12.42 ms | 9.97 ms |
| Scoped semantic | 24 / 24 | 24 / 24 | 4.14 ms | 5.39 ms |
| Scoped hybrid | 24 / 24 | 24 / 24 | 2.39 ms | 5.12 ms |
| Scoped historical | 16 / 16 | 16 / 16 | 3.61 ms | 4.17 ms |
| Graph-assisted | 23 / 24 | 23 / 24 | 3.24 ms | 7.25 ms |

Each profile has eight observations. The nearest-rank p95 is therefore the largest observation. All three broad profiles reported incomplete on all eight requests per backend. Scoped lexical recall found only nine labeled facts even with complete bounded discovery because several relevant statements paraphrased the query. Complete describes execution of the requested retrieval plan and its limits. The graph-assisted reduction counts a client-side eligibility intersection, with the upstream memory completeness field preserved in the capture.

## 10,041-record pair

The second pair reversed execution order. Each arm first repeated the 1,041-record screen, then grew the same root to 10,041 records. All 24 current labels were outside the diagnostic prefix on each backend at the larger size. Both backends returned the same labeled counts at 10,041 records. Scoped hybrid and scoped semantic both achieved nDCG@8 of 1.000. The graph-assisted profile had nDCG@8 of 0.971. [SQLite raw](sqlite-10000/capture.jsonl) · [SQLite summary](sqlite-10000/summary.json) · [Native raw](native-10000/capture.jsonl) · [Native summary](native-10000/summary.json)

| Profile | Labeled facts found on each backend | SQLite p50 / p95 | Native p50 / p95 |
| --- | ---: | ---: | ---: |
| Broad lexical | 2 / 24 | 4.18 / 10.90 ms | 3.35 / 3.72 ms |
| Broad semantic | 0 / 24 | 2.98 / 7.23 ms | 2.24 / 2.66 ms |
| Broad historical | 0 / 16 | 3.62 / 6.66 ms | 1.86 / 4.35 ms |
| Scoped lexical | 9 / 24 | 3.70 / 5.64 ms | 1.69 / 2.77 ms |
| Scoped semantic | 24 / 24 | 4.56 / 9.10 ms | 2.14 / 4.72 ms |
| Scoped hybrid | 24 / 24 | 3.98 / 5.83 ms | 1.74 / 10.67 ms |
| Scoped historical | 16 / 16 | 3.85 / 5.83 ms | 1.63 / 4.77 ms |
| Graph-assisted | 23 / 24 | 5.05 / 6.22 ms | 2.35 / 2.69 ms |

Across both pairs and both sizes, all 384 attempts returned context. All 144 broad requests reported incomplete. The other 240 memory requests completed within their stated bounds, with zero stale, out-of-scope or mismatched-source results. The shared embedding cohort and fixed candidate ceiling explain why the broad semantic requests had no candidates corresponding to the 24 labels outside the diagnostic prefix at 10,041. The broad historical profile likewise used a shared category candidate set before valid-time filtering. Scoped queries qualified late-record discovery in this corpus. Broad retrieval accuracy at this scale remains limited, and broad 100,000-record qualification remains open.

Each graph-assisted window missed the same exclusion. Direct scoped memory returned `harbor-repeat`, the context representative of the equivalent `harbor-exclusion` assertion from the same evidence. The graph guard had a link only to `harbor-exclusion` at that version, so the final ID-and-version intersection dropped the exclusion. The guarded request still recorded the upstream memory conflict for diagnostic attribution. Independently sourced confirmations and the contradictory evidence survived direct recall. This result demonstrates a limit of the existing two-request integration and provides no basis for changing memory ranking or automatically changing graph references. [Conservative review boundaries](../../../memory/CONSOLIDATION.md)

The 10,041-record server RSS snapshots were 17.09 MiB on SQLite and 36.61 MiB on Native. The corresponding 1,041-record snapshots in the same growing arms were 16.52 and 27.84 MiB. These are current RSS samples after query groups. The last 9,000 insertions took 124.43 and 125.50 seconds under the paced fixture. Host samples before and after each arm showed zero compiler processes and the same swap-out counter. The host is a shared Apple Silicon developer system and these timed requests were local diagnostics. [Small-pair preflight](before-small.json) · [Large-pair preflight](before-large.json) · [Serial process and exit ledger](processes.log)

## Reproduction

Run serially after the Phase 15.3 binaries are built. Keep each output in a fresh directory. Both cases below run the 1,041-record window followed by the 10,041-record window. Use `--max-distractors 1000` for only the first window.

```sh
sdks/python/.venv/bin/python scripts/phase15_3/memory_corpus.py new-memory-sqlite \
  --backend sqlite --binary target/phase15-3-dual/release/relaydb --max-distractors 10000
sdks/python/.venv/bin/python scripts/phase15_3/memory_corpus.py new-memory-native \
  --backend native --binary target/phase15-3-native/release/relaydb --max-distractors 10000
```

The [driver](../../../../scripts/phase15_3/memory_corpus.py) records executable and fixture hashes, raw query outcomes, sample timings, host state and an RSS snapshot per size. The suite checks retained revision history, forgotten history, explicit source handling, same-operation retry, mismatched retry and stale writes after reopen. An unrelated tenant must receive neither private nor shared records from the fixture tenant.
