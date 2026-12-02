# Phase 15.3 memory continuation

## Archived misses

The archived 10,041-record runs placed all 24 current labels beyond the first 64 pageable records on each backend. Each live record in the private fixture used the same embedding model, version and dimension count. The old discovery path chose the first 64 IDs from that model range, sorted by the random storage cursor. Cosine scoring never received the current labels. [Per-label audit](baseline-prefix-audit.json) · [Original captures](../../memory/README.md)

The earlier unranked historical query selected the same category prefix on each request. Native's prefix contained none of the 16 labeled historical rows. SQLite's prefix contained one, `nacre-expired`, which was valid at the requested time but absent from the eight returned rows. The eight historical requests used the same category, timestamp and limit with disjoint judgments for each topic. The limit caps total labeled coverage across identical queries at eight of 16 for a fixed result order. Query-conditioned history needs an identifying predicate or retrieval signal.

The former graph-assisted workflow intersected IDs and versions after memory context selected a representative for a same-source fact. Harbor's returned representative differed from the graph edge's exact memory ID. The continuation submits the existing graph reference IDs and versions as a pre-ranking allowlist before the same-source selection. The client still verifies the returned IDs against its graph result.

## Authenticated HTTP results

Both frozen releases completed 128 recall attempts at 1,041 and 10,041 live records with zero stale, out-of-scope or mismatched-source results. At 10,041 all 24 current labels again lay beyond the old 64-record prefix on each backend. Every broad query explicitly reported incomplete. All requested scoped profiles preserved their previous labeled counts. Each size and profile has eight observations per backend. [SQLite raw](http-sqlite/capture.jsonl) · [SQLite summary](http-sqlite/summary.json) · [Native raw](http-native/capture.jsonl) · [Native summary](http-native/summary.json)

| 10,041-record profile | Archived hits per backend | Continuation hits per backend | SQLite p50 / p95 | Native p50 / p95 |
| --- | ---: | ---: | ---: | ---: |
| Broad lexical | 2 / 24 | 2 / 24 | 4.02 / 8.46 ms | 4.82 / 6.99 ms |
| Broad semantic | 0 / 24 | 24 / 24 | 3.82 / 4.57 ms | 4.73 / 5.47 ms |
| Broad historical | 0 / 16 | 8 / 16 | 3.03 / 4.25 ms | 2.52 / 4.49 ms |
| Scoped lexical | 9 / 24 | 9 / 24 | 2.36 / 11.07 ms | 2.27 / 4.76 ms |
| Scoped semantic | 24 / 24 | 24 / 24 | 3.76 / 6.61 ms | 3.55 / 4.97 ms |
| Scoped hybrid | 24 / 24 | 24 / 24 | 2.47 / 5.47 ms | 3.05 / 4.10 ms |
| Scoped historical | 16 / 16 | 16 / 16 | 2.32 / 5.39 ms | 2.79 / 4.23 ms |
| Graph-assisted | 23 / 24 | 24 / 24 | 2.93 / 6.25 ms | 3.03 / 4.67 ms |

Broad semantic requests returned 64 records across the eight queries, including the 24 labels, for micro precision of 0.375 and mean nDCG@8 of 0.972 on each backend. The historical cohort discovered all eight earlier versions from corrected records. Those eight revisions filled the result cap in each of the identical as-of requests. The other eight historical labels were standalone records with a finite validity interval. This profile reached its fixed result bound and remained incomplete. The scoped constraints discovered both histories for all eight topics. The lexical-only capture establishes the remaining 22 broad misses. It records final IDs and legacy prefix membership, with the post-change candidate and ranking contribution to those misses unresolved.

Each arm reverified revision history, forgotten-history removal, cross-tenant isolation, shared access, idempotent correction and rejection of changed or stale corrections after reopening. The 10,041-record RSS snapshots were 17.80 MiB on SQLite and 39.08 MiB on Native. Corresponding archived snapshots were 17.09 and 36.61 MiB. Last-stage population took 125.30 and 126.07 seconds on the paced driver. Host samples recorded zero compiler processes and stable swap-out counters. SQLite completed its driver and produced the recovery capture and summary before the wrapper hit a reserved zsh variable in its exit ledger. Native ran next under bash with the same driver and fingerprints. These are local HTTP diagnostics. [Preflight](http-before.json) · [Process ledger](http-processes.log) · [Fingerprints](http-fingerprints.sha256) · [Fingerprint checks](http-fingerprints-check.log)

## Embedded holdouts through 100,000 records

Twenty-four independent synthetic queries per size had exhaustive cosine ground truth. In 12 cases the exact top fact's strongest coordinate aligned with the query. In the other 12 its strongest coordinate shifted by a small value change to a coordinate outside the four probes. This design assigned the exact top-one label before execution, with no tuning from these results. Each target had its own conflict key. All 12 shifted misses at each size also lay outside the fallback model prefix on both engines, so neither candidate route could reach them. These 51-dimensional fixtures characterize a projection failure mode. Representative broad semantic recall remains open.

| Records | Aligned top-one facts per engine | Shifted top-one facts per engine | SQLite mean Recall@10 | Native mean Recall@10 | SQLite broad p95 | Native broad p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 12 / 12 | 0 / 12 | 0.283 | 0.275 | 2.18 ms | 3.60 ms |
| 10,000 | 12 / 12 | 0 / 12 | 0.325 | 0.325 | 2.26 ms | 2.23 ms |
| 100,000 | 12 / 12 | 0 / 12 | 0.450 | 0.450 | 2.70 ms | 102.14 ms |

Every broad semantic result disclosed incomplete discovery. At 100,000 records aligned Recall@10 was 0.900 and shifted Recall@10 was 0.000 on both engines. All 24 distinctive-term historical controls returned the correct prior revision at rank one at every size. These lexical lookups were complete, including 100,000-record p95 of 0.18 ms on SQLite and 1.95 ms on Native. Each engine verified tenant exclusion, current and historical versions, and forgetting on reopen. [SQLite raw](embedded-sqlite.jsonl) · [Native raw](embedded-native.jsonl) · [Exact overlap, p50/p95/p99 and per-label reasons](embedded-summary.json)

The last 90,000 inserts took 87.38 seconds on SQLite and 338.20 seconds on Native with eight bounded writers. SQLite's peak RSS and physical footprint were 13.89 and 8.92 MiB. Native's were 37.52 and 34.17 MiB. Native broad-query p50/p95/p99 at 100,000 were 1.48/102.14/126.13 ms on this shared host. Native's arm coincided with 177,716 additional 16 KiB swap-out pages at the host level and zero observed compiler processes in the pre- and postflight samples. SQLite's arm recorded stable swap-out counters. The sampling is insufficient to identify the cause of the Native tail. [SQLite process usage](embedded-sqlite.time.log) · [Native process usage](embedded-native.time.log) · [Native preflight](embedded-native-before.json) · [Native postflight](embedded-native-after.json) · [SQLite preflight](embedded-sqlite-before.json) · [SQLite postflight](embedded-sqlite-after.json) · [Process ledger](embedded-processes.log) · [Fingerprint checks](embedded-fingerprints-check.log)

## Commands

Build all candidates before timed runs. Record the executable SHA-256, driver hash and host conditions. Run these serially against disposable roots and use a fresh evidence directory for each command.

```sh
sdks/python/.venv/bin/python scripts/phase15_3/memory_corpus.py <sqlite-output> \
  --backend sqlite --binary <frozen-dual-release> --max-distractors 10000 --graph-identity-filter
sdks/python/.venv/bin/python scripts/phase15_3/memory_corpus.py <native-output> \
  --backend native --binary <frozen-native-release> --max-distractors 10000 --graph-identity-filter
cargo build --locked --release -p relay-core --features native-shared-wal --example phase15_memory_scale
<frozen-phase15-memory-scale> sqlite 100000 --semantic > <sqlite-capture.jsonl>
<frozen-phase15-memory-scale> native 100000 --semantic > <native-capture.jsonl>
```

The HTTP workload keeps the eight original profiles, fixture seed, 12.5 ms request spacing, 64-candidate cap and eight-result limit. It records each label missed and whether that label fell outside the old diagnostic prefix. The embedded workload adds 24 deterministic queries at each corpus size and generates independent exact cosine top-ten judgments over each full synthetic corpus. Aligned queries and queries with a changed dominant coordinate measure separate cases. The semantic and historical query timings exclude exact-ground-truth calculation. The historical lexical control asks for a distinct retained source term. These embedded tests use synthetic 51-dimensional vectors and one tenant with private memory.
