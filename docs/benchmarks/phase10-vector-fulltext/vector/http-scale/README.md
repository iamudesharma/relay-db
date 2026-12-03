# Authenticated HTTP scale control

## Measured results

Both four-shard servers accepted all 625 sixteen-row writes and all 256 queries on each backend. Each event head advanced by exactly 10,000 positions and survived the restart and receipt retry. All 256 result lists matched between stores. Every cold and warm exact query reproduced the independent ordered top ten, including the one-percent filter. All 256 approximate responses across both backends flagged incompleteness, including responses that filled the requested ten slots. The final executable SHA-256 was `718db4ea6b9b8b0ddfda04785570aab7fc9e82ca6195075babe98b5100605c22`. [SQLite report](sqlite/report.md) · [Native report](native/report.md) · [Final source archive manifest](../../runtime/final-candidate/source.json)

| Query | Filter | Mean Recall@10 on both | SQLite HTTP p95 ms | Native HTTP p95 ms |
| --- | --- | ---: | ---: | ---: |
| Cold exact stream | All 10,000 | 1.0000 | 730.29 | 535.05 |
| Cold exact stream | 100 explicit eligible IDs | 1.0000 | 14.06 | 10.38 |
| Warm exact | All 10,000 | 1.0000 | 10.10 | 13.70 |
| Warm exact | 100 eligible rows | 1.0000 | 8.48 | 5.36 |
| Warm HNSW, ef32 | All 10,000 | 0.9625 | 5.26 | 4.92 |
| Warm HNSW, ef96 | All 10,000 | 0.9813 | 5.17 | 6.86 |
| Forced HNSW, ef32 | 100 eligible rows | 0.2844 | 8.41 | 6.29 |
| Forced HNSW, ef96 | 100 eligible rows | 0.4719 | 7.53 | 7.47 |

Unrestricted HNSW met both fixture objectives at both search efforts. Forcing HNSW through a one-percent metadata filter missed most exact neighbors, even though every returned ID passed the filter. Exact evaluation of those 100 eligible vectors returned full recall under 10 ms p95 on both stores. These are 32 held-out query vectors at one concurrency on a shared host. [SQLite raw IDs](sqlite/requests.jsonl) · [Native raw IDs](native/requests.jsonl)

The old executable returned `DEADLINE_EXCEEDED` at 3.022 s on SQLite. The final CLI completed the same-root authenticated rebuild in 5.322 s and verification in 0.565 s. Native completed in 4.864 s and 0.402 s. Both derived indexes reported 51,805,164 retained bytes under the 92 MiB allowance. Paced ingestion took 12.40 s with SQLite and 15.18 s with native. Initial sandbox startup failed before any database request completed. Its separate trace is preserved. [SQLite summary](sqlite/summary.json) · [Native summary](native/summary.json) · [Startup failure](sqlite-sandbox-preflight/console.log)

## Protocol and reproduction

This control measures the Python SDK over loopback HTTP against 10,000 committed 384-dimensional product embeddings. The corpus prefix, held-out rows, slot mapping, cosine metric and 32 query vectors match the existing algorithm and embedded durable controls. The independent exact matrix supplies ordered top-ten ground truth. The earliest 10,000 source positions map to `p0000000` through `p0009999`. The 32 query embeddings are disjoint products held out from the final 128 rows. The judgments here concern nearest neighbors. Independently labeled shopping-query relevance has its own evaluation. [Corpus checksums](../esci-manifest.json) · [Exact matrix](../matrix/esci-10000-384.jsonl) · [Shopping relevance](../../shopping/README.md)

The driver provisions an isolated tenant, then uses authenticated HTTP for every database operation. It commits 625 ordered batches of 16 vectors with idempotency keys, observes 10,000 new event sequence positions, reconnects after an orderly server restart, and retries the final batch under the original key. The event head must stay unchanged. Each server uses four shards and one reader per shard. Native uses the CLI global WAL profile. The embedded durable control configures additional persistence options directly. Its storage traffic and timing are reported independently. [HTTP driver](../../../../../scripts/phase10/http_vectors.py) · [Embedded driver](../../../../../experiments/native-storage/examples/phase10_durable_vectors.rs)

The reopened server starts without a derived index. Each of the 32 held-out queries requests a full authoritative stream and a stream over the exact 100 eligible IDs with the matching bucket predicate. The query deadline is two seconds and the scan limit is 10,000. The raw trace retains every refusal and its reason. This cold condition refers to the process-local derived index. The operating system can still cache pages.

The driver then builds and verifies a 92 MiB bounded index with connectivity 12 and construction effort 64. Query mode rotates between warm exact and HNSW at search efforts 32 and 96. Each mode runs against the full collection and the one-percent bucket predicate. The trace records resident index bytes, server RSS samples, observed data-directory file sizes, query plans, incomplete-result flags, exact ground-truth IDs, returned IDs, provenance integrity and version fields. RSS observations are point samples. Repeated query requests are spaced at least 12 ms apart outside the per-request stopwatch to respect the tenant rate limit. No retries conceal refused queries.

An optional prior-CLI control makes one rebuild attempt after ingestion and then closes that process. The current CLI reopens the same offline root and independently rebuilds from authoritative records. The check pins the previous release executable to SHA-256 `f993b563243d2c8c06af37bfe0b543dba58816505a3b4b8244b2fabee0466834`. If that request fails, the raw row records its actual error and wall time. [Prior release](../../runtime/release.json)

Run from the repository root with the final provenanced CLI. Each output directory must be new. The source manifest must sit next to its checksum-matching `source.tar.gz`. Use the final executable digest published with its build.

```bash
sdks/python/.venv/bin/python scripts/phase10/http_vectors.py --backend sqlite \
  --relaydb "$PHASE10_FINAL_CLI" --cli-sha256 "$PHASE10_FINAL_CLI_SHA256" \
  --source-manifest "$PHASE10_FINAL_SOURCE_MANIFEST" --prior target/phase10-qualified/relaydb \
  target/phase10-vector-data docs/benchmarks/phase10-vector-fulltext/vector/http-scale/sqlite

sdks/python/.venv/bin/python scripts/phase10/http_vectors.py --backend native \
  --relaydb "$PHASE10_FINAL_CLI" --cli-sha256 "$PHASE10_FINAL_CLI_SHA256" \
  --source-manifest "$PHASE10_FINAL_SOURCE_MANIFEST" \
  target/phase10-vector-data docs/benchmarks/phase10-vector-fulltext/vector/http-scale/native
```

Each run writes a configuration, line-buffered raw request trace, JSON summary and Markdown report. Report rows include successful and refused query counts, observed p95 for successful requests, incomplete results and recall. Exact matches and hard-filter integrity checks use the independent matrix. Comparison must disclose both acceptance and recall.
