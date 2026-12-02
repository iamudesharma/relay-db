# Shared-corpus GraphRAG screen

This shared-host screen uses the frozen Phase 12 executable `54d614a778dc1fc52bdc9d6d27b9fa503cfe5526aa2a42194a5bed18e7fbda0b`. It does not qualify the Phase 15 build. The original 64 English HotpotQA questions and source embeddings remain frozen. The driver combines their 640 candidate assignments into 638 published sources, including 128 distinct labeled supporting sources. Duplicate source IDs must have identical text, title and embedding. It combines their inferred links. The experiment does not use supporting labels to retrieve or rank results. [Corpus identity and preprocessing](../../phase11-graphrag/hotpot-corpus.json) · [Previous per-question evaluation](../../phase11-graphrag/README.md)

Each run creates a disposable four-shard database and one authorized tenant. The fixture supplies 384-dimensional embeddings for exact vector ranking. BM25 uses the question terms. Hybrid uses the existing equal-weight fusion and depth-two expansion when the fixture has explicit entity anchors. The response limits match the historical per-question test. Recall, precision and nDCG score the original labels. Documents added from other cases are unlabeled for the current question. The verifier records evidence identities and quotation hashes. Embedding computation and answer generation are outside the timed evidence retrieval.

The driver publishes a corrected revision of one labeled support source and verifies the visible quotation through identifier, structured and selective exact vector lookups. It checks the old version during staging, the current version immediately after publication and after rebuild, and absence after deletion. Structured reads are also dispatched alongside the write tasks. The asynchronous probes accept a coherent visible version, while post-ack reads enforce the recorded new state. Reopening checks cold behavior before an explicit rebuild and rechecks all paths afterward.

## Results

Both backend runs exited zero and returned all 192 warm rankings per backend. All ordered source IDs, chunk IDs and quotation hashes matched across backends. Each arm verified 576 quoted passages. All 192 responses per arm explicitly marked the bounded context incomplete. Node capacity was 1,340, and each successful initial index contained 1,276 nodes and 638 vectors. Both reported 12,831,031 retained index bytes. Initial rebuild took 370 ms SQLite and 365 ms native. [SQLite summary](qualification-sqlite/summary.json) · [Native summary](qualification-native/summary.json) · [SQLite raw results](qualification-sqlite/requests.jsonl) · [Native raw results](qualification-native/requests.jsonl)

| Retrieval | Historical isolated Recall@3 | Shared Recall@3 | Shared nDCG@3 | Shared supporting-sentence recall | SQLite HTTP p95 | Native HTTP p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BM25 | 0.648 | 0.594 | 0.616 | 0.602 | 2.34 ms | 2.47 ms |
| Exact vector | 0.820 | 0.805 | 0.806 | 0.815 | 2.44 ms | 2.20 ms |
| Hybrid with optional expansion | 0.773 | 0.719 | 0.718 | 0.719 | 6.25 ms | 4.99 ms |

Each backend passed 23 of 24 revision probes. Each refused cold identifier lookup after reopening the shared collection, while cold structured and selective exact-vector lookups returned no deleted evidence. After an explicit rebuild, all three routes returned no evidence for the deleted source. The two SQLite and four native asynchronous probes returned coherent predecessor evidence. Sustained concurrent-ingestion capacity remains an open gate. [SQLite exit status](qualification-sqlite.exit) · [Native exit status](qualification-native.exit)

## Admission limits observed during setup

- The initial 20-source smoke set `max_records=20`. Its rebuild returned `OVERLOADED`; the following smoke successfully built 40 nodes, including one managed entity anchor per source alongside its chunk. The shared fixture budgets two nodes per source plus 64 records of headroom. [Initial smoke](smoke-sqlite.log) · [40-node smoke capture](smoke-node-budget-sqlite/requests.jsonl)
- The 40-node smoke first passed rebuild under a 96 MiB per-index cap. After source correction, the next rebuild returned `OVERLOADED`. The implementation reserves a second full allowance before replacing the old resident index, and the process-wide index pool is 128 MiB. The successful fixture uses a per-index cap of 48 MiB. The smoke confirmed correct version 2 through both identifier and vector fallback before the rejected rebuild. [Admission failure](smoke-corrected-sqlite.log) · [Corrected evidence before rebuild](smoke-corrected-sqlite/requests.jsonl) · [Reservation implementation](../../../../crates/relay-core/src/retrieval/catalog.rs)
- An intermediate smoke passed retrieval but sent the structured `properties` field to the lexical search filter, which returned `INVALID_REQUEST`. The final driver uses the typed `equal` search filter for vector revision checks. The successful portions and the failure remain in that smoke capture. [Request failure](smoke-node-budget-sqlite.log)
- The first full SQLite pilot served all queries and completed 18 revision checks before a cold identifier request failed with `OVERLOADED`. The text fallback in the frozen build scans at most 128 nodes without a ready resident index. The final run treats this response as a measured refusal and checks structured and selective exact-vector routes before rebuilding. [Pilot exit](shared-sqlite.exit) · [Pilot failure and summary](shared-sqlite/partial-summary.json)

## Reproduction

Prepare the frozen corpus as documented in Phase 11 and make its encoded JSONL available. The benchmark driver imports the existing authenticated Python SDK. Run each backend serially with fresh output directories. Compare quality only against the historical isolated collection, since launch order, candidate counts, process warmth and shared-host activity affect latency. [Driver](../../../../scripts/phase15/graphrag_corpus.py) · [Benchmark fingerprints](fingerprints.sha256) · [Phase 12 release hashes](../../phase12-memory/release-complete.json)

```sh
for backend in sqlite native; do
  sdks/python/.venv/bin/python scripts/phase15/graphrag_corpus.py \
    target/phase11-fixtures/hotpot-encoded.jsonl \
    "docs/benchmarks/phase11-graphrag/hotpot-$backend/requests.jsonl" \
    "target/phase15-shared-graphrag-$backend" \
    --binary target/phase12-runtime-complete/relaydb --backend "$backend"
done
```
