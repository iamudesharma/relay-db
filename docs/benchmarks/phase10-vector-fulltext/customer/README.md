# Authenticated customer retrieval holdout

The published fixture has 20 fictional products across keyboards, headphones, chargers and mice. It specifies positive relevance grades, complete allowed-ID sets, exact SKUs and explicit stale products for 32 queries. The shopping requests include English, French and Spanish. A corrected customer preference can exclude a product that otherwise matches the text and vector. Each product and relationship carries a source reference. The catalog includes expired items, duplicate display names and out-of-stock alternatives. The labels and query vectors were written before inspecting responses from Phase 10. One author specified these judgments. Public SciFact and ESCI results provide independent external relevance labels. [Fixture](retail-holdout.json) · [Pre-run fingerprint and label definitions](holdout-freeze.json)

The deterministic 384-dimensional feature vectors use product categories and features, with shared vocabulary by SHA-256. The encoder never reads the relevance labels. Exact-product requests combine the literal identifier with a hard SKU equality filter in eligibility-aware searches. A low-level text query can also directly request the `identifier` mode. Each scenario compares nine approaches.

| Profile | Eligibility and scoring |
| --- | --- |
| vector / BM25 | Select a visible Product, then rank by the query vector or text. The customer's budget and graph restrictions are omitted in these diagnostic baselines. |
| structured | Use indexed category, visibility, label, currency, availability and requested SKU. Apply the numeric price bound to the returned candidates and order by stable ID. |
| graph | Use the product graph plan with temporal customer preferences, exclusions, category, product compatibility, budget and required features. |
| eligible vector / eligible BM25 | Enforce the same graph and structured constraints before the vector or text ranking. |
| RRF / normalized / ANN RRF | Apply eligibility then rank with both modalities. Compare exact-vector reciprocal rank fusion, exact-vector normalized fusion and a requested HNSW plan. |

The harness uses the ordinary authenticated SDK over loopback HTTP with a new tenant and data root for each backend. It checks identical order across repeated requests, returned product-source identity, supporting graph paths, hard constraints and expired facts. End-to-end durations include Python SDK encoding, local transport, server admission and serialization. Each query sleeps between trials to stay below the production tenant request limit. The score summaries use one judgment per distinct query and latency samples from every repeat. Precision divides by three even when fewer products qualify. [Evaluation driver](../../../../scripts/phase10_quality.py)

Run from the repository root with a graph-enabled release CLI and the Python SDK's websockets dependency.

```sh
sdks/python/.venv/bin/python scripts/phase10_quality.py --relaydb /path/to/frozen/relaydb --backend sqlite target/retail-sqlite-new
sdks/python/.venv/bin/python scripts/phase10_quality.py --relaydb /path/to/frozen/relaydb --backend native target/retail-native-new
```

## Measured outcome

Both backends completed all 32 cases across nine approaches and three repeats, totaling 1,728 successful authenticated requests. Every repeated ranking, grade, record-evidence check and graph-support count agreed across stores. The CLI SHA-256 was `f993b563243d2c8c06af37bfe0b543dba58816505a3b4b8244b2fabee0466834`. Connection setup and authenticated service work are included in each measured latency. The algorithms are evaluated on the same authored labels. The native and SQLite runs were sequential on a shared host. [SQLite results](sqlite/summary.json) · [Native results](native/summary.json) · [SQLite trace](sqlite/requests.jsonl) · [Native trace](native/requests.jsonl)

| Method | P@3 | Recall@3 | MRR@3 | nDCG@3 | Hard violations / hits | Graph-supported hits | p95 SQLite / native ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| vector | 0.427 | 0.969 | 0.938 | 0.923 | 50 / 96 | 0 | 50.04 / 16.64 |
| bm25 | 0.375 | 0.875 | 0.875 | 0.871 | 35 / 74 | 0 | 54.29 / 15.89 |
| structured | 0.354 | 0.812 | 0.630 | 0.640 | 43 / 82 | 0 | 42.60 / 15.17 |
| graph | 0.448 | 1.000 | 0.953 | 0.934 | 0 / 49 | 49 | 44.43 / 19.34 |
| eligible_vector | 0.448 | 1.000 | 1.000 | 0.975 | 0 / 49 | 49 | 66.10 / 20.16 |
| eligible_bm25 | 0.396 | 0.922 | 1.000 | 0.968 | 0 / 43 | 43 | 62.08 / 23.96 |
| rrf | 0.448 | 1.000 | 1.000 | 0.990 | 0 / 49 | 49 | 57.81 / 20.32 |
| normalized | 0.448 | 1.000 | 1.000 | 0.990 | 0 / 49 | 49 | 60.52 / 21.06 |
| ann_rrf | 0.448 | 1.000 | 1.000 | 0.990 | 0 / 49 | 49 | 43.50 / 22.94 |

Each eligibility-aware plan returned zero hard violations. RRF supplied verified source IDs and supporting graph relationships for all 49 products returned across the 32 distinct scenarios. Each returned fact and product passed the evaluated validity interval. Plain vector and BM25 omit customer restrictions and produced 50 and 35 violations respectively. The measured RRF p95 met the proposed 30 ms target on native and missed it on SQLite. These measurements concern one small retail fixture.
