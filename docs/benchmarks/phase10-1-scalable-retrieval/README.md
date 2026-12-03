# Phase 10.1 evidence

The Phase 10 raw captures remain under their original directory. This phase used matched ESCI and SciFact fixtures, an extended uniform-vector holdout and a new million-vector clustered fixture. The raw rows, source and binary identities, configurations and reproduction commands sit beside their experiment. Developer-host timing includes the contention documented in each capture. [Phase 10 evidence](../phase10-vector-fulltext/README.md)

| Experiment | Evidence |
| --- | --- |
| Real-product selectivity sweep | [10K and 100K source inventory](planner/esci/manifest.json) · [Eight-level reconciliation](planner/esci/summary.jsonl) |
| Uniform HNSW recall and topology | [Float32 corpus and comparator](planner/uniform/manifest.json) · [Insertion-order control](planner/insertion-order/summary.jsonl) |
| Compact lexical engine | [Matched orders, raw measurements and charge](planner/scifact-72/summary.jsonl) · [Exact ordered parity](planner/scifact-72/parity.json) · [Authenticated runtime capacity](planner/scifact-runtime/summary.json) |
| Persistent quantized vector files | [100K real, 1M clustered, reopen and failures](disk/README.md) |

[Phase report](../../PHASE10_1_SCALABLE_RETRIEVAL.md) · [Workspace verification](../phase11-graphrag/README.md)
