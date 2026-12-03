# Planner and lexical evidence

- [ESCI matrix](esci/manifest.json) covers the same real product vectors at 10,000 and 100,000 records, eight filter levels and 32 held-out queries. [Joined results](esci/summary.jsonl)
- [Uniform 100K comparison](uniform/manifest.json) binds identical 384-D uniform vectors and split queries to RelayDB and Faiss. [Historical top-ten parity](uniform/phase10-parity.json)
- [10K insertion-order screen](insertion-order/summary.jsonl) repeats the first 10,000 uniform vectors in ascending and reverse order.
- [Matched SciFact controls](scifact-72/summary.jsonl) cover the lexical candidate, fingerprinted Phase 10 replay, FTS5 and Tantivy. [Old 48 MiB admission failures](scifact/summary.jsonl)
- [Authenticated embedded SciFact](scifact-runtime/summary.json) exercises durable ingestion, rebuild, verification and lexical search under the 96 MiB runtime collection limit on both backends.
- [Planner integration tests](planner-tests.log) and [lexical unit tests](lexical-final-tests.log) cover exact policy, strict completeness, eligibility, literal IDs, Unicode, phrase intersection, consistency and work budgets. [Standalone strict Clippy](research-clippy.log)

The uniform evidence measures retrieval quality on a shared workstation. The separate build, query and process timings characterize those runs. Dedicated-host capability and production promotion use independent qualification.

## Vector reproduction

Use the original Phase 10 E5 corpus directory with `esci-products.f32` and `esci-heldout.f32`. NumPy and Faiss are benchmark-only dependencies. The runner deterministically generates the uniform vectors, writes temporary index snapshots for topology analysis, and retains raw ordered result IDs. [Phase 10 ESCI inputs](../../phase10-vector-fulltext/vector/esci-manifest.json)

```sh
CARGO_TARGET_DIR=target/planner-qa cargo build --locked --release \
  --manifest-path experiments/native-storage/Cargo.toml --example phase10_1_planner
python3 scripts/phase10_1/ann.py target/planner-qa/release/examples/phase10_1_planner \
  /path/to/phase10-embeddings target/planner-data /path/to/esci-capture --only esci
python3 scripts/phase10_1/ann.py target/planner-qa/release/examples/phase10_1_planner \
  /path/to/phase10-embeddings target/planner-data /path/to/uniform-capture --only uniform \
  --case uniform-100k --case uniform-100k-m24
python3 scripts/phase10_1/ann_report.py /path/to/uniform-capture
```

[Planner decisions and comparison](../../../vector/QUERY_PLANNER.md) · [Lexical accounting and reproduction](../../../fulltext/SCALABILITY.md)
