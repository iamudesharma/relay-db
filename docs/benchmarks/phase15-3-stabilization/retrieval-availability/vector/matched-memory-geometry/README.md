# Existing disk search on the memory holdout

The existing authenticated embedded disk runner reused the first 100,000 vectors of the ESCI Float32 corpus and the exact 24 queries selected for the 100,000-record memory qualification. The query export retained the same order and Float32 values. Both backends independently reproduced all 24 exact top-ten orders. Graph vector collections use a different authoritative row format from persistent memory, so the timings measure the existing disk candidate mechanisms on matched geometry. [Input and query IDs](input.json) · [Results and exact comparison](summary.json)

| Existing candidate mechanism | SQLite Recall@10 / p95 | Native Recall@10 / p95 |
| --- | ---: | ---: |
| Linear disk Int8, 128 rerank candidates | 1.000 / 192.17 ms | 1.000 / 179.37 ms |
| IVF Int8, 32 probes and 128 rerank candidates | 0.8625 / 41.90 ms | 0.8625 / 36.73 ms |
| IVF Int8, 64 probes and 128 rerank candidates | 0.9208 / 77.89 ms | 0.9208 / 59.44 ms |

All 336 indexed probes returned. The separate unbuilt exact runtime control used one query per format and exhausted the two-second deadline in all four cases. The exact ground truth came from the standalone Float32 scan. The linear artifacts used 42,327,496 bytes per backend, and the IVF artifacts used 43,012,844 bytes. Raw captures include builds, verification, reopen and process RSS. The linear file result supports investigating existing disk candidate reuse for wide memory scopes. It leaves the memory-specific snapshot, reindex and evidence contract to be qualified. The 64-probe IVF setting missed the 0.95 objective on this independent set. [SQLite raw](sqlite.jsonl) · [Native raw](native.jsonl) · [Process ledger](processes.jsonl) · [Host preflight](before.json)

```sh
out=docs/benchmarks/phase15-3-stabilization/retrieval-availability/vector/matched-memory-geometry
binary=target/phase15-3-retrieval-dual/release/examples/phase10_1_disk_vectors
for backend in sqlite native; do
  python3 scripts/phase10_2/run_disk_index.py new-matched-memory-disk "$backend" \
    "$binary" "$backend" 100000 target/phase10-vector-data/esci-products.f32 \
    "$out/esci-memory-100k-queries.f32" multilingual-e5-small --mode ivf-compare
done
```
