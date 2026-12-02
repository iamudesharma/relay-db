# Wider-vector IVF routing diagnostic

This offline comparison uses the first 10,000 rows from the archived 768-dimensional uniform corpus. The original 24 queries serve as development cases. A separately seeded set of 48 queries supplies new holdouts. The script derives exact cosine top tens from the stored Float32 vectors and retains all ordered results and input fingerprints.

The NumPy model reproduces the product's hash-selected training sample, parent and child split, deterministic farthest-first seeding and four spherical refinement rounds. Floating-point reduction and memory access can differ from the Rust disk implementation. The comparison attributes recall loss between coarse routing and Int8 candidate cutoffs under equivalent logical work caps. It reports the 10-candidate cutoff and a separate 32-candidate exact-rerank window. Candidate widening uses authoritative Float32 scores and leaves routing coverage unchanged.

Both arms cap probes at 64 and share a row ceiling fixed from the original development queries. The alternative scores each centroid with a bounded list-size penalty and skips lists that exceed the remaining allowance. The development sweep selects the penalty before generating the independent holdout. Wider representative passages, physical I/O, deadlines and the million-passage requirement retain their own gates.

## Observed results

The model trained on 5,461 records and produced 347 populated lists of 11 to 136 rows. List-size coefficient of variation was 0.310. Fixed routing reproduced the archived 0.4083 Recall@10 on the 24 development queries. Their p95 of 1,940 rows defined the common holdout ceiling. The selected penalty was 0.01 based on development routing coverage of 0.4125.

| Holdout policy | Exact neighbors reached | Int8 top-10 Recall@10 | Recall with a 32-candidate Float32 rerank | P95 posting rows |
| --- | ---: | ---: | ---: | ---: |
| Fixed centroid order | 0.3958 | 0.3958 | 0.3958 | 1,925 |
| Size-aware budget fill | 0.3813 | 0.3813 | 0.3813 | 1,867 |

Both arms completed all 48 holdouts within both ceilings. The alternative won three queries, tied 36, and lost nine. Int8 top-10 and the widened exact rerank recovered every routed exact neighbor on every query. Coarse routing caused the measured recall loss. The size-aware alternative used fewer posting rows and missed more exact neighbors, so the existing probe policy remains the runtime default. This uniform fixture provides no evidence for a recall gain on wider passage embeddings.

P95 selection and Int8 scoring were 0.075 ms and 1.338 ms for fixed ordering, and 0.140 ms and 1.248 ms for size-aware fill. The offline Python process peaked at 241.94 MiB, including model construction and reference work. The host swap-out counter was constant. These timings omit persisted index reads, verification, authority fetches, transport and deadline admission. [Per-query oracle and rankings](holdouts.json) · [Host before](host-before.log) · [Host after](host-after.log)

```sh
out=docs/benchmarks/phase16-iteration5-ann/holdouts.json
VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH=target/phase10-vector-data/embedded-python \
  /opt/homebrew/opt/python@3.13/bin/python3.13 scripts/phase16/ivf_routing_diagnostic.py \
  target/phase10-2-uniform-768 "$out"
```

[Archived input and geometry context](../phase16-parallel-iteration4/vector/README.md#wider-native-geometry-checks)
