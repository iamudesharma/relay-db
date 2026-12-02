# Uniform vector routing control

The resident Faiss 1.12.0 Float32 reference used the exact 100,000 × 768 unit-sphere corpus and 24 holdouts from Phase 10.2. It used the same 349 list count, hashed 5,461-row training sample and four spherical training rounds. Each bounded query used its RelayDB counterpart's measured row count as the upper search budget. Faiss used flat coarse assignments and full-precision scores, while RelayDB used hierarchical assignment and Int8 candidates followed by exact reranking. The shared-host run used one Faiss/OpenMP thread. [Frozen fixture and RelayDB measurements](../../phase10-2-retrieval-performance/disk/uniform-768/README.md) · [Faiss Float32 index contract](https://github.com/facebookresearch/faiss/blob/main/faiss/IndexIVFFlat.h)

| Probes | RelayDB mean Recall@10 | Faiss, same probes | Faiss, same probes and row caps |
| --- | ---: | ---: | ---: |
| 16 | 0.0875 | 0.0958 | 0.0958 |
| 32 | 0.1708 | 0.1417 | 0.1417 |
| 64 | 0.2958 | 0.2792 | 0.2792 |

At 64 probes, Faiss examined 18,415 rows at p95 and RelayDB examined at most 19,488 per query. The Faiss lists contained 243–329 vector rows, with a median of 286. The resident reference had 308,000,000 posting bytes plus 1,072,128 centroid bytes and whole-process peak RSS of 847.72 MiB on macOS. Faiss in-process p95 at 64 probes was 3.51 ms with row caps. Its timing excludes authentication, disk reads, exact authoritative revalidation and durable index publication. [Complete reference capture](faiss-uniform-768.jsonl)

The low recall also occurred with balanced flat routing and full-precision scoring. A wider budget or a different navigation design remains a research question for this distribution. The experiment provides no reason to change the default probe policy or make disk IVF a default index. Real embedding workloads, selective filters, mutation cost and a matched disk-resident alternative remain separate gates.

```sh
PYTHONPATH=target/phase10-vector-data/embedded-python \
VECLIB_MAXIMUM_THREADS=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
python3.13 scripts/phase15/ivf_reference.py \
  target/phase10-2-uniform-768 \
  docs/benchmarks/phase10-2-retrieval-performance/disk/uniform-768/uniform-100k-768-sqlite.jsonl \
  new-faiss-control.jsonl
```
