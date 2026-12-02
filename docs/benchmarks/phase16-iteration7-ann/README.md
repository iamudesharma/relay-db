# Bounded persisted proximity-walk diagnostic

This offline experiment adds a different navigation arm to the fixed IVF control. It builds degree-32 edges from blocked exact similarities over the first 10,000 archived uniform 768-dimensional rows. A bounded best-first walk reads deterministic fixed-offset node frames containing an Int8 code and the adjacent IDs. Reopened query files use a pinned header and source fingerprint, plus an independent checksum per frame. The walk retains a bounded shortlist for authoritative Float32 reranking. The fixed-offset layout follows the disk-resident graph idea from DiskANN. This fixture builds exact neighbors offline for the small corpus. [DiskANN paper](https://proceedings.neurips.cc/paper_files/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)

The graph and fixed persisted IVF share ceilings of 1,940 scored rows, 2,586,708 logical index bytes and 32 authoritative rerank records. IVF probes and graph node expansions each have a separate ceiling of 64. Logical index bytes include checked frame or posting data and the relevant header or directory. The reader uses the existing fixed IVF persistence and exact oracle implementation. Both reopen private immutable artifacts. OS page cache remains retained.

The 24 archived development queries choose the graph entry count from 8, 32 or 64. The runner then generates 96 newly seeded holdouts. Exact full search supplies truth and measures its independent reference cost outside the approximate budgets. The separately labeled Faiss resident HNSW control loads a complete Float32 copy and reports distance evaluations with a Float32 vector-byte lower bound. Its effort setting is chosen on development queries. Its library controls effort and can exceed the measured byte or work ceilings. The report counts any breaches individually. [HNSW paper](https://arxiv.org/abs/1603.09320)

The preflight exercises complete file reopen, corrupt-frame rejection, corrupt-file rejection, rejection after a changed source fingerprint, exact reranking and recovery of the unchanged artifact. It also verifies the installed Faiss comparison can reopen its own artifact and report distance-evaluation counters. Online mutations, tenant memory reservations and physical disk throughput remain outside this fixture. Runtime IVF policy and production settings retain their existing boundaries. [Preflight](preflight.log) · [Prior IVF diagnostic](../phase16-iteration6-ann/README.md)

## Reproduce

```sh
out=$(mktemp -d)
VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH=target/phase10-vector-data/embedded-python \
  /opt/homebrew/opt/python@3.13/bin/python3.13 scripts/phase16/disk_proximity_diagnostic.py \
  target/phase10-2-uniform-768 "$out/holdouts.json"
```
