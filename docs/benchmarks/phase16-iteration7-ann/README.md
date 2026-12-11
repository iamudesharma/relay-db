# Bounded persisted proximity-walk diagnostic

This offline experiment adds a different navigation arm to the fixed IVF control. It builds degree-32 edges from blocked exact similarities over the first 10,000 archived uniform 768-dimensional rows. A bounded best-first walk reads deterministic fixed-offset node frames containing an Int8 code and the adjacent IDs. Reopened query files use a pinned header and source fingerprint, plus an independent checksum per frame. The walk retains a bounded shortlist for authoritative Float32 reranking. The fixed-offset layout follows the disk-resident graph idea from DiskANN. This fixture builds exact neighbors offline for the small corpus. [DiskANN paper](https://proceedings.neurips.cc/paper_files/paper/2019/hash/09853c7fb1d3f8ee67a61b6bf4a7f8e6-Abstract.html)

The graph and fixed persisted IVF share ceilings of 1,940 scored rows, 2,586,708 logical index bytes and 32 authoritative rerank records. IVF probes and graph node expansions each have a separate ceiling of 64. Logical index bytes include checked frame or posting data and the relevant header or directory. The reader uses the existing fixed IVF persistence and exact oracle implementation. Both reopen private immutable artifacts. OS page cache remains retained.

The 24 archived development queries choose the graph entry count from 8, 32 or 64. The runner then generates 96 newly seeded holdouts. Exact full search supplies truth and measures its independent reference cost outside the approximate budgets. The separately labeled Faiss resident HNSW control loads a complete Float32 copy and reports distance evaluations with a Float32 vector-byte lower bound. Its effort setting is chosen on development queries. Its library controls effort and can exceed the measured byte or work ceilings. The report counts any breaches individually. [HNSW paper](https://arxiv.org/abs/1603.09320)

The preflight exercises complete file reopen, corrupt-frame rejection, corrupt-file rejection, rejection after a changed source fingerprint, exact reranking and recovery of the unchanged artifact. It also verifies the installed Faiss comparison can reopen its own artifact and report distance-evaluation counters. Online mutations, tenant memory reservations and physical disk throughput remain outside this fixture. Runtime IVF policy and production settings retain their existing boundaries. [Preflight](preflight.log) · [Prior IVF diagnostic](../phase16-iteration6-ann/README.md)

## Measured holdouts

The development set selected 32 graph entry points and Faiss `efSearch=8`. All 96 new holdouts completed on every arm. All approximate queries returned ten distinct IDs, and every disk query stayed inside its row, logical byte, navigation and authority limits. The five corruption and reopen controls passed. [Holdout rows, file hashes and controls](holdouts.json) · [Exit code](timing.status)

| Arm | Recall@10 | p50 | p95 | p99 | p95 candidate rows or comparisons | p95 candidate bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Exact Float32 authority | 1.0000 | 5.600 ms | 6.076 ms | 6.870 ms | 10,000 | 30,720,000 authority payload |
| Persisted fixed IVF | 0.3948 | 2.770 ms | 3.020 ms | 4.361 ms | 1,934 | 2,582,052 logical index |
| Persisted disk proximity walk | 0.3542 | 15.524 ms | 16.338 ms | 16.530 ms | 1,841 | 1,723,488 logical index |
| Resident Faiss HNSW | 0.0729 | 0.173 ms | 0.223 ms | 0.274 ms | 580 | 1,781,760 resident vector lower bound |

The disk walk recovered more exact neighbors than fixed IVF on 29 queries, tied on 18 and recovered fewer on 49. Both persisted arms retained all routed exact neighbors through Int8 shortlist selection and Float32 reranking. The graph reduced p95 logical index bytes by 33.2% relative to fixed IVF. Its recall fell by 0.0406 and its p95 rose from 3.020 to 16.338 ms in the Python diagnostic. Fixed IVF therefore remains the runtime choice, and the proximity walk remains an offline failure capture. All 96 Faiss holdouts fit the comparison-count and resident-vector lower-bound caps at the selected effort. Higher Faiss effort exceeded those lower-bound caps on development queries, so the selected Faiss arm is an effort-limited resident control.

The 9,360,312-byte graph took 1,129.26 ms to fit adjacency, 63.73 ms to persist and synchronize, and 18.10 ms for checksummed reopen. The 8,841,268-byte IVF artifact took 257.29 ms to fit centroids and 15.53 ms to persist and synchronize. The 32,160,442-byte Faiss artifact took 10,211.02 ms to build and 20.53 ms to persist and reopen. Shared Int8 encoding took 23.59 ms. Peak process RSS across all builds and queries was 364.92 MiB. Temporary derived files were removed after checks completed. [Artifact sizes and build timings](holdouts.json)

This is a serial warm-cache comparison on a shared arm64 macOS host using Python 3.13.2, NumPy 2.5.5 and Faiss 1.12.0. The one-minute load average went from 8.84 to 7.37. System VM counters recorded 241 additional swap-in pages and unchanged swap-out counts. The measurements combine each implementation's software overhead with its cached query work. Dedicated-host performance, device I/O, production mutation recovery and representative passage recall remain unqualified. [Host before](host-before.log) · [Host after](host-after.log)

## Reproduce

```sh
out=$(mktemp -d)
VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  PYTHONPATH=target/phase10-vector-data/embedded-python \
  /opt/homebrew/opt/python@3.13/bin/python3.13 scripts/phase16/disk_proximity_diagnostic.py \
  target/phase10-2-uniform-768 "$out/holdouts.json"
```
