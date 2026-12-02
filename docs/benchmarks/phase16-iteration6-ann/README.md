# Persisted IVF navigation diagnostic

Iteration 5's offline uniform-vector control located the main recall loss before Int8 scoring. This follow-up tests two changes to posting membership on the same first 10,000 archived uniform 768-dimensional vectors and the same trained leaf centers. It retains the original hierarchical posting assignment as the paired control. [Prior attribution](../phase16-iteration5-ann/README.md)

- **Global leaf assignment** moves a row to its best other leaf when the cosine gain over its hierarchically assigned leaf clears a threshold. This tests whether the training/query mismatch matters while keeping one posting per row.
- **Bounded overlap** adds one alternate posting for each of a fixed fraction of rows whose best other leaf most closely competes with or outscores the primary leaf. Each duplicate consumes posting bytes and scoring work. The reader deduplicates identities ahead of the 32-record rerank cutoff. Posting-list overlap has precedent in disk ANN research. [SPANN](https://papers.nips.cc/paper_files/paper/2021/hash/299dc35e747eb77177d9cea10a802da2-Abstract.html)

The 24 archived development queries select the move threshold or replication fraction before the runner generates 96 separately seeded holdouts. All arms use the same 64-probe cap, row ceiling derived from the unchanged development path and equivalent byte ceiling. For each held-out query the driver recomputes exact cosine top ten from the archived Float32 vectors outside the timed section. Timed execution includes directory verification, list selection, checked posting-file reads, Int8 scoring, duplicate handling and re-reading up to 32 authoritative vectors for exact reranking. The per-query artifact-byte counter includes the directory. The authority payload counter reports those rerank reads separately.

The diagnostic writes, synchronizes and reopens three disposable posting artifacts, then records their hashes and removes them. Each uses one shared leaf table, independent per-list SHA-256 and a pinned directory digest. A corruption check flips a private artifact byte and verifies rejection before restoring the fingerprint. This format belongs only to the benchmark. File reads run with the operating-system cache retained after construction. Process RSS includes training and the reference oracle, and the reported artifact bytes are logical reads. The experiment does not exercise tenant authorization, mutation overlays, production resource reservations, network latency or sustained disk throughput.

## Results

The archived development run reproduced fixed Recall@10 of 0.4083 and a 1,940-row p95. The resulting common cap was 1,940 posting rows or 2,586,708 index bytes, including the directory. Development selected a 0.025 cosine gain for global assignment and 10% alternate postings for overlap. Each reached 0.4417 routing recall during development.

| 96 independent holdouts | Exact routing / Int8 / reranked Recall@10 | Posting rows p95 | Unique IDs p95 | Index bytes p95 | Query p50 / p95 / p99 (ms) | Wins / ties / losses vs fixed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fixed | 0.3979 / 0.3979 / 0.3979 | 1,917 | 1,917 | 2,568,860 | 2.657 / 3.005 / 5.377 | — |
| Global leaf | 0.4021 / 0.4021 / 0.4021 | 1,922 | 1,922 | 2,572,740 | 2.695 / 2.920 / 3.069 | 24 / 53 / 19 |
| Bounded overlap | 0.4146 / 0.4146 / 0.4146 | 1,939 | 1,912 | 2,585,932 | 2.742 / 2.986 / 3.072 | 23 / 64 / 9 |

Percentiles use nearest rank, so each arm's p99 is its largest sample. All arms read 98,304 bytes of Float32 authority payload at p95. Overlap recovered 16 additional exact ID occurrences out of 960 and placed 1,000 duplicate postings. The artifact grew from 8,841,268 to 9,617,268 bytes, or 8.8%. Global assignment recovered four additional ID occurrences with the same artifact size as fixed. Int8 and exact reranking matched routing coverage on every measured query. The largest quality constraint remains which lists the query can reach within its budget.

Training 347 centers took 251.65 ms. Mapping alternate leaves over the corpus took 9.09 ms after training. Writing and synchronizing the fixed, global and overlap artifacts took 20.91, 20.63 and 21.94 ms after assignments and encoding. Peak process RSS across training, truth generation and all queries was 275.92 MiB. The isolated slot recorded zero Cargo or rustc processes at both boundaries and no new swap-outs. All 288 query arms respected their bounds, and all three corruption controls passed. [Raw holdouts, hashes and timings](holdouts.json) · [Host before](host-before.log) · [Host after](host-after.log) · [Evidence checks](checks.log)

The modest gains motivate further testing on wider real passage data. The existing runtime IVF policy remains in use. The archived GloVe, 100,000-record ESCI E5 and Iteration 5 navigation evidence still match their recorded digests. [Prior-control verification](previous-controls.log)

## Reproduce

```sh
out=$(mktemp -d)
VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH=target/phase10-vector-data/embedded-python \
  /opt/homebrew/opt/python@3.13/bin/python3.13 scripts/phase16/ivf_navigation_persisted.py \
  target/phase10-2-uniform-768 "$out/holdouts.json"
```

Use the pinned archived inputs and NumPy version recorded in the report. Previous real passage, GloVe and ESCI E5 evidence retains its existing source and scope. [Passage and wider geometry controls](../phase16-parallel-iteration4/vector/README.md) · [GloVe](../phase16-parallel-iteration3/vector/README.md) · [ESCI E5](../phase15-3-stabilization/memory-vector-integration/README.md)
