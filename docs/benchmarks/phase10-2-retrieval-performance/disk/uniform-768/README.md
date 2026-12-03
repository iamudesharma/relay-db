# Uniform 100,000 by 768 disk-index screen

The corpus and 24 held-out queries use distinct NumPy PCG64 seeds. Each vector is normalized from independent Gaussian components to approximate a uniform direction on the unit sphere. This fixture differs from the clustered and ESCI comparisons. The benchmark computes the exact cosine top ten from the original Float32 corpus separately for each query before ingesting data. [Fixture manifest](fixture.json)

The pinned Phase 10.2 executable compares linear Int8 against indexed Int8 on SQLite and experimental native storage. The backends run serially on the same development host. Each run uses eight authoritative vectors per transaction, 128 candidates for exact Float32 reranking, a two-second query deadline and a 100,000-row scan cap. The indexed probe limits are 1, 4, 8, 16, 32 and 64. It verifies the full artifact and reopens the database before measuring query latency. The OS may retain pages cached during verification. The preceding native mixed run exited at 14:48:55 UTC before fixture generation. [Pinned source and executable](../README.md#reproduction) · [Process ledger](processes.jsonl)

## Results

Both processes exited successfully. All 336 assigned queries completed through their intended plans. The independent exact top tens matched across backends. Linear Int8 reproduced all 48 top tens in exact order. IVF produced identical recall and logical I/O on both backends.

| Plan | Mean Recall@10 | Minimum Recall@10 | SQLite p95 | Native p95 | Logical artifact bytes at p95 |
|---|---:|---:|---:|---:|---:|
| Linear Int8 | 1.0000 | 1.000 | 344.12 ms | 344.69 ms | 100% |
| IVF, 1 probe | 0.0125 | 0.000 | 15.41 ms | 12.83 ms | 1.68% |
| IVF, 4 probes | 0.0375 | 0.000 | 23.09 ms | 17.60 ms | 2.65% |
| IVF, 8 probes | 0.0542 | 0.000 | 23.40 ms | 21.52 ms | 3.78% |
| IVF, 16 probes | 0.0875 | 0.000 | 31.97 ms | 29.70 ms | 6.03% |
| IVF, 32 probes | 0.1708 | 0.000 | 56.07 ms | 44.77 ms | 11.10% |
| IVF, 64 probes | 0.2958 | 0.000 | 82.87 ms | 78.45 ms | 20.53% |

The indexed artifact contained 349 posting lists and used 81,980,420 bytes. The linear artifact used 80,748,556 bytes. SQLite peak RSS was 33.58 MiB and native peak RSS was 51.53 MiB. Native index work peaked at 30.31 MiB and returned to zero. Each backend hit the query deadline on both unbuilt exact preflights. All four failures are preserved separately from the timed plan requests. The quality gap between this screen and the earlier clustered and ESCI fixtures establishes strong distribution sensitivity for the tested probe limits. [SQLite raw capture](uniform-100k-768-sqlite.jsonl) · [Native raw capture](uniform-100k-768-native.jsonl) · [Reconciliation](summary.jsonl)

## Reproduction

Run from the repository root with NumPy 2.5.5 and the pinned executable. The runner verifies the executable and fixture fingerprints before each arm. Use fresh output and fixture directories.

```sh
fixture=target/phase10-2-uniform-768-reproduction
capture=target/phase10-2-uniform-768-captures
binary=target/phase10-2-disk-pinned/relaydb-disk
python3 scripts/phase10_2/uniform_disk.py fixture "$fixture"
for backend in sqlite native; do
  python3 scripts/phase10_2/uniform_disk.py run "$fixture" "$capture" "$binary" "$backend"
done
python3 scripts/phase10_2/summarize_disk_index.py "$capture"/uniform-100k-768-*.jsonl
```

The process ledger records binary arguments, child exit codes and whole-child resource usage. The raw traces preserve failed queries, exact reference IDs, build and reopen measurements, and per-query logical artifact I/O. The dimension, distribution and recall results apply to this fixture on the measured host. [Runner and binary fingerprints](runner.sha256)
