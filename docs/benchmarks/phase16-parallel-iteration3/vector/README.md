# True-width vector execution and frame integrity

The archived 100-dimensional corpus contains one million vectors and 24 exact
holdouts. Their positions, data hashes and padding controls remain unchanged.
The execution change preserves SHA-256 coverage, digest bytes and artifact format.
It compares the existing portable implementation with the optional accelerated
implementation on the same instrumented release executable. The independent
comparison recomputes approximation overlap and checks ordered exact truth
against the archived padded fixture. [Fixture provenance](../../phase16-parallel-iteration2/vector-geometry/README.md)

The prior E5 profiles identified frame checksumming as the dominant scan stage.
That independent measurement drove the execution change. The GloVe runs retain
the existing six probe settings and use the frozen holdouts for validation.
[Prior E5 breakdown](../../phase16-parallel-iteration2/stabilization/README.md#100000-record-e5-results)

`RELAYDB_VECTOR_PROFILE=1` exposes directory validation, centroid selection,
posting read, checksum, combined decode/scoring/heap, overlay and authoritative
reranking timings. Candidate bytes are logical frame traffic. Combined
per-frame candidate work avoids per-row clock overhead.

```sh
out=docs/benchmarks/phase16-parallel-iteration3/vector
fixture=target/phase16-glove-100
bin=target/phase16-iteration3-dual/release/examples/phase10_1_disk_vectors
RELAYDB_VECTOR_PROFILE=1 RELAYDB_VECTOR_PORTABLE_SHA=1 \
  python3 scripts/phase10_2/run_disk_index.py "$out" sqlite-portable "$bin" sqlite \
  1000000 "$fixture/corpus.f32" "$fixture/holdout.f32" glove-twitter-27b-100 \
  --mode ivf-only --dimensions 100
RELAYDB_VECTOR_PROFILE=1 RELAYDB_VECTOR_PORTABLE_SHA=0 \
  python3 scripts/phase10_2/run_disk_index.py "$out" sqlite-accelerated "$bin" sqlite \
  1000000 "$fixture/corpus.f32" "$fixture/holdout.f32" glove-twitter-27b-100 \
  --mode ivf-only --dimensions 100
archive=docs/benchmarks/phase15-3-stabilization/memory-vector-integration/glove/glove-100-1m-native.jsonl
python3 scripts/phase16/summarize_glove_geometry.py --padded-reference "$archive" \
  "$out/sqlite-portable.jsonl" "$out/sqlite-accelerated.jsonl" "$out/native-accelerated.jsonl"
```

The control isolates checksum implementation while preserving probe and rerank
settings. SIMD scoring, adaptive probes, balance changes and new index layouts
remain separate experiments. Word-vector geometry and representative passage
retrieval also remain separate qualification workloads.

## Results at 64 probes

All 144 IVF requests per arm completed with zero errors or fallbacks. Both
accelerated arms met 0.95 recall and sub-100 ms p95 on this 100-dimensional
word-vector fixture. All 24 ordered exact-reference top tens matched the
archive. The separate unbuilt exact query reached its deadline in all three arms.

| Backend and digest | Recall@10 | Query p95 | Query p99 | Integrity p95 | Logical read p95 | Decode, score and heap p95 | Authoritative rerank p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite portable | 0.975 | 146.18 ms | 154.14 ms | 112.64 ms | 11.56 ms | 20.24 ms | 5.01 ms |
| SQLite accelerated | 0.975 | 47.57 ms | 53.64 ms | 18.04 ms | 10.08 ms | 19.65 ms | 3.38 ms |
| Native accelerated | 0.975 | 45.73 ms | 46.49 ms | 18.05 ms | 6.53 ms | 19.64 ms | 2.75 ms |

The p95 candidate span remained 273,513 rows and 38,303,855 logical bytes.
Directory validation stayed below 0.69 ms p95 and centroid selection below
0.03 ms p95 in the three arms. Each stage's percentile is computed independently.
The matched SQLite comparison used the same executable, and the largest change
was in the integrity stage. Native's portable 147.76 ms reference used the prior
release. The local host recorded zero new swap-outs in all three windows.
Physical device I/O and passage relevance retain their separate evidence gates.
[Per-probe recall and ordering](comparison.json) · [Phase p95](profile-summary.json) · [Process ledger](processes.jsonl)
