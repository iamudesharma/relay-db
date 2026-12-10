# Matched authenticated passage retrieval

SQLite WAL/FULL and experimental Native global WAL each completed all 320 authorized HTTP queries with verified, current index watermarks. The fixture reuses the archived 638 passages and 64 HotpotQA bridge queries encoded with multilingual E5 small, revision `614241f622f53c4eeff9890bdc4f31cfecc418b3`. Packed Float32 corpus and query hashes match the prior reference. Exact execution matched all 64 archived ordered top tens on both engines. Each matched pair of engines returned identical ordered results for a given query and mode. [Fixture provenance](../phase11-graphrag/hotpot-corpus.json) · [Unchanged embedded IVF archive](../phase16-parallel-iteration4/vector/README.md)

| Requested search path | Exact-neighbor Recall@10 | Gold-source Recall@10 | SQLite p50/p95/p99, ms | Native p50/p95/p99, ms |
| --- | ---: | ---: | ---: | ---: |
| Resident exact Float32 | 1.0000 | 0.9766 | 1.125 / 2.261 / 2.743 | 1.089 / 3.149 / 4.896 |
| Resident HNSW, ef 96 | 1.0000 | 0.9766 | 1.209 / 4.270 / 5.163 | 2.323 / 4.019 / 4.286 |
| Linear Int8, ef 128 | 1.0000 | 0.9766 | 7.010 / 10.409 / 11.878 | 7.282 / 9.424 / 9.679 |
| IVF Int8, 4 probes and ef 128 | 0.8500 | 0.9141 | 3.987 / 7.103 / 15.432 | 3.479 / 6.431 / 7.488 |
| IVF Int8, 64 probes and ef 128 | 1.0000 | 0.9766 | 6.208 / 8.616 / 11.414 | 6.842 / 9.302 / 10.903 |

The highest gold-source result covered 125 of 128 supporting source IDs. The four-probe IVF path covered 117 and scanned 104 rows and 122,904 logical bytes at p95. The 64-probe path scanned all 638 rows and 350,334 logical bytes. Each engine marked all 256 approximate results incomplete. Every timed request reused the established HTTP connection. Latencies cover request encoding, transport, authentication, retrieval and response decoding. [SQLite requests](sqlite.jsonl) · [Native requests](native.jsonl)

Both resident indexes charged 2,512,476 bytes. The Linear Int8 and IVF artifacts occupied 274,150 and 350,334 bytes respectively. SQLite and Native RSS sampled after all queries was 25.97 and 31.95 MiB respectively. The harness verified each index before timing and rotated arm order across queries. This is one warmed local window per backend. Sampled swap-out counters held steady and swap-in counters increased. No Cargo, rustc or llama-server process was present at either host snapshot. [SQLite summary](sqlite.json) · [Native summary](native.json) · [Host before](host-before.log) · [Host after](host-after.log)

The passage collection is a union of supplied contexts for these labeled queries. Resident exact was the fastest observed p95 on this fixture. The result leaves the independent million-passage objective open. The locally verified larger controls use ESCI product vectors or GloVe word vectors, with distinct relevance and geometry requirements. No product defaults changed. [Prior corpus and holdout audit](../phase16-parallel-iteration8/retrieval/README.md)

## Reproduce

Use the frozen initial Iteration 9 release executables and a new output directory. The SQLite arm selects the production default in the dual-backend executable. The Native arm uses the SQLite-free executable with global WAL. [Executable hashes](executables.sha256)

```sh
out=$(mktemp -d)
bin=target/phase16-iteration9-passage-executables
for backend in sqlite native; do
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/passage_retrieval.py --http \
    "$out/results" "$out/fixture" target/phase11-fixtures/hotpot-encoded.jsonl \
    "$bin/relaydb-$backend" "$backend"
done
```

[Untimed smoke](smoke.log) · [Outer exit statuses](outer-status.txt) · [SQLite child status](sqlite.server-status) · [Native child status](native.server-status) · [Capture checksums](captures.sha256)
