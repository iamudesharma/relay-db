# Hybrid ranking development experiment

The evaluation selects 64 bridge questions from the same published HotpotQA distractor validation split, with independent selection salt `relaydb-phase10.2-hybrid-development-v1/`. It excludes every ID in the frozen Phase 11 manifest before sampling. Each question keeps its ten original candidate sources. The producer reuses the Phase 11 title-link extraction, embedding model, tokenizer and licensed source inputs. Its manifest records the selected IDs and input fingerprints. The prepared paragraphs and embeddings stay in local scratch storage. [HotpotQA dataset and license](https://hotpotqa.github.io/) · [Phase 11 holdout manifest](../../phase11-graphrag/hotpot-corpus.json)

The authenticated driver collects the full lexical and vector ranks for each small collection. It replays both supported fusion algorithms using per-component windows 3, 5, 8 and 16, and lexical weights 0.25, 0.5, 1 and 2 relative to vector weight 1. Offline metrics use complete paragraphs and independently supplied HotpotQA supporting-fact labels. The online controls verify real source attribution, response budgets, scoring ranks and optional graph expansion. RRF uses the existing constant 60. [RRF paper](https://doi.org/10.1145/1571941.1572114) · [Driver](../../../../scripts/phase10_2/hybrid.py)

Selection used development nDCG@3 first, followed by supporting-sentence recall and Recall@3. The resulting settings were fixed before the 64-question Phase 11 holdout was scored. A separate parity comparison used the existing 384 GraphRAG queries per backend and version. [Development summary](development-summary.json) · [Fixed holdout summary](fixed-holdout-summary.json) · [V2/V3 parity](frozen-parity.json)

Development embeddings took 122 seconds including model loading. Separate 100,000-vector disk workloads overlapped part of the offline encoding. The authenticated quality series ran from 14:12:19 to 14:15:37 UTC while the one-million-vector disk workloads were active. HTTP latencies are advisory shared-host observations. [Series timestamps](series.log) · [Concurrent disk process records](../disk/processes.jsonl)

The first two-case smoke stopped before binding localhost under the default sandbox. The authorized retry passed. The full series used authorized loopback for each disposable server. The preparation script fingerprint predates the addition of the fixed holdout analysis command. Reversing the saved overlay reproduces the original preparation driver bytes. [Preparation manifest](corpus.json) · [Preparation overlay](fixed-qualification-overlay.patch) · [Sandbox failure log](smoke-sqlite.log) · [Successful smoke trace](smoke-sqlite-retry.jsonl) · [Replay unit tests](driver-tests.log)

| Capture | SQLite | Native |
| --- | --- | --- |
| Development component ranks and online context | [Initial control](sqlite.jsonl) | [Selected profile verification](native.jsonl) |
| Development selected profile | [Selected profile verification](sqlite-selected.jsonl) | [Selected profile verification](native.jsonl) |
| Frozen holdout with fixed settings | [Raw](fixed-holdout-sqlite.jsonl) | [Raw](fixed-holdout-native.jsonl) |

The [per-case offline sweep](ranking-predictions.jsonl) retains every configuration. The [development verification](development-verification.json) reconciles backend ordering, truncation and strict hard-filter cases before the holdout. The complete results and conclusion are in the [GraphRAG evaluation](../../../graphrag/BENCHMARKS.md).

## Reproduce

Use a Python environment with NumPy, PyArrow, Hugging Face tokenizers and onnxruntime 1.23.2. Supply the original ONNX model, tokenizer and HotpotQA parquet file with the hashes listed in the corpus manifest. The driver creates disposable database roots. `target/phase11-release-v3/release/relaydb` refers to the pinned release binary. [V3 source and executable provenance](../v3/provenance.json)

```sh
work=target/phase10-2-hybrid
out=docs/benchmarks/phase10-2-retrieval-performance/hybrid
binary=target/phase11-release-v3/release/relaydb
mkdir -p "$work"
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
  python3 scripts/phase10_2/hybrid.py prepare \
  target/phase11-fixtures/hotpot-validation.parquet target/phase10-text/e5-model.onnx \
  target/phase10-text/e5-tokenizer.json docs/benchmarks/phase11-graphrag/hotpot-corpus.json \
  "$work/development.jsonl" "$out/corpus.json"
python3 scripts/phase10_2/hybrid.py capture "$work/development.jsonl" "$out/sqlite.jsonl" \
  --relaydb "$binary" --backend sqlite
python3 scripts/phase10_2/hybrid.py sweep "$work/development.jsonl" "$out/sqlite.jsonl" \
  "$out/ranking-predictions.jsonl" "$out/development-summary.json"
python3 scripts/phase10_2/hybrid.py capture "$work/development.jsonl" "$out/native.jsonl" \
  --relaydb "$binary" --backend native --selected "$out/development-summary.json"
python3 scripts/phase10_2/hybrid.py capture "$work/development.jsonl" "$out/sqlite-selected.jsonl" \
  --relaydb "$binary" --backend sqlite --selected "$out/development-summary.json"
holdout=target/phase11-fixtures/hotpot-encoded.jsonl
python3 scripts/phase10_2/hybrid.py capture "$holdout" "$out/fixed-holdout-native.jsonl" \
  --relaydb "$binary" --backend native --selected "$out/development-summary.json"
python3 scripts/phase10_2/hybrid.py capture "$holdout" "$out/fixed-holdout-sqlite.jsonl" \
  --relaydb "$binary" --backend sqlite --selected "$out/development-summary.json"
python3 scripts/phase10_2/hybrid.py fixed "$holdout" "$out/corpus.json" "$out/development-summary.json" \
  "$out/fixed-holdout-summary.json" "$out/fixed-holdout-native.jsonl" "$out/fixed-holdout-sqlite.jsonl"
python3 scripts/phase10_2/hybrid.py parity docs/benchmarks/phase11-graphrag \
  docs/benchmarks/phase10-2-retrieval-performance/v3 "$out/frozen-parity.json"
```
