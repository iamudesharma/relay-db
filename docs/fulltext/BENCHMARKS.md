# Full-text retrieval measurements

RelayDB's Rust BM25 index retrieved the judged SciFact document in its top ten for a mean 0.791 Recall@10. It reached 0.662 nDCG@10 over all 300 independently judged test queries and 5,183 articles. The index was constructed from the concatenated title and abstract of each article. The ranking parameters were fixed before executing the published test queries. The build input contained 7,778,381 UTF-8 bytes. [BEIR dataset](https://github.com/beir-cellar/beir) · [SciFact authors and data](https://github.com/allenai/scifact) · [Raw cases and commands](../benchmarks/phase10-vector-fulltext/text/scifact-final/summary.jsonl)

| Embedded method | Recall@1 | Recall@5 | Recall@10 | Precision@10 | MRR@10 | nDCG@10 | Read p95, two runs ms | Build seconds | Peak process RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| RelayDB BM25 | 0.515 | 0.726 | 0.791 | 0.087 | 0.628 | 0.662 | 2.39 / 3.91 | 4.19 / 2.86 | 80.27 / 80.34 |
| SQLite FTS5, score and stable ID ordering | 0.528 | 0.728 | 0.799 | 0.089 | 0.635 | 0.669 | 11.99 / 30.17 | 0.19 / 0.18 | 13.77 / 13.86 |
| SQLite FTS5, rank-only ordering | 0.528 | 0.728 | 0.799 | 0.089 | 0.635 | 0.669 | 12.75 / 19.75 | 0.19 / 0.19 | 14.67 / 15.47 |
| Tantivy 0.27.0 in memory | 0.515 | 0.723 | 0.791 | 0.087 | 0.627 | 0.661 | 0.56 / 0.28 | 3.11 / 2.64 | 42.11 / 42.31 |

Each process built its own index, then issued all 300 queries once in ascending string-ID order, at concurrency one. The second series reversed the backend order. The Apple arm64 host ran other development work. The final executable SHA-256 was `795be63921aee5d6f3748fbacb3bcf0bbd15290d8aad259e467d14f73299effd`. Earlier screens produced lower RelayDB p95 timings. All raw captures are retained. The range across runs limits conclusions about service latency. [Final configuration and source hashes](../benchmarks/phase10-vector-fulltext/text/scifact-final/configuration.json) · [Original screen](../benchmarks/phase10-vector-fulltext/text/scifact/summary.jsonl) · [Rank-only control screen](../benchmarks/phase10-vector-fulltext/text/scifact-ranked/summary.jsonl)

All four profiles analyzed Unicode61 terms, matched their disjunction and returned up to ten stable document IDs. RelayDB, Tantivy and SQLite use their own BM25 implementations. Repeated query terms were deduplicated. Tiny differences in field length encoding and inverse document frequency can change the order. SQLite was built with its contentless FTS5 index. Both of its ordering choices are included. Tantivy used its Python bindings, an in-memory directory and one indexing thread with a 50,000,000-byte writer budget. Python's SQLite unicode61 analyzer supplied each document's and query's tokens to a whitespace tokenizer. The timing includes query analysis and ID retrieval. Rust linked SQLite 3.54.1. Python linked SQLite 3.48.0. [Rust benchmark](../../crates/relay-core/examples/phase10_fulltext.rs) · [Tantivy benchmark](../benchmarks/phase10-vector-fulltext/text/tantivy_beir.py)

RelayDB charged 345,811,479 bytes against a 512 MiB embedded index budget for its positional, reverse and identifier dictionaries. Whole-process RSS peaked at 80.34 MiB. FTS5 reported a 4,968,448-byte page footprint. These figures describe different resources. The standalone index budget exceeds the authenticated runtime's collection limit. This experiment measures the embedded lexical executor, without transport, ingestion durability or database recovery. Authenticated customer and mixed workload measurements use ordinary database records. [Full-text layout](ARCHITECTURE.md) · [Retail holdout fixture](../benchmarks/phase10-vector-fulltext/customer/holdout-freeze.json)

## Reproduction

Use the BEIR SciFact archive in a local scratch directory. Its SHA-256 is `536e14446a0ba56ed1398ab1055f39fe852686ecad24a6306c80c490fa8e0165`. The repository keeps document and query IDs, measurements and relevance summaries. The original text remains in the publisher's distribution. The BEIR dataset card lists CC BY-SA 4.0. Consult its terms before redistributing source text. [Source download](https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/scifact.zip) · [Dataset card and license](https://huggingface.co/datasets/BeIR/scifact)

```sh
mkdir -p target/phase10-text/datasets
curl --fail --location --output target/phase10-text/datasets/scifact.zip \
  https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/scifact.zip
shasum -a 256 target/phase10-text/datasets/scifact.zip
unzip -q target/phase10-text/datasets/scifact.zip -d target/phase10-text/datasets
uv venv --python 3.13 target/phase10-text/tantivy-env
uv pip install --python target/phase10-text/tantivy-env/bin/python --only-binary :all: --no-deps tantivy==0.27.0
CARGO_TARGET_DIR=target/phase10-text/build cargo build --locked --release -p relay-core --example phase10_fulltext
python3 docs/benchmarks/phase10-vector-fulltext/text/bench.py \
  target/phase10-text/datasets/scifact target/phase10-text/build/release/examples/phase10_fulltext \
  target/phase10-text/tantivy-env/bin/python target/phase10-text/new-results
```

Seven focused unit tests check numeric scoring, exact identifiers, accent folding, filters, phrases with repeated tokens, replace and delete consistency, cancelled updates, bounded prefix expansion, work exhaustion, rebuild parity and inconsistent postings. The first development test command selected zero tests before module registration took effect. An independent target compiled the registered module. The seventh regression rechecks authority before a missing required term can return an empty response. The terms-only SciFact path is unchanged by this later check. The final tree also passed strict Clippy for the core library and benchmark. [Final unit results](../benchmarks/phase10-vector-fulltext/text/unit-current.log) · [Strict Clippy result](../benchmarks/phase10-vector-fulltext/text/clippy-current.log)

To reproduce the exact timed text source from the delivered module, the archived patch reverses the later empty-response authority check and its regression in an isolated checkout. [Timed source differences](../benchmarks/phase10-vector-fulltext/text/scifact-final/timed-text-source.patch)

## Authenticated retail search

Across 32 author-labeled customer cases on both backends, graph-filtered reciprocal rank fusion reached 0.990 nDCG@3 and Recall@3 of 1.000. Every returned product had an evidence reference and supporting relationships, with zero hard-constraint or stale-fact violations. Database and SDK round-trip p95 was 57.81 ms on SQLite and 20.32 ms on native. [All nine approaches and hard constraints](../benchmarks/phase10-vector-fulltext/customer/README.md)

Across 64 independently judged ESCI product queries and 1,314 real product titles, BM25 reached 0.724 nDCG@10 considering the supplied judged candidates. Exact vector search reached 0.808 and fusion 0.801. Over the pooled catalog, normalized fusion reached 0.752 and exact vector search 0.740, with unjudged pairs scored as zero gain. Every filtered search respected the candidate list on both backends. [External shopping labels, evidence and database measurements](../benchmarks/phase10-vector-fulltext/shopping/README.md)
