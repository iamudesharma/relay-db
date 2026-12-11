# Scalable lexical retrieval

The rebuildable lexical index keeps each term and literal identifier string once in its dictionary. Reverse document lists share dictionary keys through reference-counted strings. Each term keeps a sorted, contiguous posting array. One token position sits inside the posting, and repeated tokens keep a packed slice of 16-bit absolute offsets. Literal identifiers use sorted document-number arrays. Postings retain the existing Unicode61 analysis and BM25 order. An exact identifier lookup visits only its matching posting list. All-terms and phrase requests visit the shortest required posting list first, then probe other lists by binary search. The existing union iterator handles disjunctions and prefix terms. All paths retain deadline, work, authorization and typed eligibility checks. [Index and accounting](../../crates/relay-core/src/retrieval_text.rs) · [Posting layout](../../crates/relay-core/src/retrieval_text/posting.rs) · [Query executor](../../crates/relay-core/src/retrieval_text/search.rs)

The runtime reserves vector storage separately and shares the remaining collection reservation between metadata and lexical work. A replacement preflights analysis and concurrent buffer growth before removing its earlier postings. Charge accounts for retained array capacity and a per-allocation allowance. Deleting the last member drops its posting list and key. Other lists retain capacity for future writes. Rebuilding compacts capacity around current members. Verification reconstructs the accounting from actual list capacities and checks forward and reverse associations plus every position. [Runtime reservation](../../crates/relay-core/src/retrieval/catalog.rs) · [Deletion and bounded query tests](../../crates/relay-core/src/retrieval_text/tests.rs)

## Phrase position matching

After the document-level intersection, RelayDB starts positional checks with the least frequent term in that document. The query still uses the same BM25 term frequencies and visits documents in the same order. [Phrase executor](../../crates/relay-core/src/retrieval_text/search.rs)

Let `P[i]` be the ordered positions of the term at query offset `i`. A phrase of length `m` matches exactly when some start `s >= 0` satisfies `s + i ∈ P[i]` for every `0 <= i < m`. For any anchor offset `a`, every such match contributes `p = s + a` to `P[a]`. Enumerating `P[a]` therefore reaches every possible match. For each enumerated `p`, checked subtraction gives `s = p - a`, which already satisfies the requirement for `P[a]`. Checked addition and binary search enforce every other requirement. Thus every reported match is valid, including phrases that reuse a term. A one-term phrase has already matched its posting. The bound of 128 query tokens keeps query offsets representable as `u16`. The test compares 120 phrases against 364 token sequences using contiguous token windows as the oracle. [Exhaustive property test](../../crates/relay-core/src/retrieval_text/tests.rs)

Two distinct terms need only one adjacent-position lookup per candidate. The executor chooses the shorter of the two position lists. For a repeated two-term phrase, any two positions whose difference is one must be neighbors in the strictly ordered list, since no integer lies between them. A scan of successive positions therefore gives the same result with no binary searches and linear worst-case work in the length of the list. The phrase predicate still runs after the same score calculation. [Position executor](../../crates/relay-core/src/retrieval_text/search.rs)

For exact aliases, a valid index requires a bijection between reverse entries and posting edges. Define `R` as the set of document and alias pairs enumerated from reverse lists and `F` as the set enumerated from postings. The per-alias membership checks prove `R ⊆ F`. Strict ordering in each reverse list and unique document numbers make the measured reverse count `|R|`. The verified posting count is `|F|`. For finite sets, `R ⊆ F` and `|R| = |F|` imply `R = F`. Before the strict ordering check, a document with exact postings for `a` and `alias` could provide the reverse list `[a, a]` and pass both the membership and raw count checks. The test reproduces that counterexample by modifying the reverse list directly. [Index verifier](../../crates/relay-core/src/retrieval_text.rs) · [Counterexample and collision properties](../../crates/relay-core/src/retrieval_text/tests.rs)

### Embedded release benchmark

Each workload used 128 prebuilt documents and timed a phrase query capped at 128 hits. Each of five paired runs used 10 warmups and 101 timed queries per variant and workload. The table reports the median run p50 and median run p95 on an arm64 macOS development host with Rust 1.96.0. For the common-first workloads, half the documents placed the rare word immediately after the final common word and half inserted a gap. The harness checked the result counts and that each returned ID was eligible. Timings cover the in-memory lexical path through `TextIndex::search`. The baseline used the original phrase executor from `94f7e6d` in the same working tree. Build and run the harness with `cargo run --locked --release -p relay-core --example phrase_search`. [Benchmark harness](../../crates/relay-core/examples/phrase_search.rs)

| Workload | Baseline p50 / p95 | With positional anchor p50 / p95 | p50 speedup |
| --- | ---: | ---: | ---: |
| 16,382 common positions per document, common word first | 2,078.71 / 2,171.63 µs | 13.00 / 13.67 µs | 159.90× |
| 4,095 common positions per document, common word first | 524.96 / 560.92 µs | 11.67 / 12.58 µs | 45.00× |
| 4,095 common positions per document, rare word first | 7.25 / 7.67 µs | 7.33 / 7.54 µs | 0.99× |
| One common position per document, common word first | 6.38 / 6.54 µs | 6.33 / 6.71 µs | 1.01× |
| 4,095 positions per document, query repeats the same word | 16.58 / 17.63 µs | 17.38 / 18.04 µs | 0.95× |

The matched authenticated HTTP test measured the phrase change on SQLite WAL/FULL and Native global WAL. [End-to-end phrase results](../benchmarks/relaydb-followthrough/README.md#phrase-search-over-authenticated-http)

## SciFact measurements

All four BM25 candidate and Phase 10 trials returned identical ordered top-ten lists across 300 judged queries over 5,183 articles. The compact engine completed both builds at a 72 MiB lexical budget. A separate 48 MiB lexical attempt twice hit admission. The reserved size fell by 81.35%. Retrieval, rankings and metadata filters use the same snapshots and policies as Phase 10. [Matched raw evidence and fingerprints](../benchmarks/phase10-1-scalable-retrieval/planner/scifact-72/manifest.json) · [Top-ten parity](../benchmarks/phase10-1-scalable-retrieval/planner/scifact-72/parity.json) · [48 MiB refusals](../benchmarks/phase10-1-scalable-retrieval/planner/scifact/summary.jsonl)

| Method | Retained charge or page bytes | Whole-process peak RSS MiB | Build s | Query p95 ms | nDCG@10 |
| --- | ---: | ---: | ---: | ---: | ---: |
| RelayDB Phase 10 | 345,811,479 charged | 81.06 / 80.44 | 1.90 / 1.92 | 1.12 / 4.82 | 0.662 |
| RelayDB compact | 64,515,339 charged | 52.78 / 52.67 | 2.17 / 2.20 | 0.85 / 0.93 | 0.662 |
| SQLite FTS5 | 4,968,448 page bytes | 15.67 / 16.03 | 0.14 / 0.15 | 11.93 / 11.89 | 0.669 |
| Tantivy in memory | — | 48.42 / 48.30 | 1.87 / 1.85 | 0.24 / 0.23 | 0.661 |

The serial trials ran in forward and reverse engine order on a shared Apple Silicon development host. All use the same SciFact query set and Unicode61 tokenization. FTS5 uses its rank ordering and Tantivy uses its own BM25 implementation. These controls have distinct cache and durable storage behavior. The embed measurements omit network and application mutation latency. [Full trials and tool versions](../benchmarks/phase10-1-scalable-retrieval/planner/scifact-72/summary.jsonl) · [Original Phase 10 methodology](BENCHMARKS.md)

| Compact lexical charge component | Bytes |
| --- | ---: |
| Positional posting capacity, including inline single positions | 33,444,292 |
| Reverse term and identifier references | 11,835,854 |
| Separate repeated position arrays | 7,956,550 |
| Term dictionary | 7,873,755 |
| Document tables and IDs | 2,079,882 |
| Identifier dictionary and posting capacity | 1,325,006 |
| Peak single-document analysis allowance, temporary | 1,037,832 |

The macOS aggregate allocator sampled 49,350,768 bytes in use after build verification versus 96,288 before build in each compact process. It reported 88,080,384–92,274,688 bytes of allocated arena space. Those values include the process's other allocations. They measure different resources from the retained admission charge, maximum RSS and FTS5 page size. [Recorded allocator and index samples](../benchmarks/phase10-1-scalable-retrieval/planner/scifact-72/summary.jsonl)

## Authenticated catalog control

The embedded runtime ingested all 5,183 articles and rebuilt under the unchanged 96 MiB collection ceiling on both backends. Each complete catalog retained 84,315,036 charged bytes including reserved vector arrays and row metadata. The SQLite and native runs rebuilt in 5.96 and 4.91 seconds, verified the source, and returned the same ordered top-ten lists as Phase 10 for every held-out query. These shared-host timings accompany an admission and correctness control. [Raw runtime results and commands](../benchmarks/phase10-1-scalable-retrieval/planner/scifact-runtime/summary.json)

## Segment trade-offs

Most of the compact reservation belongs to posting arrays and reverse references. Further position compression targets the 7.96 MB of separately allocated repeated-position arrays. Smaller absolute offsets and short varints would require extra decoding on phrase queries. FTS5 illustrates variable-length and delta-encoded document IDs and positions inside disk-managed index segments. Tantivy illustrates block-compressed postings and score-aware top-K pruning in a mature lexical engine. The measured FTS5 page footprint and Tantivy latency justify evaluating those designs for larger catalogs. Disk segments would need versioned publication and source-watermark validation before replacing the in-memory structure. These trials exercised contiguous in-memory lists, inline positions and shortest-list intersection. [FTS5 index data structures](https://www.sqlite.org/fts5.html#fts5_data_structures) · [Tantivy posting readers](https://github.com/quickwit-oss/tantivy/tree/main/src/postings)

## Reproduction

Use the published SciFact data and binaries recorded in the phase manifests. Build the current memory-reporting example from the repository root.

```sh
CARGO_TARGET_DIR=target/lexical-qa cargo build --locked --release -p relay-core --example phase10_fulltext
python3 scripts/phase10_1/lexical.py /path/to/phase10_fulltext-control \
  target/lexical-qa/release/examples/phase10_fulltext /path/to/tantivy/python \
  /path/to/scifact /path/to/new-capture
```

The authenticated embedded control takes either backend plus the dataset path.

```sh
CARGO_TARGET_DIR=target/lexical-qa cargo build --locked --release \
  --manifest-path experiments/native-storage/Cargo.toml --example phase10_1_lexical_runtime
target/lexical-qa/release/examples/phase10_1_lexical_runtime sqlite /path/to/scifact
target/lexical-qa/release/examples/phase10_1_lexical_runtime native /path/to/scifact
```

## Phase 15.3 authenticated capacity screen

The same 96 MiB collection budget supported 7,189 SciFact and authored multilingual records on both backends. The rebuilt catalog retained 94,375,337 charged bytes even with zero indexed vectors. All 300 judged queries had identical ordered lists across the backends, with 0.781 Recall@10. Authenticated query p95 was 5.79 ms Native and 5.92 ms SQLite. Exact phrase and identifier cases, tenant isolation, update and deletion visibility, and reopen passed. [Raw results and scope](../benchmarks/phase15-3-stabilization/lexical/README.md)

At 17,189 records the authoritative ingest succeeded and both rebuilds returned `OVERLOADED`. The combined resident catalog charges per-record HNSW capacity, retained positional postings, row data and temporary analysis. The wire result does not distinguish the component that exhausted headroom. Keep the 7,189-record charge separate from sampled RSS. An augmented diagnostic corpus gives a reproducible larger input for evaluation of lexical-only reservation and disk-backed approaches. Larger independent language corpora and disk-backed lexical publication remain pending. [Failed and passing controls](../benchmarks/phase15-3-stabilization/lexical/README.md)

## Phase 15.3 continuation

The component profile reproduced the original 7,189-record retained byte count. At the larger size, the same code consumed 28,796,072 bytes for an empty HNSW graph and refused construction after indexing 4,846 records. Deferring the graph and retaining compact scalar fields advanced the build to 16,672 records. Sharing document IDs with the existing identifier dictionary removed two duplicate string allocations per document and let the production loader build all 17,189 records at 99,382,791 charged bytes under the unchanged 96 MiB ceiling. The same changes reduced the smaller profile from 94,375,337 to 74,575,181 charged bytes. [Original, intermediate and final component profiles](../benchmarks/phase15-3-stabilization/continuation/lexical/README.md#component-profile)

A document catalog now allocates its graph only when a searchable vector first arrives and the remaining collection charge can cover the graph and temporary work. An oversized graph transition uses the existing bounded fallback. Scalar eligibility retains the existing equality and numeric range semantics. The lexical index continues to charge posting capacity, position arrays, reverse references and analysis allowances and to verify shared identifier references across both index directions. The larger fixture leaves approximately 438 KiB below the internal nonvector limit. Larger independent corpora remain an open qualification requirement. [Catalog and regression evidence](../benchmarks/phase15-3-stabilization/continuation/lexical/README.md)

The final Native-only and SQLite WAL/FULL releases both rebuilt and verified 17,189 documents at 99,382,791 charged bytes. At that size all 300 judged queries completed with identical ordering across backends and Recall@10 of 0.763. Native p95 was 5.57 ms and SQLite p95 was 5.81 ms on authenticated loopback. The smaller 7,189-document fixture preserved all 300 archived rankings and Recall@10 of 0.781 at 74,575,181 charged bytes. The larger build's process RSS samples were 102.09 MiB Native and 79.89 MiB SQLite. Both releases passed multilingual phrase, exact identifier, tenant isolation, concurrent update and deletion, and reopen controls. [Matched authenticated captures](../benchmarks/phase15-3-stabilization/continuation/lexical/README.md#authenticated-loopback-replay)
