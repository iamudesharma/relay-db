# Bounded graph-to-memory composition

The local HTTP comparison reuses the authored eight-topic memory fixture and its 24 labeled current facts. The two-request arm performs an authenticated neighbor query and a separately authenticated recall with an explicit list of graph-selected memory IDs and versions. The single-request arm gives the same graph step, temporal cutoff and recall inputs to `graph_memory_context`. It confirms the bounded graph projection before delivery. Each arm runs five repetitions per topic, alternating order within pairs and spacing pairs of operations without concurrent arrivals. The fixture uses small authored embeddings and one graph hop.

The driver tests equality of ordered records, conflicts and graph evidence in each successful pair. It checks every returned record against the expected version, source and evidence verification, including records backed by finalized voice turns. It checks a read credential limited to the graph collection and a separate tenant, then exercises Python, JavaScript and optional Dart HTTP paths. The JSONL captures preserve query outcomes, candidate and graph work counts, latency, compact JSON response size, CPU and RSS observations, source fixture and driver fingerprints, and executable fingerprints. Response bytes measure compact re-encoded results. Transport framing and headers are outside the reported response size.

## Results

Each backend completed all 40 workflows per arm, with 120 of 120 labeled facts recovered in each arm. Ordered records, conflicts and evidence matched in every pair. Each query used three candidate revisions and reported complete context. The graph-only credential received `FORBIDDEN` and the second tenant received zero records. The live Python, JavaScript and Dart calls passed on both binaries. [SQLite raw observations](sqlite/observations.jsonl) · [Native-only raw observations](native/observations.jsonl)

| Backend | HTTP round trips | p50 | p95 | p99 | p95 result bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL, two requests | 2 | 2.74 ms | 5.44 ms | 8.46 ms | 3,969 |
| SQLite WAL/FULL, composed | 1 | 2.02 ms | 4.45 ms | 9.87 ms | 3,219 |
| Native-only shared WAL, two requests | 2 | 3.04 ms | 8.18 ms | 13.71 ms | 3,969 |
| Native-only shared WAL, composed | 1 | 2.18 ms | 3.77 ms | 6.82 ms | 3,219 |

The composed request used one additional graph pass to confirm the result. Each pass visited four nodes, examined three edges and charged 17,025–17,139 bytes of graph work memory. Memory records and memory context size matched. The smaller link projection reduced response bytes by 19%. [SQLite summary](sqlite/summary.json) · [Native-only summary](native/summary.json)

These are serial diagnostics on a 16 GiB Apple M1 Pro with retained OS cache. SQLite process RSS measured 16.92 and 16.95 MiB before and after the comparison, and Native measured 15.06 and 14.38 MiB. The host observed zero compiler processes at both endpoints of each run and recorded swap-in activity during both. The runs compare the two APIs within each backend. The small sample and active local host limit tail estimates and sustained comparisons. [Executable fingerprints](../executables-and-packages.sha256) · [Capture fingerprints](SHA256SUMS)

## Reproduction

Use the workspace root and complete the builds before timing. The SQLite and Native-only runs use the same four-shard fixture, with the SQLite WAL/FULL default and the Native shared WAL profile. `--dart` expects the absolute path to an installed Dart executable.

```sh
out=docs/benchmarks/phase16-parallel-iteration2/graph-memory
sdks/python/.venv/bin/python scripts/phase16/graph_memory_context.py "$out/sqlite" \
  --binary target/phase16-iteration2-dual/release/relaydb --backend sqlite --dart "$dart"
sdks/python/.venv/bin/python scripts/phase16/graph_memory_context.py "$out/native" \
  --binary target/phase16-iteration2-native/release/relaydb --backend native --dart "$dart"
```

## Focused verification

- Three composition cases exercise the SQLite and Native backends in the dual graph build. The same three cases pass in the SQLite-free Native-only core build. They cover versioned current and historical memory, exact graph and memory aliases, conflicting evidence, scope and tenant checks, forgetting, source deletion, result and path limits, and deterministic graph deletion between graph projection and delivery. [Dual graph build](verification/core-final.log) · [Native-only core build](verification/native-only.log)
- The default server build returns the explicit unsupported capability for this command. [Default feature gate](verification/default-gate.log)
- Strict Clippy passed for the graph-enabled core, protocol, server and client libraries. JavaScript strict typing and Dart analysis passed. [Clippy output](verification/clippy-final.log) · [JavaScript declaration check](verification/javascript-types.log) · [Dart analysis](verification/dart-analysis.log)
- The first strict Clippy invocation caught a concurrent writer-command allocation change that enlarged the enum. Its corrected follow-up passed. A separate early build captured a concurrent manifest reference before the benchmark example was present. [Initial Clippy output](verification/clippy.log) · [Manifest window](verification/concurrent-manifest-window.log)
