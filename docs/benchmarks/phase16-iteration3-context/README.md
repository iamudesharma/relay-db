# Iteration 3 intelligent context

The experimental operation combines selected graph, semantic, lexical and
structured candidate sources. It uses the existing memory scope, temporal
eligibility, authority, scoring, evidence and conflict rules. The graph-only
operation keeps its prior request and response. [Wire contract and bounds](../../memory/CONTEXT_ASSEMBLY.md#intelligent-context-composition)

## Functional verification

The core fixtures exercise the graph-only parity path, selection of lexical and
semantic candidates beyond a graph reference, exact-version rejection,
selection budgets, shared scope, a graph-only denied credential and a second
tenant. The synchronized race fixtures change the graph projection or delete a
verified knowledge source during final confirmation. Both return resync rather
than publishing the former evidence. The dual and SQLite-free Native-only
core fixtures each pass five focused tests. The real HTTP scope check exercises
owner success, wrong collection refusal and unauthenticated refusal on both
storage engines. [Dual core](core-dual-final.log) · [Native-only core](core-native-only.log) ·
[HTTP authorization](http-authorization.log) · [TypeScript](javascript-types.log) ·
[Dart analysis](dart-analysis.log) · [Disabled feature](feature-disabled-final.log) ·
[Strict core Clippy](clippy-core.log)

The earlier focused captures retain the storage callback integration failure
and debug stack overflow. The final implementation keeps the shard reader
callback signature and pins composition futures at existing admission and recall
boundaries. The final suites use the ordinary thread stack.
[Initial core log](core-dual.log) · [Debug stack pressure](core-dual-retry.log)

```sh
cargo test --locked --offline -p relay-core --features native-multimodel,native-shared-wal \
  --lib graph_memory::tests:: -- --test-threads=1
cargo test --locked --offline -p relay-core --no-default-features \
  --features native-multimodel,native-shared-wal --lib graph_memory::tests:: -- --test-threads=1
cargo test --locked --offline -p relay-server --features graph,native-shared-wal \
  --test network intelligent_context_uses_existing_http_scope -- --test-threads=1
cargo test --locked --offline -p relay-server --lib graph_memory_command_has_explicit_feature_gate
```

## Local comparison

The driver uses the previous graph-memory labeled fixture and runs the
two-request control, the existing one-request composition and the new
four-source request in varied order on the same authenticated server. Each
arm uses the same subject and property predicates and temporal cutoff. The
four-source request separately measures candidate work and checks its source
budgets. Its record set, ordering, conflict set and graph evidence are compared
against the previous composition. When the service returns a `retained_as`
link, the fixture checks the replacement's text, structured fields, validity
and source against the labeled graph fact. Exact returned IDs and verified
same-source equivalents are counted separately. Relevance results describe
this authored fixture. [Archived control](../phase16-parallel-iteration2/graph-memory/README.md)

Run each arm against the matching frozen executable in a separate local host
window. Use an existing Python SDK environment. Retain a failed or successful
arm in its own output directory.

```sh
backend=sqlite
binary=/absolute/path/to/frozen/relaydb
out=docs/benchmarks/phase16-iteration3-context
PYTHONPATH=sdks/python sdks/python/.venv/bin/python scripts/phase16/intelligent_context.py \
  "$out/$backend" --binary "$binary" --backend "$backend" --rounds 5
```

Use `backend=native` for the Native-only executable. Captures keep
request-level outcomes, response bytes, source diagnostics, graph work,
quality comparisons, process resource snapshots and host pressure. Response
size uses compact JSON. Local HTTP performance and production qualification
have independent acceptance gates.

### Results

Each backend completed 40 requests per arm and returned all 120 labeled current
facts per arm. The four-source route returned 115 original IDs and five
equivalent records mapped to their original graph revision through verified
links. After mapping those aliases, all 40 pairs preserved ordered facts,
conflicts and graph evidence on each backend. The focused fixture exercises
selective structured postings for the semantic and lexical stages. Broader
quality and mixed-workload qualification remain open.

| Backend and arm | Round trips | p50 | p95 | p99 | Response bytes p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite two-request control | 2 | 2.70 ms | 6.33 ms | 14.19 ms | 3,969 |
| SQLite graph-memory control | 1 | 2.31 ms | 4.56 ms | 4.81 ms | 3,219 |
| SQLite intelligent context | 1 | 2.70 ms | 5.64 ms | 5.96 ms | 3,806 |
| Native two-request control | 2 | 3.74 ms | 5.32 ms | 6.71 ms | 3,969 |
| Native graph-memory control | 1 | 2.35 ms | 3.95 ms | 5.40 ms | 3,219 |
| Native intelligent context | 1 | 2.09 ms | 4.98 ms | 5.57 ms | 3,795 |

Each requested source received quota eight. The graph authority accepted three
exact revisions, while the other stages checked three or four eligible
candidates, including the equivalent duplicate when present. The expanded
request spent more time and response bytes than the graph-memory control at
p95. It reduced round trips and response bytes compared with the two-request
control. Both backends returned complete context for all fixture requests.
[SQLite summary](sqlite/summary.json) · [Native summary](native/summary.json)

Before and after the queries, SQLite server resident samples were 16.61 and
19.27 MiB and physical footprint samples were 6.59 and 7.80 MiB. Native samples
were 15.20 and 16.81 MiB resident and 6.61 and 6.92 MiB physical. Each host
window captured zero active compilers and zero new swap-outs at its boundaries.
The shared host recorded new swap-ins during both windows. These process samples
cover all three interleaved arms. [SQLite raw](sqlite/observations.jsonl) ·
[Native raw](native/observations.jsonl)
