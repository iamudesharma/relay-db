# Structured graph queries

The Rust entry point is `Tenant::graph_query(collection, GraphQuery)`. The authenticated transport accepts the same structured parameters in the `graph_query` command. A successful reply contains tagged `data` and work counters. This example finds products made by a customer's preferred brand and requires an available product on the second hop.

```json
{
  "op": "graph_query",
  "collection": "knowledge",
  "query": {
    "valid_at": 1780000000000,
    "operation": {
      "op": "match_pattern",
      "start": "customer-42",
      "steps": [
        {"direction": "outgoing", "relationship": "PREFERS", "target": {"labels": ["Brand"]}},
        {"direction": "incoming", "relationship": "MADE_BY", "target": {"labels": ["Product"], "properties": {"available": true}}}
      ],
      "limit": 10
    }
  }
}
```

Each query uses one partition and collection. Native pins one storage snapshot. SQLite uses a single read transaction for every lookup and index page. Both use the same executor, parameter validation, traversal rules, and result ordering. An explicit batched reference read acquires each target partition independently. [Architecture](ARCHITECTURE.md)

## Supported operations

| Operation | Result and ordering |
| --- | --- |
| `get_node`, `get_edge` | Versioned record if visible at the requested valid and recording times. Reading an edge also checks both endpoint nodes. |
| `node_history`, `edge_history` | Per-ID retained revisions in descending recording order. Each includes its asserted validity at `valid_at`, recording interval and provenance. Pages identify pruning and an exclusive continuation timestamp. [Temporal model](TEMPORAL_MODEL.md) |
| `resolve`, `resolve_evidence`, `identity_audit`, `detect_duplicates` | Current canonical entity, binding provenance, retained review and undo history, or normalized-name suggestions within a supplied candidate set. [Entity resolution](ENTITY_RESOLUTION.md) |
| `find_nodes` | A bounded prefix from explicit IDs, a label index, or exact scalar-property index. All labels and typed scalar predicates must match. Explicit ID order is preserved and IDs are deduplicated. Indexed results use ascending ID order. |
| `neighbors` | One edge and two node IDs per visible matching adjacency entry. Parallel relationships and self-loops each have their own edge identity. |
| `traverse` | Ordered breadth-first or depth-first traversal. Returns one representative path per reachable vertex within the requested depth, excluding the start. Depth-first search revisits a vertex reached by a shallower route when that can expose new descendants. |
| `shortest_path` | One shortest unweighted path within the depth bound. The identity path has zero edges. Equal-length options follow the deterministic adjacency order. |
| `match_pattern` | One directed step per array element, with independent relationship, edge-property and destination filters. Paths may revisit a node through distinct edges. An edge appears at most once per path. |
| `current_preferences` | Active scoped relationship records and their provenance under the requested conflict-resolution policy. |
| `rank_entities`, `rank_edges` | Exact filtered top-K over candidate nodes, or explicit edge IDs, with a stored Float32 reference of the requested model and version. |
| `vector_expand` | Exact top-K candidate nodes followed by one filtered adjacency hop for each origin. A shared limit caps returned paths across origins. |
| `product_context` | Current preferences, eligible products, matched preference IDs, product relationships, temporal metadata, applied constraints and optional exact scores. [Voice integration](VOICE_INTEGRATION.md) |

An adjacency step seeks its endpoint, direction and optional relationship prefix. The executor pages up to 16 entries at a time, validates each referenced edge and endpoint against the snapshot, and charges rejected candidates as work. Historical wildcard scans deduplicate edge IDs that have changed relationship type. Scalar filters preserve JSON type distinctions. Property-index seeks accept scalar strings of up to 256 bytes. Candidates for a historical query use explicit IDs because the label and scalar-property indexes describe current state. Current alias bindings and embeddings are available for present-recorded-state resolution and ranking. The executor rejects a recording-time selector for these operations.

## Work and admission bounds

| Limit | Default | Accepted maximum |
| --- | ---: | ---: |
| Depth | 4 | 8 |
| Distinct node IDs inspected, including misses | 256 | 4,096 |
| Edge lookups | 2,048 | 32,768 |
| Intermediate candidates and path extensions | 4,096 | 65,536 |
| Working bytes | 2 MiB | 8 MiB |
| Encoded result bytes | 128 KiB | 1 MiB |
| End-to-end timeout | 250 ms | 2,000 ms |
| Result count where a limit is supplied | Required | 100 |
| Encoded request | 128 KiB | 128 KiB |

Plans validate before execution. The memory/retrieval lane admits at most two concurrent searches per database and uses a bounded shard queue. Native reserves the declared work allowance against the global budget for execution and delivery. Before each variable-sized decode, the adapter checks its raw and decoded scratch allocations against the remaining work allowance. Native overflow values stream into a checked buffer. SQLite reads its source bytes directly from the current row. The executor also charges complete index pages, record payloads, copied paths, intermediate items and candidate IDs against a cumulative estimate. That estimate can reject a plan even when peak live bytes are smaller. The exact response size is checked before delivery. The transport can apply a tighter frame limit.

Work-budget or deadline exhaustion returns an overload error for the operation. No partial answer is released on exhaustion. An explicitly requested result limit can stop an ordered scan or path enumeration early. Exact top-K and product eligibility inspect all candidates needed to justify the result. An absolute deadline covers admission, worker queueing, storage, scoring and response validation. Workers recheck the live grant and expiration while traversing. SQLite bounds lock waits by the remaining deadline and checks cancellation inside longer statements. Native checks cancellation and authorization between overflow chunks. A pending operating-system read can complete after the caller's deadline. The worker holds its lease and search slot until it exits. A final grant and fence check precedes returning data.

## Exact scoring

Referenced embeddings identify the model and version in string metadata fields `model` and `model_version`. Supported dimensions are 384, 768, 1536 and 3072. Cosine similarity, dot product and negative Euclidean distance use the existing exact scoring routine. Scores are ordered descending with stable entity or edge ID ties. Queries reject nonfinite values, a zero cosine query and dimension mismatch for a matching stored model. The optional `work.vector_coverage` records scored candidates, missing references, missing embeddings, other models and stored zero-norm cosine vectors. These counts describe candidates reaching the scoring stage after filtering. Only the visible candidate set is ranked. No index approximation or provider inference occurs.

The structured operations describe the supported language. A future openCypher front end would need explicit lowering and conformance coverage. [Architecture and sources](ARCHITECTURE.md)

## Graph-to-memory context

Graph-enabled builds support the `graph_memory_context` command on the existing authenticated endpoint. The embedded entry point is `Tenant::graph_memory_context`. The Rust client sends the typed request over its existing connection. The Python, JavaScript and Dart SDKs provide HTTP helpers. The `graph_memory_context_http` discovery flag identifies build support. Collection grants and source checks apply to each command.

```json
{
  "op": "graph_memory_context",
  "query": {
    "graph_collection": "knowledge",
    "memory_collection": "decisions",
    "scope": "shared",
    "start": {"by": "id", "id": "customer-42"},
    "step": {"direction": "outgoing", "relationship": "REMEMBERS"},
    "valid_at_ms": 1780000000000,
    "path_limit": 12,
    "recall": {"text": "battery preferences", "limit": 8}
  }
}
```

The target node ID and a positive integer `memory_version` edge property select a memory revision. The server derives the allowlist before recall. An anchor can also use `{"by":"alias","namespace":"alias","identifier":"customer name"}` for current recording time. Historical recording-time requests use direct anchors. One valid time and optional recording cutoff apply to both reads. Edges without a memory revision are ordinary graph edges. Malformed revision properties make the graph result incomplete.

The command checks both collection grants before traversing. A credential restricted to one collection can use it when both inputs use that collection. The command uses the caller's authenticated partition and private or shared memory scope. Memory recall still checks the requested revision, temporal eligibility, exact model scores, and independently authorized source evidence. Equivalent same-source records share a retained result and each graph link still identifies its own evidence. A link attached to a retained alias representative includes `retained_as`. Opposing and independently sourced facts remain distinct.

The command reads an independently committed graph snapshot and memory snapshot. Before delivery it resolves the anchor again when applicable and confirms the ordered graph projection, including one lookahead path. A changed projection returns `RESYNC_REQUIRED`. A retry starts with a fresh graph read. Context describes memory and source checks at their own observation times. The reply reports `graph_complete`, memory completeness and combined `complete`, candidate count, graph work counters and links for retained memory. Stale revision references and unavailable source evidence produce no retained memory or graph link.

The command accepts up to 32 paths plus one lookahead. It uses the context admission pool and the smaller of the existing graph and recall deadlines for the entire operation. Each graph pass applies the caller's existing graph work limits. The command caps serialized graph work results and the composed response at 128 KiB. Memory retains its independent response and token limits. A result beyond the outer cap returns the usual result-byte overload. [Context contract](../memory/CONTEXT_ASSEMBLY.md) · [Benchmarks and verification](../benchmarks/phase16-parallel-iteration2/graph-memory/README.md)

The experimental `intelligent_context` command shares the bounded graph projection and confirmation. It can combine authoritative graph revisions with separately selected semantic, lexical and structured memory candidates. Collection grants, evidence validation and the context admission pool also apply to the expanded request. [Intelligent context request and limits](../memory/CONTEXT_ASSEMBLY.md#intelligent-context-composition)

## Verification

Run the integration and deterministic fault suites from the workspace root.

```sh
cargo test --locked --offline -j1 -p relay-core --features native-multimodel --test phase9_query -- --test-threads=1
cargo test --locked --offline -j1 -p relay-core --features native-multimodel --lib graph_query:: -- --test-threads=1
cargo clippy --locked --offline -j1 -p relay-core --features native-multimodel --all-targets -- -D warnings
```

The integration suite runs the same reference multigraph, historical traversal, catalog, inference, alias, hard limit and concurrent revision checks on SQLite and native. A development run encountered one overload during a 32-edge fixture transaction. The original log records the refusal during setup. The final integration suite and three additional executions of the same reference-test binary completed. Its root cause was undetermined. [Initial run](../benchmarks/phase9-graph/verification/query-first-attempt.log) · [Integration suite](../benchmarks/phase9-graph/verification/query-integration.log) · [Repeat results and executable fingerprint](../benchmarks/phase9-graph/verification/query-reference-repeats.jsonl)
