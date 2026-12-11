# Bounded memory context assembly

Recall evaluates category, conflict key, subject, typed property equality, retention, valid time and recorded time before ranking. Related entity IDs are explicit identities supplied by the application. No model provider or entity merge is invoked by retrieval.

Candidate discovery uses protected ordered postings in the same tenant partition, visibility scope and collection as the authoritative records. Category and conflict key are indexed directly. Subject and typed property alternatives include retained historical revisions, with a residual posting for records that exceed the per-record limit. A complete selective structured range takes priority over ranking-based discovery. Text discovery probes low-cardinality Unicode terms first and expands a bounded set of candidate conflict groups. Each candidate is verified against the authoritative record before any result or conflict is emitted.

When more than 64 records share an embedding model, version and dimension count, foreground recall probes up to four of the query's strongest signed coordinates. Each current embedding contributes a posting for its strongest signed coordinate, ordered by normalized magnitude. These postings nominate candidates for the existing exact cosine scorer. An embedding whose strongest coordinate falls outside the probed range can be missed even when its exact score is high. The remaining work within the candidate cap can include model and lexical postings. Approximate semantic recall leaves eight of the 64 candidate slots for conflict-group expansion, including independent statements without embeddings. These requests report `complete: false`.

A pure semantic request with a timeout of at least 1,250 ms can use the existing maintenance permit to score compact Int8 codes from its model range. Voice-fenced and conversation requests retain the foreground plan, which is also available when the maintenance permit is busy. The existing model posting is maintained in the same transaction as its authoritative memory revision. The scan stops after scoring at most 100,000 postings or 96 MiB of encoded code and saves a portion of the deadline for hydration and evidence checks. A short list is reranked against authoritative Float32 embeddings within the same 64-record cap. Approximate quality, filter eligibility and result size can still limit an otherwise full code scan, so this plan reports incomplete. An older collection can use the existing bounded reindex to write compact codes. [Implementation, comparison and bounds](../benchmarks/phase15-3-stabilization/retrieval-availability/memory/implementation.md)

The existing persistent-memory endpoint also accepts the opt-in `reindex_embedding` maintenance operation with an `embedding` object containing `model`, `version` and `dimensions`. An unrestricted tenant writer with both knowledge and voice authority can build or verify one derived Linear Int8 file per partition, memory visibility scope and collection. The explicit maintenance operation has a 60-second server budget with corresponding HTTP SDK support. Recall and ordinary reindex use their existing deadlines. The existing cursor-based `reindex` operation brings older posting projections up to date before the file build. A matching verified file returns zero newly indexed records. Reindex after candidate membership or codes change. A concurrent projection change may require retry with `RESYNC_REQUIRED`.

Broad current semantic recall with at least a 250 ms budget can use the file when scope, embedding identity and projection watermark match the pinned authority. Small model ranges and scoped, hybrid, historical, delegated-source, and voice-fenced requests keep their existing plans. The disk forecast reserves one quarter of the remaining deadline for hydration, evidence and context assembly. If the maintenance permit is busy, the file is unavailable, the verification fails, or estimated I/O exceeds the budget, the request uses the existing bounded plan. A fully scored file still returns `complete: false`. Exact Float32 ranking and authoritative source checks follow candidate hydration. Expired or invalidated records can consume provisional candidate slots before they are rejected, so recall for eligibility-heavy cohorts needs separate qualification.

Derived files share vector artifact disk and file-count limits and tenant purge. The authoritative backup remains sufficient to rebuild them. Discard memory candidate files before reusing a root written by a version that predates projection watermark updates. [Format, publication and recovery](../vector/DISK_BACKED_ANN.md#persistent-memory-linear-candidates)

Broad unranked as-of recall checks a bounded posting range of records with retained revisions before using the original category, key or record range. Authoritative valid and recorded times still select the visible revision. Under incomplete discovery, retained historical revisions rank ahead of current statements. Relevance across unrelated subjects requires narrower predicates or a ranking signal.

Text ranking uses the existing positional BM25 implementation over the bounded eligible candidate set. Its scores use that set's term statistics. The request builds a short-lived text index and discards it after ranking. Native storage charges its maximum scratch and retained memory. `lexical_plan` identifies BM25 or token overlap when the analyzer or index limit triggers a fallback. Exact vector scoring reuses the existing cosine function and requires compatible model names, versions and dimensions. Historical revisions retain embedding identity for provenance and can be recalled lexically or by structured filters.

Conflict groups are scoped by subject, category and key. Corrections outrank explicit statements, which outrank inference. Within a class, recorded recency and negative polarity break ties in that order. When relevant eligible records disagree, context includes a preferred record and IDs for opposing assertions. A negative assertion can accompany a matching group through its conflict key. Returned records and conflict references are subject to the same output budget.

Context emits one representative for facts with identical subject, category, key, text, polarity, classification, structured properties, related entities, validity, retention and source. A representative that matches the query takes priority. Distinct sources and conflicting facts retain separate evidence references. All stored records remain available by their individual IDs through authorized inspection and history. A caller using graph or application evidence can submit `identities` with up to 32 objects containing a memory `id` and positive `version`. This allowlist applies before same-source deduplication and uses the same authority and temporal checks as other recall. An explicitly empty list yields no memory candidates. A stale or forgotten revision does not resolve, and an equivalent record under a different ID cannot satisfy the reference.

A request ranks at most 64 authoritative records and returns at most 32. Index probes are individually capped, with at most eight term probes and eight conflict-group expansions. Each record has at most 14 original candidate postings, plus at most one coordinate posting, one retained-history posting and one ordered expiry entry. Residual postings preserve the possibility of a match when token or property capacity is exhausted. Large residual sets, broad candidate ranges, pending legacy backfill, and context limits can all return `complete: false`. Existing collections can use the resumable reindex operation to add the coordinate and history postings. Previously complete structured indexes remain usable during this backfill. Use selective filters, inspect by ID, or enumerate with list cursors when broad recall reaches its limits. The response includes its serialized byte count, a model-independent token estimate, valid and recorded times, lexical plan and applicable scores. Token estimates use one token per three serialized bytes. They are independent of any model vocabulary.

Coverage metadata, index ranges and primary memory rows share one shard-local read snapshot. SQLite reads through a transaction and native storage pins one engine snapshot. The snapshot is released before evidence lookups and optional conversation assembly. Source invalidation and voice fencing use their existing independent validations. A preceding graph request uses its own snapshot; memory revalidates the exact versions provided by that request.

The optional graph-enabled `graph_memory_context` command also accepts graph and memory inputs in one request. The server derives exact versioned identities, runs the same recall checks and confirms the bounded graph projection before delivery. Links for equivalent same-source aliases identify the retained representative and preserve their separate graph evidence. [Graph composition and consistency](../graph/QUERY_ENGINE.md#graph-to-memory-context)

Recall supports a query deadline up to two seconds and checks it through candidate collection and lexical ranking. For source-backed records, it checks partition event position before and after source verification. A concurrent event can cause a resynchronization response when the source evidence may have changed. Ordinary user and application references avoid that check.

## Intelligent context composition

The experimental `intelligent_context` command is available in graph-enabled builds at the authenticated `/v1/command` endpoint. Capability discovery reports `intelligent_context_http`. Rust has a typed embedded and WebSocket request. Python, JavaScript and Dart expose the HTTP request through the existing client. Callers choose the discovery sources for each request. [Graph-only composition](../graph/QUERY_ENGINE.md#graph-to-memory-context)

```json
{
  "op": "intelligent_context",
  "query": {
    "memory_collection": "decisions",
    "scope": "shared",
    "sources": {
      "graph": {
        "collection": "knowledge", "start": {"by": "id", "id": "release-team"},
        "step": {"direction": "outgoing", "relationship": "REMEMBERS"}, "path_limit": 12
      },
      "lexical": "rollback policy",
      "semantic": {"model": "release-vectors", "version": "1", "values": [1.0, 0.0]},
      "structured": true
    },
    "recall": {"properties": {"environment": "production"}, "limit": 8, "timeout_ms": 250},
    "candidate_budget": 32
  }
}
```

| Source | Discovery and eligibility |
| --- | --- |
| Graph | The bounded one-hop projection supplies exact memory IDs and revisions. Visible links carry their graph evidence and optional same-source alias resolution. |
| Semantic | The existing embedding model and version plan nominates memory candidates. Compatible candidates retain authoritative Float32 scores. |
| Lexical | Existing text postings nominate candidates for the authorized positional BM25 ranking pass. The lexical fallback remains visible in the memory response. |
| Structured | The existing structured and temporal candidate plans nominate eligible memory without a score requirement. |

The memory collection grant and shared or private visibility apply across the union. The graph also requires its collection grant. The common recall input provides category, key, subject, scalar property equality, valid time and recording cutoff. Put signal text and embeddings in `sources`. Graph identities come from the graph projection. Missing `valid_at_ms` uses a current time captured when graph is selected. Memory-only calls retain ordinary recall time defaults and reference the same eligible memory scope. No inference service runs.

At least one source is required. The candidate budget defaults to 32 and ranges from the selected source count up to 64. Fixed execution divides shares evenly and assigns any remainder in graph, semantic, lexical, structured order. Quotas cap hydration before a deduplicated union. A source can leave unused quota. The existing recall pass applies memory validity, retention, revision and evidence checks within the deadline. Graph and structured candidates can qualify without a score. Independent conflicting facts survive the existing ranking and context limits. The reply includes per-source plan, quota, discovery time, completeness and eligible candidate count before fact deduplication and output limits. It exposes authorized aggregate counts and retained records and links. Raw rejected candidate IDs and verification epochs stay internal.

### Adaptive execution and context token estimates

Requests can opt in with `"execution": "adaptive"`. The planner redistributes unused graph quota after the authenticated projection. For two or more memory sources, it uses `shared_structured_postings` when the same pinned snapshot proves a complete structured posting range. It hydrates the largest required prefix once and preserves each selected source's ranking signal and cutoff. When the proof is unavailable, sources use their existing bounded discovery paths. All candidates still pass exact scope, temporal, revision, source and evidence checks. Shared discovery uses the existing request deadline and never extends a source's work past that deadline.

With `"execution": "fixed"`, the caller receives the same execution counters without enabling adaptive selection. An omitted execution field retains the previous fixed behavior and response shape. The returned `storage_reads` counts logical reader calls during memory discovery. `index_hydration_keys` counts primary keys passed to indexed hydration. Graph projection and confirmation have their own work counters. A shared read's elapsed time is reported on the first memory source using it. Discovery completeness remains per source and depends on that source's candidate quota. Capability discovery reports `adaptive_intelligent_context` on graph-enabled builds.

The optional `max_context_tokens` field applies to the serialized memory context and graph evidence links together. It estimates one token per three UTF-8 JSON bytes, independent of any model's tokenizer. Acceptable limits range from 256 to 65,536. A successful result returns `token_budget` with the limit and estimate. If the assembled context exceeds the limit, the operation returns `OVERLOADED` with reason `context_tokens`. Evidence stays intact in successful responses, subject to the existing record and byte limits. The envelope cap applies in addition to the nested recall budget and response byte cap. [Adaptive comparison and verification](../benchmarks/phase16-iteration4-context/README.md)

Memory discovery and authoritative revision hydration share one pinned shard snapshot. Evidence, voice and graph read their own committed views. The graph witness is confirmed before delivery. When recall verifies knowledge or finalized-turn evidence, graph composition also rechecks the recorded partition event position after graph confirmation. A changed graph witness or evidence epoch returns `RESYNC_REQUIRED`. Retry with a fresh request. Voice fences are checked again before delivery. Result, path, memory, context, candidate and deadline limits apply across the request. Approximation and bounded truncation may report `complete: false`.

### Evidence-balanced ranking

Set `"ranking": "evidence_balanced"` to opt into bounded reordering of the
authorized fact groups before the recall record and byte limits select the
response. The rank blends positive exact cosine similarity (40%), relative
lexical score in the eligible pool (25%), a graph link to the exact memory
revision (25%), and separately verified memory provenance (10%). Lexical
ranking uses the existing BM25 or token-overlap path. Missing signals
contribute zero. Ties use the existing lexical-first ordering.

The ranking uses only candidates admitted by the requested discovery sources
and verified by the existing authorization, retention and revision checks.
Conflict precedence and exact fact deduplication stay within each group.
The reply echoes the requested rank. Discovery strategy and ranking can be
chosen independently. An omitted ranking field uses lexical-first ranking and
omits that field in the response. Capability discovery reports
`evidence_balanced_context_ranking` on graph-enabled builds.
[Independent ranking evaluation](../benchmarks/phase16-iteration11-context-relevance/README.md)

[Matched controls and verification](../benchmarks/phase16-iteration3-context/README.md)

### Iteration 5 cache qualification

Candidate sharing remains inside the pinned recall snapshot. Cross-request eligibility would require the tenant, partition, credential, collection, visibility scope, selected sources, normalized filters and embeddings, model identity, effective temporal predicates and all work and response budgets. A current-result cache would also require a known earliest validity, expiry or retention transition, even when the event head stands still. Before a hit could be delivered, live grant checks, source and graph witnesses, any voice fence, and the relevant generation and event boundaries would still apply. A correction, deletion or permission change can invalidate a whole envelope. The paired tail screen records dispatch, reader queue and runtime service without introducing cross-request result reuse. [Independent tail evidence](../benchmarks/phase16-iteration5-context/README.md)
