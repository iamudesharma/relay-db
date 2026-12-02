# Evidence-backed context assembly

The `context` operation accepts a typed retrieval mode and budgets. Identifier, lexical, exact or approximate vector, and hybrid modes use the current scoped search planner. Structured mode uses graph label or typed property lookup. Graph mode accepts explicit canonical entities and expands their incoming and outgoing neighbors to depths one through three. The optional expansion field combines a targeted graph branch with ranking. Indexed graph eligibility can be included in search modes. With a requested hard predicate, supporting paths stay within the admitted source chunks. [Planner and context assembly](../../crates/relay-core/src/graphrag/context.rs)

A citation contains the verified source ID and version, locator, chunk ID and ordinal, exact retained quotation, validity, relevant extractor and embedding identities, and ranking metadata when applicable. Supplied structured fields are carried in the citation's record. Derived summaries are separate optional fields. Graph paths contain the existing graph record versions and recorded timestamps. Every returned path edge must belong to the currently published source that supplies its citation. Quoted evidence is deduplicated by chunk ID. Parallel claims are retained even if their endpoints match. Empty evidence is a valid result for an unsupported query.

The source watermark is read before ranking and checked again after typed graph expansion and evidence lookup. A source mutation between those operations returns `RESYNC_REQUIRED`. Evidence is valid for the checked collection snapshot at the end of the request. A voice fence applies to the whole operation and cancels when the session generation or turn epoch changes. The same rules govern an optional embedded `KnowledgeReranker`, which may return a permutation of authorized evidence IDs. Its output is budgeted again and retains the original facts and score metadata. [Local search design inspiration](https://microsoft.github.io/graphrag/query/local_search/)

Treat `RESYNC_REQUIRED` as an unsuccessful read. Discard the prior attempt and retry the complete context request within the caller's deadline and retry budget. A retry with a voice join still requires a live fence. If that fence has become stale, use the existing voice session recovery before requesting context with a new fence. Rebuilding a derived index alone does not advance the source watermark. [Phase 15.3 interleaving tests](../benchmarks/phase15-3-stabilization/graphrag/README.md)

On the existing private permit diagnostic path, an opted-in trace now reports the observed source watermark at assembly start and at the final consistency check. Early ranked-search resynchronization is a separate event. Source publication and deletion record their acknowledged versions. These observations use the same request-relative clock as the permit trace and exclude tenant names, source identifiers, and document text. No extra storage reads are added to gather the diagnostics.

An optional `conversation` selector joins the existing voice context under the live fence. Set `budget_bytes` and optionally supply the voice-specific query embedding to retrieve durable semantic memories. The same model request can include prior turns, memories, graph paths and source quotations. Voice records consume the common response budget. The voice sub-result includes its own recording version and fence. Collection-scoped callers must also have access to the voice scope. [Existing voice context](../../crates/relay-core/src/voice_runtime.rs)

Two database-wide GraphRAG contexts can be active at a time. Each issues ordinary search and graph work through existing permits. Each expansion uses at most four roots, 32 bounded adjacency calls and 64 paths at the requested depth of one through three. A context includes at most 32 quotations, 128 KiB of encoded JSON and a two-second database deadline. The token estimate charges one token per serialized byte. This conservative estimate includes metadata and quotes for byte-based tokenizers. Hosts can apply their selected tokenizer as a second presentation check. The response labels partial coverage when a ranking window, verification step or record, graph or context budget limits coverage. Optional provider calls have a separate application deadline and one shared provider activity permit. [Limits and cancellation](../../crates/relay-core/src/graphrag/mod.rs)

```json
{
  "op": "context",
  "query": {
    "valid_at": 10,
    "retrieval": {"mode": "identifier", "id": "84.A"},
    "expansion": {"entities": ["model-702"], "depth": 2},
    "limits": {"max_records": 8, "max_bytes": 16384, "max_tokens": 8192, "timeout_ms": 250}
  }
}
```
