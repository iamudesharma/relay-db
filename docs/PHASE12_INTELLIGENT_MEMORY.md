# Phase 12 · Intelligent persistent memory

RelayDB stores versioned memories in the existing partition transaction engine. The default SQLite build supports the deterministic lifecycle. Builds with experimental native storage expose the same lifecycle. Multimodel builds can also verify GraphRAG sources. [Memory architecture](memory/ARCHITECTURE.md)

## Remember and recall

Use one tenant or agent connection, a collection name, and an explicit visibility scope. `private` is bound to the authenticated agent identity. `shared` stays inside the authenticated partition and collection. Use a registered agent identity for continuity across key rotation.

```python
entry = {
    "category": "procedural", "subject": "release", "key": "rollout-policy",
    "text": "Exclude the obsolete rollout flag.", "polarity": "negative",
    "properties": {"production": True},
    "source": {"kind": "user", "reference": "ADR-42"},
}
saved = await client.persistent_memory("decisions", {
    "op": "remember", "id": "adr-42", "mutation_id": "adr-42-accepted", "input": entry,
})
context = await client.persistent_memory("decisions", {
    "op": "recall", "query": {"subject": "release", "properties": {"production": True},
                              "text": "rollout flag", "limit": 4, "max_bytes": 4096},
})
```

Use `inspect` to resolve a current record, `history` to see retained revisions, and `correct` or `supersede` with the observed version and a new mutation ID. `forget` removes the current fact and its retained revisions. `list` and `purge_expired` use bounded continuation. Temporal queries accept both `valid_at_ms` and `known_at_ms`. Explicit negative facts, author-stated corrections and independent contradictory claims retain their own provenance. [Lifecycle](memory/LIFECYCLE.md) · [Temporal corrections](memory/TEMPORAL_CORRECTIONS.md) · [Consolidation](memory/CONSOLIDATION.md)

Recall filters authorized facts by subject, category, validity and typed scalar properties before lexical or semantic scoring. BM25 uses the existing positional engine for bounded eligible candidates. Exact vector scoring requires the same embedding model, version and dimensions. A query can join existing voice context with a live fence. Applications can prepare candidate claims and embeddings outside the transaction and submit deterministic writes. Memory never needs an inference service for ordinary operations. [Context assembly](memory/CONTEXT_ASSEMBLY.md) · [Voice integration](memory/VOICE.md)

Delegated agents discover separate `persistent-memory:read` and `persistent-memory:write` grants. Conversation and knowledge evidence require their own read grants. The Rust, Python, JavaScript and Dart clients use the same authenticated wire operation. The CLI, MCP and Studio use the existing scoped tool interface. [Agent memory](memory/AGENT_MEMORY.md) · [Privacy and deletion](memory/PRIVACY.md)

The initial runtime bounds recall to 64 scanned records and a maximum of 32 returned context records. Each memory retains up to four historical revisions. Context and pagination expose incomplete results when limits apply. Automatic semantic merges, corpus-scale recall and recurring physical expiry sweeps remain separate work. [Quality and workload evidence](memory/BENCHMARKS.md)

Context assembly suppresses exact repeated facts that share the same source. Stored IDs, history, opposing claims and independent provenance remain inspectable. Each independently stored ID has its own correction and deletion lifecycle. [Consolidation policy](memory/CONSOLIDATION.md)

The final release recovered acknowledged memory revisions on SQLite and experimental native storage after a forced process exit. The existing Rust, Python, JavaScript, Dart, CLI and MCP paths passed live interoperability checks. The native macOS Studio rendered current evidence and both historical revisions. The installed skill probe exercised its documented scoped tool. Formatting, strict Clippy, 181 default workspace tests, 331 all-feature workspace tests, 23 standalone research tests and locked release builds passed. [Verification and reproduction](benchmarks/phase12-memory/README.md)

In the matched final three-minute runs at 60 workflows/s, SQLite completed 10,797 of 10,800 arrivals and native completed 10,796. Both passed the workload gate with zero scheduling misses and bounded admission refusals. Native peak sampled RSS was 33.41 MiB and SQLite peak sampled RSS was 25.89 MiB. Both reopened with the expected acknowledged revisions, turns and events. Long-duration memory and higher-throughput qualification remain open. [Workload and memory quality](memory/BENCHMARKS.md)
