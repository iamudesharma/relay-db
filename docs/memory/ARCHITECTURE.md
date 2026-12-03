# Persistent memory architecture

Persistent memory extends RelayDB's authenticated tenant API with durable, versioned facts, preferences and application memories. The default SQLite configuration supports the lifecycle, structured filters, BM25, exact vector scoring and finalized conversation references. Experimental native storage uses the same records and shard-local transaction semantics. GraphRAG source verification requires the multimodel build.

A record belongs to a logical collection inside one tenant partition. Private scope uses the existing registered agent identity, or the credential identity for an unregistered key. Rotating a registered agent's credential preserves its private records. Shared scope is explicit and applies to the authenticated collection within the same tenant partition. The authenticated session assigns the owner.

Each record has a stable caller-chosen ID, a category, a conflict key, optional subject and related entity IDs, typed scalar properties and a source reference. Source extraction, entity normalization, and embedding generation belong to the caller. Retrieval can return model, version and dimensions for reproducibility.

## Categories and lifetimes

The category is an application-defined name. All categories use the same partition, collection and identity rules. An omitted retention deadline retains a record until explicit deletion. A half-open valid-time interval controls when a record applies. It can expire before its retention deadline so historical reads can still resolve it.

| Category | Lifetime and provenance |
| --- | --- |
| Working | An application can attach an explicit retention deadline to temporary session or task state. Private scope limits it to its authenticated agent. |
| Episodic | A finalized conversation turn or application event supplies provenance. Fenced conversation joins require voice authority. The event record and the memory have separate lifetimes. |
| Semantic | A fact can retain an application reference or a verified knowledge version. The current read checks the supplied knowledge version against its source. |
| Procedural | A durable decision lasts until retention expiry or deletion. Corrections and supersession keep a bounded history under the existing visibility scope. |
| Temporal | Valid and recorded times support historical queries within retained revisions. Retention controls whether the old fact remains available. |
| Relational | Related entities retain stable identifiers. Applications resolve and traverse them using the authorized graph API. |
| User preferences | Positive, negative and neutral facts share explicit subjects and conflict keys. A caller can set a valid-time end for a temporary constraint. |
| Shared project knowledge | The writer explicitly selects `shared`. Authorized readers of that collection in the same partition can inspect it across sessions. Retention applies to the shared record. |

Protected collection names isolate records, ID mappings and idempotency receipts from ordinary document access. A randomly generated ordering key doubles as the list cursor. The receipt, record and initial ID mapping commit together. Revisions use the existing compare-and-swap transaction. An authenticated history query supplies the version and correction trail while the ordinary change feed covers public mutations.

See [lifecycle](LIFECYCLE.md), [temporal corrections](TEMPORAL_CORRECTIONS.md), [consolidation](CONSOLIDATION.md), [context assembly](CONTEXT_ASSEMBLY.md), [privacy](PRIVACY.md), [agent memory](AGENT_MEMORY.md) and [voice integration](VOICE.md). [Core request and result types](../../crates/relay-core/src/persistent_memory/mod.rs)
