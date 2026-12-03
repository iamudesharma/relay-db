# Query and tool surfaces

The graph feature exposes `Tenant::graphrag` and a typed `graph_rag` command through the existing shared protocol. Python uses `graphrag`, JavaScript and Dart use `graphRag`, and the Rust WebSocket client uses `send_graphrag`. A caller may use the same collection's `search` command to inspect, rebuild, verify or release its derived text and vector catalog. Search definition and active model identity are returned under scoped index status. [Rust types](../../crates/relay-core/src/graphrag/mod.rs) · [Phase 10.1 planner](../vector/QUERY_PLANNER.md)

| Context `retrieval.mode` | Work |
| --- | --- |
| `identifier` | Look up an exact, case-sensitive identifier. |
| `structured` | Use an indexed node label or typed property predicate over source parts. |
| `lexical` | Evaluate BM25, exact identifiers, terms, phrases or bounded prefixes. |
| `vector` | Rank matching vector records by the requested exact, automatic or HNSW mode. |
| `graph` | Expand authorized canonical entity anchors. |
| `hybrid` | Fuse bounded lexical and vector ranks, with optional supporting graph expansion. |

A `context` query can add an eligibility predicate supported by the underlying search plan. Results carry the executed plan, watermark, ranking and incompleteness information, plus source and chunk identities. A voice-fenced query can join existing session history and semantic memory with `conversation`. A delegated agent must hold both `graphrag:read` and `voice:read`, with a partition credential that grants access to the target collection and the voice scope. The `graphrag.conversation` capability indicates whether the active grant permits the join. Ordinary GraphRAG queries need no session. [Context examples and limits](CONTEXT_ASSEMBLY.md)

The agent API advertises scoped `graphrag_read`, `graphrag_write`, `retrieval_read` and `retrieval_maintain` tools with the `relaydb_v1_` prefix. They use `collection` and `request` as their arguments. Each scope is delegated independently. `retrieval_read` and `graphrag_read` expose capability flags, and source/index status supplies each authorized collection's model and version. MCP provides the authorized schemas through its existing resources and exposes the ingestion recipe to credentials that can stage and verify a source. Studio uses the current credential's generic tool catalogue and existing write confirmation surface. [SDKs](../SDK.md) · [Studio](../STUDIO.md) · [MCP](../MCP.md)
