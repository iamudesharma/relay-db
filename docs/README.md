# RelayDB documentation

Start with the [repository quickstart](../README.md#try-it) to build the CLI, initialize SQLite shards, create a tenant and read back a document. To use the same database from another process, [start the server](../README.md#start-the-server) and connect through its authenticated API. The default agent API origin is `http://127.0.0.1:7400`.

## Connect a client

| Task | Where to start |
| --- | --- |
| Connect an application | [SDKs](SDK.md) covers client choices. Use the [wire protocol](PROTOCOL.md) and [transport guide](TRANSPORTS.md) when implementing a client. |
| Connect a coding agent | Follow [installation](AGENT_INSTALLATION.md), then use [CLI discovery](CLI.md) to inspect the tools and schemas available to its credential. See [MCP](MCP.md) for transports and [Agent Skills](AGENT_SKILLS.md) for the installed workflows. |
| Inspect a running database | Use the [CLI reference](CLI.md) for commands and exit codes or [Studio](STUDIO.md) for the operator interface. Local owner commands use OS-owner authority. |
| Consume changes or voice events | Read [streaming and replay](STREAMING.md), [voice sessions](VOICE.md) and the [voice agent guide](VOICE_AGENT.md). Optional browser media transport is covered in [WebRTC](WEBRTC.md). |

## Model and retrieve data

- **Documents.** Use [structured queries](STRUCTURED_QUERIES.md) for selecting records and [transactions](TRANSACTIONS.md) for atomic writes, version checks and idempotent retries.
- **Search.** Begin with [vector search](VECTOR_SEARCH.md) and [full-text ranking](fulltext/BM25.md). The [vector query planner](vector/QUERY_PLANNER.md) and [index consistency guide](vector/CONSISTENCY.md) explain execution choices and index behavior.
- **Graphs.** Start with the [agent graph guide](AGENT_GRAPH.md), then consult [graph queries](graph/QUERY_ENGINE.md), [temporal history](graph/TEMPORAL_MODEL.md) and [graph access controls](graph/SECURITY.md). For retrieval over linked evidence, follow [GraphRAG ingestion](graphrag/INGESTION.md), [retrieval](graphrag/RETRIEVAL.md) and [provenance](graphrag/PROVENANCE.md).
- **Memory.** The [agent memory guide](AGENT_MEMORY.md) covers the client workflow. See [lifecycle](memory/LIFECYCLE.md), [privacy](memory/PRIVACY.md) and [temporal corrections](memory/TEMPORAL_CORRECTIONS.md) for persistent memory behavior.

## Operate and recover

SQLite WAL shards are the production backend. Check [production readiness](PRODUCTION_READINESS.md) for the qualification of the configuration you plan to deploy. The [implementation status](../IMPLEMENTATION_STATUS.md) records feature coverage.

1. Review [distribution](DISTRIBUTION.md) for packaging and [security](SECURITY.md) for tenant credentials and operator authority. Keep credential-issuing command output private.
2. Use the [architecture](ARCHITECTURE.md), [sharding](SHARDING.md) and [storage engine](STORAGE_ENGINE.md) guides to understand tenant placement and physical storage.
3. Follow the [backup and restore example](../README.md#partitions-and-backups) using fresh destination directories. Consult the [correctness contracts](CORRECTNESS_CONTRACTS.md) and [known limitations](KNOWN_LIMITATIONS.md) when planning recovery.

## Evaluate a workload

Start with the [runtime benchmark guide](BENCHMARKS.md). For feature-specific results, use the [graph](graph/BENCHMARKS.md), [vector](vector/BENCHMARKS.md), [full-text](fulltext/BENCHMARKS.md), [GraphRAG](graphrag/BENCHMARKS.md) and [memory](memory/BENCHMARKS.md) reports. Compare the recorded dataset, concurrency and durability settings with your intended workload.

The [experimental native storage guide](NATIVE_STORAGE.md) describes the opt-in kernel. Its [readiness assessment](native/PRODUCTION_READINESS.md), [recovery contracts](native/RECOVERY.md) and [measurements](native/BENCHMARKS.md) apply to that backend.

For example, the recorded Apple Silicon vector comparison used 100,000 uniform 768-dimensional vectors and 64 probes. Recall@10 was 0.2958 for RelayDB disk IVF and 0.2792 for Faiss Float32 IVF with matched row budgets. This measures retrieval quality for that dataset. The [workload and results](benchmarks/phase15-stabilization/vector/README.md) give the configuration and scope.
