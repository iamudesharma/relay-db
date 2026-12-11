# RelayDB agent ecosystem

RelayDB agent clients discover their capabilities from the running database. SQLite is the production backend. Native storage remains experimental, and graph operations require the optional `graph` feature while Phase 9 is being qualified.

| Surface | Entry point | Authority |
| --- | --- | --- |
| Local owner CLI | `relaydb init`, `serve`, `doctor`, `backup`, `restore` | OS access to the database directory |
| Agent API | `GET /v1/agent/capabilities`, `POST /v1/agent/tools/{name}` | Current tenant, partition, collection grant and agent scopes |
| CLI and SDKs | `relaydb capabilities`, `relaydb call`, language clients | Agent API credential |
| MCP | `relaydb mcp stdio`, authenticated Streamable HTTP | Agent API credential or externally authenticated subject mapping |
| Studio | Native macOS app or optional browser workspace at `/studio/` | Scoped Agent API credential |
| Studio operator listener | Opt-in numeric loopback address | Separate operator secret for local metrics, credentials and backups |

MCP, Studio and the SDKs use the HTTP service. The HTTP application handlers authenticate each request, select the authorized tool, validate its advertised schema and dispatch through RelayDB's existing tenant and runtime APIs. Applications or gateways set any request quotas. Document and graph writes use existing atomic transactions and idempotency receipts. Backups, migrations, key provisioning and raw SQL remain local owner operations.

The partition is the project boundary. Derive project access from credentials issued in the authorized partition. Give each agent a stable identity when its private memory must survive key rotation. Legacy keys retain their original private namespaces until an owner adopts them into an identity. Share project memories explicitly within that partition. Use separate partitions for projects that need separate authorization.

Start with [CLI](CLI.md), [agent installation](AGENT_INSTALLATION.md), [MCP](MCP.md), [memory](AGENT_MEMORY.md), [SDKs](SDK.md), [Studio](STUDIO.md) and [security](SECURITY.md). See [graph modelling](AGENT_GRAPH.md) for an end-to-end graph example and [the benchmark evidence](benchmarks/agent-ecosystem/README.md) for measured coverage.
