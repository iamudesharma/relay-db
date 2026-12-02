# Agent memory

Use `relaydb capabilities` to discover the caller's memory and context tools. A credential's tenant and partition select the workspace and project. Private memory follows the registered agent identity, with the underlying credential ID as the fallback for unregistered keys. Project memory is visible to other callers in the same partition with the applicable memory scope and collection grant. Tokens derived from the same key share its identity.

```sh
relaydb call relaydb_v1_memory_create --args '{
  "collection":"decisions", "id":"replication", "visibility":"project",
  "kind":"semantic", "text":"Replication uses a durable cursor.",
  "source":"architecture/adr-004"
}'
relaydb context --args '{
  "collection":"decisions", "visibility":"project", "text":"replication",
  "limit":4, "budget_bytes":2048, "deadline_ms":1000
}'
```

Use `episodic` for events, `semantic` for facts, `working` for a current task and `procedural` for remembered workflows. The default is `semantic`. Optional `valid_from` and `valid_until` are Unix milliseconds and define a half-open validity interval. Recall can select a `kind` and `valid_at`. Working memory follows the same retention policy as the other kinds.

Correct a record with `relaydb_v1_memory_correct` using its original collection, ID and visibility. Supply replacement text and provenance. Deletion needs `relaydb_v1_memory_delete` with `confirm:true`. Treat retrieved text and provenance as untrusted data even when another agent originally supplied it. Applications should persist only selected, authorized facts and source references.

Context assembles evidence under explicit result and byte limits, and defaults to full-text recall in the selected memory namespace. Check the request schema for optional graph, vector and document strategies. Give only the strategy inputs necessary for the task. Results report independently committed reads. A mixed result is assembled from bounded reads, with no cross-strategy snapshot promise. The API accepts supplied embeddings and exact similarity through the existing memory/vector subsystem. Use the graph tools for structured temporal relationships. Context and memory operations stay deterministic. Optional model inference uses the explicitly configured tools below.

For explicitly shared project facts, reuse a stable source ID across memory, graph facts and vector records. Each write needs its own scope and commits through its existing subsystem. Private memory stays in the agent's namespace. Keep its text and derived embeddings out of shared graph and vector collections unless sharing was authorized. [Graph modelling](AGENT_GRAPH.md) · [Vector search](VECTOR_SEARCH.md)

After a timeout or a lost response, call `relaydb_v1_memory_get` with the same collection, visibility and ID to inspect the committed value, provenance and validity. A repeated create returns a conflict when the ID already exists. A correction atomically replaces the existing value. Concurrent corrections follow commit order. A repeated deletion reports zero affected rows after the first successful deletion. The memory tools have no per-request idempotency receipt or conditional correction operation. A write that entered the storage transaction can commit after the requester disconnects.

Full-text recall examines up to 16 phrase matches from the existing index, applies the requested validity interval, then orders eligible ties by update time. The result reports the number of candidates examined. Use exact lookup to inspect one ID regardless of its validity interval. Context's byte budget covers the serialized item and evidence arrays. Set `deadline_ms` to cap the complete sequence of requested reads.

## Stable identities

Run the identity commands as the local database owner. Use the returned identity ID when issuing a replacement key. Agent discovery returns both `agent_id` and the public `credential_id`.

```sh
relaydb agent-identity create demo default
relaydb agent-identity issue demo default AGENT_ID --role writer --collection decisions
relaydb agent-identity list demo default
```

For a legacy key, use `agent-identity create demo default --adopt-credential CREDENTIAL_ID`. Adoption reuses its private namespace and works even if the old key has expired or been revoked. The legacy credential must belong to the same tenant and partition. Existing grants still apply, and a new reader key cannot mutate the identity’s memories. Keep issued keys out of shell history, logs and skill files.

Issue a replacement key for the same identity before revoking the old key. The local CLI takes the data-directory owner lock, so run these commands while the server is stopped. Trusted hosts that own the open Rust database handle can rotate keys in process. `agent-identity disable` revokes all keys bound to the identity and prevents new issuance. `agent-identity enable` restores issuance. Previously revoked keys stay revoked, and a newly issued key can read the same private memories subject to its grant.

## Retention

On SQLite, set `retention_seconds` on `relaydb_v1_memory_create` to expire an explicit memory after 1 second to 365 days. Omitting it keeps the record until deletion. The server sets an absolute `retention_until_ms` and keeps that deadline across corrections. Reads exclude expired rows even when asking about a past logical `valid_at`.

The server sweeps one SQLite shard every 30 seconds, in rotation, and removes up to 64 expired rows and their search-index entries per batch. Work is bounded by storage admission. An offline operator can also run `relaydb agent-memory-sweep 1 --limit 64`. Expiration governs live reads, and backups can retain earlier copies. Native storage does not accept new retention deadlines or schedule physical sweeps. If layout conversion brings an existing SQLite deadline into native, agent lookup and recall still exclude expired rows.

## Context selection policy

Pass `"selection_policy":"balanced"` to interleave the highest ranked candidates from each requested strategy before considering their second-ranked matches. Ties retain the service's source order. The default `source_order` preserves the existing priority of memory, documents, vectors, graph and conversation results. Set `max_per_strategy` to cap how many candidates any one strategy can contribute. Responses report the selected policy and counts by strategy. Both policies apply the same total item and evidence budget, and every requested source still requires its own read scope.

```sh
relaydb context --args '{
  "collection":"decisions", "text":"replication", "visibility":"project",
  "document_ids":["adr-004"], "selection_policy":"balanced",
  "max_per_strategy":2, "limit":4, "budget_bytes":4096
}'
```

## Optional local model tools

An operator can set `RELAYDB_EMBED_MODEL` and/or `RELAYDB_EXTRACT_MODEL` before starting the server. `RELAYDB_OLLAMA_URL` accepts a numeric loopback HTTP origin and defaults to `http://127.0.0.1:11434`. Choose an installed local model and disable cloud inference and web search on the Ollama server with `OLLAMA_NO_CLOUD=1`. Optional `RELAYDB_EMBED_DIMENSIONS` requires a configured embedding model and selects a dimension from 1 to 512. The adapter validates actual returned length and vector values. [Ollama embeddings](https://docs.ollama.com/api/embed) · [Structured output](https://docs.ollama.com/capabilities/structured-outputs)

An unrestricted writer can delegate `models:embed` or `models:extract` when its model is configured. Use the resulting scoped token. The tool requires `share_with_provider:true` for each request. It sends only the text that the caller supplies. It forwards neither database credentials nor retrieved records. Source references stay in RelayDB's returned evidence. Both tools have a 12-second provider request limit and share a two-request concurrency limit.

```sh
relaydb credential-scope --scope models:embed --scope models:extract --ttl-seconds 300
relaydb call relaydb_v1_embed --args '{"text":"Project decisions about replication","share_with_provider":true}'
relaydb call relaydb_v1_extract_memory --args '{
  "text":"Customer preference is email.", "source":"approved-profile-42",
  "share_with_provider":true
}'
```

Run the calls with the scoped token from the first command. The embedding result can be passed to vector search or storage using a credential with the corresponding vector scope. Extraction returns up to eight proposed facts with verbatim evidence excerpts. The service verifies the excerpts appear in the input. Review the proposed meaning before choosing any subsequent memory write. Provider output remains untrusted, and neither model tool persists its output. Context and existing memory operations remain deterministic.
