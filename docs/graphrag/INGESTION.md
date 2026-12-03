# Knowledge ingestion

A knowledge collection uses the existing authenticated model transaction and one partition. Configure a graph-node search definition once, then begin a monotonically numbered source version with a caller-chosen job ID. The caller supplies UTF-8 source text, optionally with separately computed Float32 embeddings, exact identifiers, canonical entity identifiers, typed relationship assertions, structured record properties and a derived summary. A file parser, remote caller or local model can prepare these inputs outside RelayDB. The kernel interprets none of the source text as instructions. [Rust request types](../../crates/relay-core/src/graphrag/mod.rs)

| Operation | Effect |
| --- | --- |
| `configure` | Installs a compatible existing search definition or returns its current source watermark. |
| `begin` | Reserves the source version and job identity. It binds the draft to the configured embedding space. |
| `stage` | Writes a numbered source chunk and advances the draft with a compare-and-swap. An identical replay returns the acknowledged state. A different payload for an existing part returns an idempotency conflict. |
| `publish` | Checks that every expected part is present, validates facts and embedding identity, and publishes the source with its graph and vectors in one shard transaction. |
| `status` | Returns the published version, pending part numbers and a bounded history of superseded, deleted and cancelled versions. |
| `cancel` | Removes a pending job's submitted parts and keeps the currently published version. |
| `delete` | Checks the expected published version and deletes its searchable graph facts, vectors and source parts in one transaction. Cancel a pending job before deleting its source. |

Use numbered chunks from zero and keep the job ID across retries. Source identity is application-defined, scoped to the tenant, partition and collection. A new version is required after cancellation. Job IDs cannot be reused for that source. Poll status after an interrupted request to determine which parts committed. Compare-and-swap protects overlapping writers. A stale stage can fail with a version conflict and be retried with its original job and payload. A pending replacement keeps its predecessor visible until successful publication. The `relaydb.kr.v1.` idempotency key prefix belongs to managed knowledge transactions. Public document and model writes reject the prefix, including in builds with GraphRAG disabled. [Durable workflow](../../crates/relay-core/src/graphrag/ingest.rs)

This first implementation allows six source chunks, each up to 4,096 UTF-8 bytes and up to 28 KiB of encoded text and structured data. It permits at most 12 owned graph and vector mutations per published version. An entire publication, including deletion of previous records and creation of missing anchors, must fit the existing 32-mutation and 128 KiB shard transaction budgets. A publication that exceeds a bound fails before becoming visible. The `split_text` helper gives deterministic UTF-8 byte boundaries. Up to 12 structured properties totaling 4 KiB can be indexed with each chunk. The property names used for source identity and evidence are reserved. Document imports that exceed these limits can use separate source records where the application can tolerate independently published sections. Arbitrary-size atomic publication needs a different publication strategy.

## Authenticated workflow

These are `request` bodies of the authenticated `graph_rag` command on a collection.

```jsonl
{"op":"configure","definition":{"source":"nodes","model":"catalog-embedding","model_version":"v1","dimensions":384}}
{"op":"begin","source_id":"manual-702","version":1,"job_id":"manual-702-r1","parts":1,"title":"Console service manual","locator":"catalog/manual-702"}
{"op":"stage","source_id":"manual-702","job_id":"manual-702-r1","part":0,"data":{"text":"Model 702 accepts the 84.A console adapter.","identifiers":["84.A"],"properties":{"category":"adapters","retired":false},"entities":["model-702","adapter-84.A"],"relationships":[{"from":"model-702","to":"adapter-84.A","relationship":"COMPATIBLE","valid_from":0,"classification":"explicit"}]}}
{"op":"publish","source_id":"manual-702","job_id":"manual-702-r1"}
```

Optional application providers implement `KnowledgeProvider` to supply embeddings, proposed entities and relationships, and summaries. A job declares its extraction provider revision. `prepare_knowledge_chunk` checks the caller and provider before invoking it, retains the caller's exact source bytes and labels all provider-produced relationships inferred. It validates returned data again before staging. The application can also call local or remote providers independently and submit prepared data through the deterministic staging API. Inference timing and cost belong to that optional application stage. The indexed embedding space and all supplied vector values are validated at stage and publish time. [Provider interface](../../crates/relay-core/src/graphrag/mod.rs) · [Microsoft GraphRAG workflow inspiration](https://microsoft.github.io/graphrag/index/architecture/)
