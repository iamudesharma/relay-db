# Phase 9 temporal knowledge graph

Build the CLI with `cargo build --release -p relay-cli --features graph` to enable structured graph commands. A fresh database uses SQLite. To use a dedicated experimental native root, enable the CLI’s `native-storage` or `native-shared-wal` feature as well and explicitly select the backend. Embedded Rust applications can enable `relay-core/native-multimodel`. The Rust WebSocket client's `graph` feature enables typed graph commands.

## Store and retrieve a fact

The following are protocol v1 command bodies. Send them inside the standard authenticated request envelope. This single write creates both endpoints and the relationship. Reusing the key with the same transaction returns its existing receipt.

```json
{
  "op": "graph_transact",
  "collection": "knowledge",
  "idempotency_key": "preference-turn-42",
  "mutations": [
    {"op":"put_node","value":{"node":{"id":"customer","properties":{},"fact":{"valid_from":0,"valid_until":null,"evidence":"account-42","inferred":false}},"labels":["Customer"]}},
    {"op":"put_node","value":{"node":{"id":"brand","properties":{"display_name":"North"},"fact":{"valid_from":0,"valid_until":null,"evidence":"catalog-18","inferred":false}},"labels":["Brand"]}},
    {"op":"put_edge","value":{"edge":{"id":"prefers-north","from":"customer","to":"brand","relationship":"PREFERS","fact":{"valid_from":1000,"valid_until":null,"evidence":"support-ticket-42","inferred":false}},"properties":{},"confidence":null}}
  ]
}
```

```json
{
  "op": "graph_query",
  "collection": "knowledge",
  "query": {
    "valid_at": 1100,
    "operation": {"op":"current_preferences","customer":"customer"}
  }
}
```

The result includes the matching relationship, its source and validity, recording metadata, and query work counters. Set `recorded_at` for a historical snapshot of graph knowledge within the graph’s retained versions. To ingest explicitly structured facts from a finalized voice turn, use `graph_ingest_turn` with its exact session fence, `facts` and an idempotency key. The server derives the evidence reference from that turn. A partial transcript or audio frame does not create graph facts.

The Rust WebSocket client exposes `send_graph_query` and `send_graph_transact` with the `graph` feature. Use the request ID to match a response from `recv` and decode a query response as `relay_client::GraphResult`. Python exposes `await client.graph_query(collection, query)` and `await client.graph_transact(collection, mutations, idempotency_key=key)`. Dart and JavaScript expose `graphQuery` and `graphTransact`. All clients can use the generic command API for `graph_ingest_turn` and `graph_references`. A trusted operator can selectively authorize a shared catalog partition and collection with `relaydb graph-catalog-access`.

[Architecture and research](graph/ARCHITECTURE.md) · [Storage layout](graph/STORAGE_LAYOUT.md) · [Transactions](graph/TRANSACTIONS.md) · [Temporal model](graph/TEMPORAL_MODEL.md) · [Query execution](graph/QUERY_ENGINE.md) · [Entity resolution](graph/ENTITY_RESOLUTION.md) · [Authorization and privacy](graph/SECURITY.md) · [Voice integration](graph/VOICE_INTEGRATION.md) · [Measurements](graph/BENCHMARKS.md) · [Regression and SDK verification](benchmarks/phase9-graph/verification/README.md)

## Measured application behavior

Both backends returned the expected current preferences, correction, product constraints, entity identities and provenance. Across six labeled catalog scenarios, exact vector-only retrieval reached macro Recall@2 of 0.250, direct structured filtering 0.417, graph retrieval 0.917 and graph-filtered vector ranking 1.000. Both graph methods had zero hard-constraint violations and evidence for every returned product. These results concern the labeled six-product corpus. [Methods, timings and limits](graph/BENCHMARKS.md) · [Scores by scenario](benchmarks/phase9-graph/release-quality-scores.jsonl)

On the mixed finalized-turn fixture, p95 for the combined conversation-history and product-context read was 1.12 ms on SQLite and 3.16 ms on native across 96 calls per backend. Both completed the million-node, million-edge graph. The native no-retry bulk run reached bounded admission refusal. In the follow-up, preserving the original idempotency key allowed the load to complete after one retry. Million-node uniform lookup p95 was 1.24 ms on SQLite and 1.18 ms on native. Neither met the proposed 1 ms target at that scale. [Measured scale and voice results](graph/BENCHMARKS.md) · [Raw outcomes and fingerprints](benchmarks/phase9-graph/graph-slot-finished.json)

Current graph queries validate archived revision metadata incrementally. This permits the same current one-hop read at the original 128 KiB query budget after all 16 retained revisions have accumulated. The reference reader refused the warm read on both backends. Both the new release and reopened stores passed the strict-budget probe, and the 4 KiB exhaustion check still refused the request. [Current metadata implementation](../crates/relay-core/src/graph_store/current.rs) · [Same-binary release probes](benchmarks/phase9-graph/release-history-probe.jsonl)

The graph-enabled v2 build also ran the original four-shard, 1,300 requests/s generic CRUD workload for 20 minutes. It wrote 8,319.63 rows/s, reached 5.24 ms read p99 and 71.30 ms write p99, and refused 54 reads and 11 writes. All accepted operations completed, including three writes during drain. Successful writes below 50 ms accounted for 98.465%. Coordinator utilization was 89.71%. Those latency results fall inside the two frozen native control observations on this host. This one additional run also missed the qualification gates. [Reconciled CRUD regression](benchmarks/phase9-graph/native-crud-summary.jsonl) · [Source, binary and command](benchmarks/phase9-graph/native-regression-configuration.json)

On the sustained mixed graph workload, all three profiles recovered the acknowledged events and verified graph state in 32 scopes. Native completed 8,319.89 mutations/s, with 58.72 ms write p99, 3.28 ms read p99, 2,125 read overloads and one write enqueue refusal. The outgoing-adjacency and scalar-property reads both encountered overload. [Matched trials and recovery checks](benchmarks/phase8-6-native/SEMANTIC_CONTROLS.md)
