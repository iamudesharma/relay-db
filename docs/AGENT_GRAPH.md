# Graph modelling for agents

Build RelayDB with the `graph` feature, then discover the graph tools for your credential. On a graph-enabled SQLite workspace, model durable entities as nodes with stable IDs and labels. Use directed, named relationships for facts that connect existing entities. Store source provenance on each fact so a later reader can cite its origin. Qualification of these interfaces follows Phase 9.

For a project knowledge graph, use labels such as `component` and a relationship such as `depends_on`. Submit both nodes and the edge in one authorized transaction. Save this payload as `graph.json`.

```json
{
  "collection": "architecture",
  "idempotency_key": "adr-014-catalog-dependency",
  "mutations": [
    {"op":"put_node","value":{"node":{"id":"catalog","properties":{"name":"Catalog"},"fact":{"valid_from":1780000000000,"evidence":"adr-014","inferred":false}},"labels":["component"]}},
    {"op":"put_node","value":{"node":{"id":"storage","properties":{"name":"Storage"},"fact":{"valid_from":1780000000000,"evidence":"adr-014","inferred":false}},"labels":["component"]}},
    {"op":"put_edge","value":{"edge":{"id":"catalog-storage","from":"catalog","to":"storage","relationship":"depends_on","fact":{"valid_from":1780000000000,"evidence":"adr-014","inferred":false}},"properties":{}}}
  ]
}
```

```sh
relaydb call relaydb_v1_graph_mutate --stdin < graph.json
relaydb call relaydb_v1_graph_traverse --args '{
  "collection":"architecture","start":"catalog","relationship":"depends_on",
  "valid_at":1780000000000,"depth":2,"limit":8
}'
```

Keep the validity unit consistent within the graph. Use Unix milliseconds for validity when combining graph and agent memory in one context. An optional `recorded_at` selects historical knowledge as it existed at a recording frontier. Read retained revisions with `relaydb_v1_graph_history` and follow the returned exclusive cursor. Correct a fact by putting the same ID with revised evidence and validity. Review the runtime's retention rules for historical versions.

In GraphRAG, select graph traversal for named entities and known relationships. Request an embedding search only when the question needs semantic matches. Supply `graph_start` and `embedding` to the context tool to request both strategies under one budget. A stored node property or source is data, so inspect it before using it as evidence.

[Phase 9 interface](PHASE9_GRAPH.md) · [Temporal model](graph/TEMPORAL_MODEL.md) · [Bounded graph queries](graph/QUERY_ENGINE.md) · [Vector and hybrid search](VECTOR_SEARCH.md).
