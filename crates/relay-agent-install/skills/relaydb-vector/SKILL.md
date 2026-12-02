---
name: relaydb-vector
description: Check whether a RelayDB service can persist supplied embeddings or retrieve neighboring records for an embedding query.
license: MIT
metadata:
  version: "1.0"
---

Inspect the advertised schemas first, for example `relaydb capabilities | jq '.tools[] | select(.name | contains("vector"))'`. An empty selection means the current credential has no advertised vector operation. Report this result rather than substituting a full collection scan.

For a collection holding two-dimensional demonstration embeddings, use `relaydb call relaydb_v1_vector_search --args '{"collection":"examples","embedding":[1.0,0.0],"distance":"cosine","limit":3}'`. Match the collection dimension, distance measure and project scope. Keep the embedding model and source ID with the evidence. On dimension mismatch, correct the input before retrying. Send private text to an embedding provider only with explicit permission.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/AGENT_ECOSYSTEM.md)
