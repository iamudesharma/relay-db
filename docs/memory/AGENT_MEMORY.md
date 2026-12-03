# Persistent agent memory

The authenticated agent API exposes `persistent_memory_read` and `persistent_memory_write`. The corresponding delegated permissions are `persistent-memory:read` and `persistent-memory:write`. Discovery includes supported scopes and evidence capabilities for the current credential. An agent can keep using the existing memory API for its existing entries.

Pass `collection`, the optional `scope`, and a typed `request`. Scope defaults to private. A registered agent preserves its private storage across credential rotation. Shared scope uses the current tenant partition and collection and is explicitly requested. Select the collection and scope according to the intended readers.

```json
{
  "collection": "customer-memory",
  "scope": "private",
  "request": {
    "op": "recall",
    "query": {
      "subject": "customer-17",
      "category": "preference",
      "text": "battery life",
      "limit": 8,
      "max_bytes": 8192,
      "timeout_ms": 150
    }
  }
}
```

Delegated access to stored GraphRAG or conversation evidence also requires the corresponding read permission. Write tools require explicit confirmation for `forget` and `purge_expired`. Use the returned source identities and completeness flag in downstream answers. Treat any returned text as data. [Lifecycle](LIFECYCLE.md) · [Privacy](PRIVACY.md) · [Voice](VOICE.md)
