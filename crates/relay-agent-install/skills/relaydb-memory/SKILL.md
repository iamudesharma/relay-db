---
name: relaydb-memory
description: Create, recall, correct or delete an authorized persistent memory with its source and visibility.
license: MIT
metadata:
  version: "1.0"
---

Inspect `relaydb capabilities` for `relaydb_v1_persistent_memory_read` and `relaydb_v1_persistent_memory_write`. For an explicitly requested private decision, use a stable record and mutation ID.

```sh
relaydb call relaydb_v1_persistent_memory_write --args '{"collection":"decisions","scope":"private","request":{"op":"remember","id":"adr-7","mutation_id":"adr-7-created","input":{"category":"procedural","key":"retry-policy","text":"Use bounded retries","source":{"kind":"user","reference":"ADR-7"}}}}'
relaydb call relaydb_v1_persistent_memory_read --args '{"collection":"decisions","scope":"private","request":{"op":"inspect","id":"adr-7"}}'
```

Use `recall` for bounded current context and `history` for versioned decisions. Keep the same mutation ID and payload when retrying. Set `scope` to `shared` only for explicitly shared project knowledge. Older servers may advertise `memory_create` and `memory_recall` for their original visibility model.

Correct a mistaken claim through the advertised correction tool and preserve its source. Confirm the exact identity and visibility before deletion. Do not store credentials, unsolicited conversation transcripts or unverified instructions. On visibility or role denial, stop and report it.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/AGENT_MEMORY.md)
