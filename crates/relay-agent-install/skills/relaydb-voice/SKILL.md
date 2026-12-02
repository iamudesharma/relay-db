---
name: relaydb-voice
description: Fetch authorized customer preferences and compact context for a latency-sensitive voice session backed by RelayDB.
license: MIT
metadata:
  version: "1.0"
---

Check available context or recall schemas with `relaydb capabilities`. For example, use `relaydb call relaydb_v1_context --args '{"collection":"preferences","text":"language","limit":2,"budget_bytes":1024}'` to inspect the control-plane response. Bind the credential to the session's project and customer access boundary.

In the live call use the direct SDK or streaming voice path for audio. Bound retrieval to the remaining turn deadline. If retrieval times out, continue without an inferred preference. Store only an explicitly authorized correction with source provenance.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/VOICE.md)
