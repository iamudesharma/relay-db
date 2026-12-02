---
name: relaydb-query
description: Look up a RelayDB document or page through a scoped collection to answer a structured question.
license: MIT
metadata:
  version: "1.0"
---

Use `relaydb capabilities` to check the credential's document tools. For a known identity use `relaydb call relaydb_v1_record_get --args '{"collection":"decisions","id":"adr-7"}'`. For listings, call `relaydb_v1_query` with a collection and small limit and pass its continuation as required by the schema. End once the question is answered.

Keep evidence IDs with the answer. Handle an empty result separately from a permission failure, and do not use local administrative SQL to retry denied reads.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/CLI.md)
