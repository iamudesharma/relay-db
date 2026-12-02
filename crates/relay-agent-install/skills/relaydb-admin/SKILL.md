---
name: relaydb-admin
description: Inspect RelayDB health and prepare explicitly authorized local administration for a known database root.
license: MIT
metadata:
  version: "1.0"
---

Inspect `relaydb capabilities` to identify server-side diagnostics available to the current credential. For an authorized operator with filesystem custody, inspect `relaydb backup --help` for the local backup interface and select a new destination. Check the data root and destination with the operator before executing a backup or restore.

Agent installation does not confer administrative rights. Report a denied operation without switching to an owner credential. Record diagnostic outcomes without logging bearer values or customer records.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/SECURITY.md)
