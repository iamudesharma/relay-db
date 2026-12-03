---
name: relaydb-migration
description: Check RelayDB storage migration and restore options before a supervised migration of an operator-owned database.
license: MIT
metadata:
  version: "1.0"
---

Run `relaydb capabilities` for the live service and `relaydb migrate --help` for the installed operator binary. Check the source backend and schema version, backup destination and intended target. Rehearse on a disposable copy and verify a restore opens and reproduces expected records before a production change.

SQLite is the production backend. Native layouts require the corresponding experimental build and explicit qualification. On a partial restore, preserve the failed destination for diagnosis. Migration and restore require operator authorization independent of agent permissions.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/STORAGE_ENGINE.md)
