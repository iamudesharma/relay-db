---
name: relaydb-performance
description: Measure bounded RelayDB retrieval and compare agent transport overhead with a recorded storage baseline.
license: MIT
metadata:
  version: "1.0"
---

Inspect the advertised catalogue with `relaydb capabilities`. Time the same authorized read with identical inputs for each transport; for a sanity check use `relaydb call relaydb_v1_info --args '{}'`. Record backend, build flags, dataset, concurrency, warmup, failures and sample count. Distinguish process startup from request latency.

For voice workloads keep audio on the direct path. A rate limit or timeout counts as an outcome, not a fast sample. Use a disposable dataset and avoid logging sensitive inputs or tokens.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/PHASE8_5.md)
