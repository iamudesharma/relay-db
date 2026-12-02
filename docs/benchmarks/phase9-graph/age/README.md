# Apache AGE read reference

This comparison reuses the six-product graph and the explicit-only preference policy from RelayDB’s release quality fixture. It checks the three current relationship IDs, source and target IDs, relation types, evidence, validity and inference flags at valid time 20. The SKU and ambiguous brand probes check projected entity IDs. Every measured preference read follows one warm-up in a single read-role session. The SQL driver records each returned row, PostgreSQL client timing and a nearest-rank p95.

The AGE fixture uses its own disposable private graph, a mode-0700 Unix socket directory, disabled TCP and a role with SELECT grants. The runner selects its own temporary PostgreSQL root and removes it after shutdown. AGE stores the example SKU as a product property. RelayDB maintains an alias binding and evidence. The preference comparison covers a catalog without reviewed entity merges. AGE runs over a local Unix socket, while the RelayDB fixture enters through its authenticated embedded runtime. The AGE result contains application fact fields and references. RelayDB also returns scoped storage-version metadata. The measurements cover these read paths on this fixed fixture. The graph backend, authentication, durable ingestion, edit histories, vector ranking and operational qualification have separate contracts.

Run with a local PostgreSQL installation, a matching AGE extension and a completed `release-quality.jsonl` containing both RelayDB backend cases. The AGE runner loads the installed extension and checks parity with the release fixture before recording its comparison. Supply a new output path on each invocation.

```sh
python3 docs/benchmarks/phase9-graph/age/run.py \
  docs/benchmarks/phase9-graph/release-quality.jsonl /tmp/relay-age-read-comparison.jsonl
```

[Fixture SQL](setup.sql) · [Parameterized queries](reads.sql) · [Driver](run.py) · [AGE session setup](https://age.apache.org/age-manual/master/intro/setup.html) · [AGE prepared statements](https://age.apache.org/age-manual/master/advanced/prepared_statements.html)

The first attempt ended during private cluster initialization when the sandbox denied `shmget`. The isolated run with shared-memory access completed all 128 measured current reads and both identity checks on PostgreSQL 17.11 and AGE 1.7.0. [Initial attempt](result.jsonl) · [Completed run](private-postgres.jsonl)
