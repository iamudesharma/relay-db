# Instrumented HTTP transport controls

The four 45-second controls used the final Phase 12 executable and the same workload driver fingerprint. They ran in SQLite fresh, SQLite reused, native reused and native fresh order. One-million-vector qualification, the workspace verification matrix and the held-out memory quality corpus shared the host during some or all of these intervals. Use these samples for attribution and transport feasibility. [Release identity](../../phase12-memory/release-final.json) · [Measured intervals](processes.log)

```sh
sdks/python/.venv/bin/python scripts/phase12/mixed_memory.py \
  sqlite-fresh.jsonl sqlite-fresh.http.jsonl --backend sqlite \
  --relaydb target/phase12-runtime-final/relaydb --rates 180 --seconds 45 --sustained 0
sdks/python/.venv/bin/python scripts/phase12/summarize_mixed_memory.py \
  sqlite-fresh.jsonl sqlite-fresh.http.jsonl sqlite-fresh-summary.json
```

Use `--reuse` for the pooled arms and `--backend native` for native. Requests carry their own authorization even within a reused connection. The raw wire trace links request phases to the original workflow sequence. Timing includes the client thread and pool waiting, TCP connection establishment if required, wire time, server authorization/decode/dispatch, and observed worker queue and service. Reader spans are cumulative inside a single accepted command. Percentiles in adjacent columns are independently ranked.

| Arm | Workload and recovery | Per-request HTTP trace | Reconciliation |
| --- | --- | --- | --- |
| SQLite fresh | [JSONL](sqlite-fresh.jsonl) | [JSONL](sqlite-fresh.http.jsonl) | [JSON](sqlite-fresh-summary.json) |
| SQLite reused | [JSONL](sqlite-reuse.jsonl) | [JSONL](sqlite-reuse.http.jsonl) | [JSON](sqlite-reuse-summary.json) |
| Native fresh | [JSONL](native-fresh.jsonl) | [JSONL](native-fresh.http.jsonl) | [JSON](native-fresh-summary.json) |
| Native reused | [JSONL](native-reuse.jsonl) | [JSONL](native-reuse.http.jsonl) | [JSON](native-reuse-summary.json) |
