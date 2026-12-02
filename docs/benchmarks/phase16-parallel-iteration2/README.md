# Parallel development iteration 2

SQLite WAL/FULL remains the production default. Native storage and durable jobs
remain experimental. IVF and persistent-memory Linear Int8 remain opt-in.
This report covers local Apple Silicon diagnostics and verification. The
release source, binary hashes, package checks and separate verified source
overlay identify exactly what was exercised. [Verification ledger](verification/README.md)

| Workstream | Implemented scope | Follow-up gate |
| --- | --- | --- |
| A · Stabilization | Live disk-headroom admission, durable receipt replay at the floor and recovery of interrupted tenant purge with memory artifacts. The E5 repeat profiles the unchanged deadlines. | Qualify filesystem exhaustion and emergency headroom on deployment layouts, validate short-budget recall and representative concurrent maintenance. [Stabilization evidence](stabilization/) |
| B · Query engine | Declared single-field access, residual evaluation, stable ordered pagination, bounded full aggregates, shared ordered hydration and portable Int8 scoring. The GloVe control uses the original 100 dimensions. | Broader index coverage, selectivity estimates, grouped execution and representative million-vector recall and latency. [Query tests and measurements](../phase16-query-engine/) · [Vector geometry](vector-geometry/) |
| C · Graph and memory | Authenticated one-hop composition across bounded graph and memory snapshots, exact revisions, authorized evidence, same-source aliases and explicit graph resync. | Broader relevance and sustained concurrent qualification. [HTTP evidence](graph-memory/) |
| D · Durable runtime | Gated Rust and CLI job lifecycle, fenced leases, process-restart recovery, bounded safe handlers and scoped capabilities. | Terminal retention, sustained foreground isolation and the first replay-backed document subscription. [Job tests and measurements](../phase16-durable-jobs/) |

## Focused results

- Both opt-in 100,000-record E5 arms cleared 0.95 Recall@10 at 250 ms. SQLite reached 0.9896 at 218.90 ms p95 and Native reached 0.9688 at 188.78 ms p95. All 12 first-after-reopen controls returned the exact top ten with the OS cache retained. Checksums were the largest measured scan stage. At 1,000 ms SQLite p95 rose from 206.45 to 213.47 ms and Native p95 dropped from 204.94 to 187.04 ms. [Raw recall, stage timings and host samples](stabilization/README.md#100000-record-e5-results)
- Indexed full aggregates on the 1,024-document fixture examined 8 candidates instead of 1,024 and returned the same values. Over 150 warm samples per arm, p95 fell from 1.467 to 0.244 ms on SQLite and from 3.355 to 0.103 ms on Native. Decoded document bytes fell from 859,050 to at most 6,713 per request. [Matched plan timings](../phase16-query-engine/measure/summary.json)
- True-width million-vector GloVe held 0.975 Recall@10 at 64 IVF probes on both engines. Native p95 fell from 471.77 ms in the archived padded run to 147.76 ms. SQLite measured 166.92 ms. Candidate rows remained at 273,513 p95 and logical candidate bytes fell from 116.65 to 38.30 MB p95. No tested setting reached both 0.95 recall and sub-100 ms p95. [Matched vector controls](vector-geometry/README.md#results)
- Graph-to-memory composition reduced two authenticated HTTP requests to one and preserved the exact ordered facts and evidence across 40 matched pairs per backend. SQLite p95 changed from 5.44 to 4.45 ms and Native p95 from 8.18 to 3.77 ms. SQLite p99 rose from 8.46 to 9.87 ms in this small sample. The compact JSON response p95 fell from 3,969 to 3,219 bytes on both engines. [Authenticated control and SDK results](graph-memory/README.md)
- Both embedded durable-job runs completed 256 jobs. SQLite p95 enqueue, claim and completion latencies were 0.52, 0.66 and 0.48 ms. Native measured 7.41, 6.83 and 7.69 ms. SQLite foreground GET p95 changed from 0.183 to 0.194 ms during jobs and Native from 0.070 to 0.090 ms. The separate process-kill fixture verified restart, expired-lease recovery and stale-token rejection. [Job capture and limits](../phase16-durable-jobs/README.md)
- Verification passed 226 default workspace, 407 all-feature, 119 expanded Native-only and 23 standalone research tests. The prior Native-only nine-group scope passed 114, compared with 105. Formatting, strict Clippy, locked releases, Native-only symbols and packages, legacy migration, SDKs, CLI, MCP, installed skill and macOS Studio checks passed. [Verification commands and captures](verification/README.md)

The host runs unrelated workloads and has no authorized dedicated benchmark
target in the local configuration inventory. The dedicated 20-minute and
two-hour gates, strict Native acceptance, dedicated Linux and physical
power-loss qualification remain open. Hosted Windows, signed provenance,
public-CA MCP and explicit promotion and publication decisions retain their
independent requirements. [Host inventory](verification/host-availability.json) ·
[SQLite release gates](../../PRODUCTION_READINESS.md) ·
[Native gates](../../native/PRODUCTION_READINESS.md)
