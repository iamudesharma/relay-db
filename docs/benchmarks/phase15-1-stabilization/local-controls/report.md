# Phase 15.1 shared-host workload controls

Two generator-only windows and six authenticated HTTP windows ran serially on the same Apple Silicon development host. Every arm used scheduled arrivals at 60/s and a 66.67 ms lateness threshold. The HTTP arms used a 20-second warmup, fresh roots, four shards, four tenants, 80 source records per tenant and the same 16-connection pool and 64-workflow cap. The executable hashes, exact commands, elapsed windows and reconciliation results are recorded for all eight arms. The host sampler observed zero compiler processes in each measured window. [Process ledger](processes.jsonl) · [Fingerprints and reproduction](../README.md)

| Generator control | In-window completions | Scheduling misses | Lateness p99 / max |
| --- | ---: | ---: | ---: |
| [Inline capture](generator-inline/summary.json) | 3,600 / 3,600 | 0 | 2.97 / 20.37 ms |
| [Queued capture](generator-queued/summary.json) | 3,600 / 3,600 | 0 | 3.57 / 36.89 ms |

| HTTP window in execution order | In-window completions | Scheduling misses | Admission refusals | Context p50 / p95 / p99 (ms) | Peak server RSS / footprint (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Phase 12 SQLite](phase12-sqlite/summary.json) | 10,800 / 10,800 | 0 | 0 | 6.37 / 8.64 / 9.72 | 26.80 / 18.67 |
| [Phase 12 Native](phase12-native/summary.json) | 10,800 / 10,800 | 0 | 0 | 6.00 / 8.32 / 10.92 | 32.67 / 26.34 |
| [Phase 15 Native](phase15-native/summary.json) | 10,800 / 10,800 | 0 | 0 | 6.13 / 8.53 / 11.48 | 34.16 / 28.84 |
| [Phase 15 SQLite](phase15-sqlite/summary.json) | 10,800 / 10,800 | 0 | 0 | 6.84 / 8.75 / 12.59 | 27.92 / 21.27 |
| [Phase 15.1 SQLite](candidate-sqlite/summary.json) | 10,799 / 10,800 | 0 | 1 | 6.46 / 8.91 / 12.02 | 26.58 / 20.25 |
| [Phase 15.1 Native](candidate-native/summary.json) | 10,800 / 10,800 | 0 | 0 | 5.70 / 7.96 / 11.33 | 31.91 / 27.78 |

All HTTP windows met the local bounded-refusal gate. Across the six windows, there were 64,799 in-window completions for 64,800 offered workflows, zero drain completions, zero driver-queue or reader-queue refusals, and zero expiries, ambiguous writes or transport errors. Each window verified all 1,200 acknowledged documents and matched its own 2,376 retained events before and after reopen. Peak outstanding workflows ranged from one to four. [Window ledger](processes.jsonl)

The single SQLite refusal was an ANN query at 153.117 seconds, sequence 10,387. The request reached authenticated dispatch over a reused connection and returned HTTP 503 in 0.083 ms of server dispatch without entering a reader or writer. The retrieval permit refusal counter increased by one. The arrival was dispatched 18.45 ms after its scheduled time, within the fixed contract. The historical 118, three and 15 scheduling misses occurred before either backend received the corresponding requests, with no driver-capacity refusals in those captures. Running the same frozen executables with isolated telemetry and no sampled compiler activity did not reproduce those gaps. The old traces leave the cause of the late wakeups unresolved. [Refused request](candidate-sqlite/http.jsonl) · [Historical gaps](../diagnostic/historical-gaps.json)

Both candidates emitted server arrival timestamps on all 13,392 measured HTTP calls per backend. Generator lateness p99 was 4.87 ms on SQLite and 4.30 ms on Native. SQLite client connection-pool wait p95 was 0.012 ms, reader queue p95 was 0.190 ms, writer queue p95 was 0.051 ms, and writer-group service p95 was 1.65 ms. Native recorded 0.012, 0.211, 0.053 and 6.80 ms respectively. The writer group metric includes WAL and barrier work inside the corresponding worker. It can overlap for members of one group. [SQLite timing](candidate-sqlite/summary.json) · [Native timing](candidate-native/summary.json)

The Native candidate spent 10.17% of the measured window in coordinator work. The retained WAL peaked at 113.98 MiB and ended at 64.86 MiB. The global reservation high-water was 139.08 MiB against the configured 1 GiB budget. The matching sampled server RSS peak was 31.91 MiB. The reservation tracks accounted capacity and is distinct from resident memory. The window appended 109.49 MiB to WAL. Process write counters increased by 193.20 MiB on SQLite and 178.25 MiB on Native. Durable file totals increased by 1.29 MiB and 0.48 MiB respectively. These counters measure file and kernel-accounted traffic. Device latency and long-duration memory behaviour remain unverified. [Native WAL, reservations and process counters](candidate-native/summary.json) · [SQLite process counters](candidate-sqlite/summary.json)

The matched short results leave the repeat 20-minute SQLite windows, two-hour soak, separate generator host and the independent strict Native storage acceptance gate open. The configured environment provided no authorized dedicated endpoint. [Host preflight](../diagnostic/host-preflight.json) · [Production acceptance](../../../PRODUCTION_READINESS.md)
