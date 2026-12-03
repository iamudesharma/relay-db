# Final matched mixed workload

The final SQLite-default dual release and Native-only release ran serially on the shared Apple Silicon host. Each window reused the Phase 15.1 driver at 60 workflows/s for 180 measured seconds after a 20-second warmup. Both used four shards, four tenants, the same seeded fixture, a 16-connection pool, a 64-workflow cap and the 66.67 ms scheduling threshold. The host sampler observed zero compiler processes. [Process and fingerprint ledger](processes.jsonl) · [Configuration](series-configuration.json)

| Metric | SQLite WAL/FULL | Native-only |
| --- | ---: | ---: |
| In-window completions | 10,800 / 10,800 | 10,771 / 10,800 |
| Scheduling misses | 0 | 16 |
| Admission refusals | 0 | 13 |
| Drain completions and expiries | 0 / 0 | 0 / 0 |
| Context p50 / p95 / p99 (ms) | 4.89 / 7.28 / 9.28 | 4.69 / 8.69 / 24.00 |
| Reader queue / service p95 (ms) | 0.174 / 0.971 | 0.219 / 0.412 |
| Writer queue / service p95 (ms) | 0.043 / 1.498 | 0.061 / 9.607 |
| Server RSS / footprint peaks (MiB) | 27.70 / 20.94 | 30.59 / 30.33 |
| Recovered acknowledged documents / retained events | 1,200 / 2,376 | 1,198 / 2,371 |
| Bounded-refusal acceptance | Passed | Failed |

SQLite completed 100% of the scheduled workflows. Native completed 99.73%, within the completion and context targets, and failed the zero-scheduling-miss requirement. Neither arm recorded an ambiguous write, transport error, reader-queue refusal or driver-capacity refusal. All acknowledged documents and their associated recovery checks passed on both backends. Each arm verified that its retained replay matched before and after reopen. Native coordinator occupancy was 11.19%, retained data-shard WAL reached 113.80 MiB and ended at 64.37 MiB, and global native reservations peaked at 140.00 MiB. [SQLite summary](1-candidate-sqlite/summary.json) · [Native summary](1-candidate-native/summary.json)

All 13,392 measured SQLite HTTP requests and 13,365 Native requests reported catalog telemetry. The credential cache was warm and neither measured window called the catalog worker. The separate embedded probe measured cold authentication and catalog mutations. [Catalog telemetry](1-candidate-native/summary.json) · [Embedded control](../embedded-catalog/report.md)

The 16 Native misses occurred before HTTP submission, in four clusters at 6.33, 8.57, 10.25 and 126.33 seconds. The last cluster missed ten consecutive slots and reached 202.75 ms generator lateness with zero or one outstanding workflow at the missed slots. The first three clusters had one or two outstanding workflows. The 13 admission refusals reconcile independently to six retrieval, four memory and three context permit refusals. The longest writer queue and service measurements occurred near 39.04–39.08 seconds, away from the missed-slot clusters. The raw data establishes recurrence of the scheduling symptom. The underlying host or client cause remains unresolved. [Miss/refusal correlation](native-schedule-correlation.json) · [Prior controls](../../phase15-1-stabilization/local-controls/report.md)

The outcomes apply to the two shared-host short windows. No authorized dedicated benchmark target was available for the repeated 20-minute and two-hour windows. The independent strict Native storage, matched durability, platform and physical power-loss gates remain open. [Host preflight](../host-preflight.json) · [Production gates](../../../native/PRODUCTION_READINESS.md)

The follow-up independently joins all 16 skipped arrivals and all 13 submitted but refused workflows against HTTP and host timing. It records the burst of nine refusals, delayed client wakeups, and the updated dedicated-host check. [Scheduling and admission follow-up](followup/report.md)
