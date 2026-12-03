# Scheduled expiry during foreground workflows

This local diagnostic used the original absolute schedule, 60 workflows/s, four shards, four tenants, 16 reused HTTP connections and the existing 66.67 ms lateness threshold. It added one actual configured expiry scope, an untargeted control record and one-second expiry counter samples. Each backend ran for 45 measured seconds after five seconds of warmup. The fixture also used the original periodic GraphRAG publication and search maintenance. [Preflight](../hosts/before-lexical-maintenance.json) · [Commands](../README.md#serial-local-workloads) · [Process ledger](../local-processes.log)

| Measured outcome | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| In-window completion | 2,700 / 2,700 | 2,700 / 2,700 |
| Scheduling misses, refusals, drain or failed workflows | 0 | 0 |
| Scheduled expiry removal first observed | 12.07 s | 12.03 s |
| Context p95 / p99 | 6.52 / 13.06 ms | 8.98 / 10.21 ms |
| Memory recall p95 | 3.91 ms | 5.43 ms |
| Graph and ANN p95 | 4.86 / 4.56 ms | 6.56 / 6.13 ms |
| Document write and fenced voice turn p95 | 11.73 / 19.75 ms | 7.11 / 9.29 ms |
| Peak sampled process RSS | 29.41 MiB | 25.95 MiB |
| Measured process write traffic | 34.88 MiB | 50.04 MiB |
| Acknowledged documents / retained events verified after reopen | 300 / 588 | 300 / 588 |

On each engine the actual scheduler removed one revision and left the untargeted tenant's record for explicit cleanup. Two scheduled pages completed with zero retries, errors or authorization failures. Every measured HTTP row included its permit trace, 3,368 per engine. No response had a truncated or still-live permit trace. Peak recorded HTTP occupancy for context and foreground was two on Native and one on SQLite. Both held one maintenance permit in traced HTTP work. The internal scheduled worker is represented by its operator counters and can contribute anonymous occupancy in an HTTP sample. [Native outcome and recovery](native/summary.json) · [Native permit stages](native/permits.json) · [SQLite outcome and recovery](sqlite/summary.json) · [SQLite permit stages](sqlite/permits.json)

This fixture measures database-side voice coordination, foreground activity and a scheduled expiry. A shared-host short run does not establish the causal latency cost of the scheduler, audio transport capacity, or longer-window behavior during purge, backup and checkpoint contention. The Phase 15.2 three-minute baseline and the dedicated acceptance criteria retain their separate scopes. [Archived mixed baseline](../../phase15-2-stabilization/permit-diagnostics/report.md) · [Production criteria](../../../PRODUCTION_READINESS.md#sqlite-workloads)
