# Private HTTP retrieval isolation

Both final releases ran 35-second control and active windows at 60 workflows/s with four tenants, four shards and reused connections. SQLite ran active then control. Native ran control then active. Each active window added three incremental IVF inserts and publications over a 4,096-row E5 corpus, plus three long-budget semantic recalls over a separate 192-record scope. The foreground lanes still included voice, context, memory, retrieval, writes and replay. [Commands](../README.md#authenticated-workload) · [Process order](processes.log)

| Backend and window | In-window / offered | Refusals | Context p95 | Fenced voice p95 | Foreground memory p95 | Peak sampled RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite control | 2,100 / 2,100 | 0 | 7.70 ms | 7.94 ms | 5.65 ms | 27.50 MiB |
| SQLite active | 2,099 / 2,100 | 1 | 7.81 ms | 7.66 ms | 4.40 ms | 34.16 MiB |
| Native control | 2,100 / 2,100 | 0 | 6.48 ms | 22.67 ms | 3.85 ms | 32.23 MiB |
| Native active | 2,100 / 2,100 | 0 | 7.04 ms | 19.05 ms | 4.40 ms | 32.78 MiB |

No arrival missed its schedule or drained after its window. The sole refusal was SQLite `OVERLOADED/context_slots`. Both complete permit traces confirmed three memory-projection acquisitions and releases per backend from the maintenance pool. Every pending artifact status was unready, and all 12 pre-publication or in-publication IVF probes replayed journal entries and returned incomplete results at the current watermark. With three samples per measurement, mixed-window probes took 5.78–11.89 ms for IVF and 1.87–2.92 ms for the compact memory scope. All six rebuilds published a ready artifact.

Each backend recovered 420 acknowledged documents, 831 retained events and four voice epochs. The shared developer host showed no new swap-outs across the preflight samples and 9,066 additional 16 KiB swap-outs by postflight. The observations do not isolate the effect of host paging or assign the context refusal to either new retrieval path. These brief controls leave application-scale isolation and dedicated throughput qualification open. [Combined summary](summary.json) · [SQLite permit trace](sqlite/permits.json) · [Native permit trace](native/permits.json) · [Host preflight](../hosts/before-http.json) · [Postflight](../hosts/after-http.json)
