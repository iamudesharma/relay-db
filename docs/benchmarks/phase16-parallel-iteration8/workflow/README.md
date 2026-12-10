# Native workflow continuation under foreground writes

The frozen Native-only application runs four physical scopes and two four-step diamonds per scope. All arms enable batched reconciliation, status wakeups and continuation. Only the new write-reservation/25 ms guard changes. Two repeats in plain, guarded, guarded, plain order use fresh authenticated roots. The independent foreground loop performs a GET and one durable update about every 30 ms until terminal completion. Its total arrivals therefore vary with the measured window. Owner-only metrics bracket the run. Each arm recovered its 32 exact status events and 32 job results after reopen. [Driver](../../../../scripts/phase16/workflow_pressure_i8.py) · [Exit ledger](../timed-status.txt)

| Arm | First progress median | Terminal median | GET p95 / p99 | Write p95 / p99 | Completed foreground writes |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Plain 1](plain-1/summary.json) | 87.63 ms | 989.58 ms | 1.14 / 2.52 ms | 8.30 / 18.92 ms | 81 |
| [Guarded 1](protected-1/summary.json) | 68.53 ms | 1,041.12 ms | 4.51 / 12.30 ms | 12.08 / 42.87 ms | 115 |
| [Guarded 2](protected-2/summary.json) | 65.99 ms | 1,071.24 ms | 2.87 / 4.85 ms | 8.48 / 9.54 ms | 128 |
| [Plain 2](plain-2/summary.json) | 89.61 ms | 992.05 ms | 1.93 / 3.34 ms | 9.24 / 10.38 ms | 74 |

No foreground writes were refused. The Native coordinator performed 151, 183, 198 and 144 barriers respectively. The windows contained 153, 187, 200 and 146 logical transactions. Subtracting the acknowledged single foreground writes leaves 72 transactions in each arm. Native synchronization was 645–1,269 ms across the measured windows and dominated coordinator occupancy. The document scheduler recorded 5.48–13.48 ms preparation and 0.36–0.86 ms publication across arms. These document group counters have a different scope from serialized coordinator counters. No checkpoint notices or data-file syncs occurred during the timed windows.

The guard improved first progress medians and increased terminal medians and GET p95 in both repeats. Its signal observes held write reservations and elapsed budget. Exposing or acting on GET pressure requires a different measured signal. These small observations leave the experimental continuation and grouping defaults in force.
