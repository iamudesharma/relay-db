# Bounded workflow continuation

The final dual release runs in Native mode with four physical scopes, one observed diamond per scope, the existing batched reconciliation option, status-triggered hints and the standard 250 ms poll. Only `continue_after_commit` changes. The arms ran in off, on, on, off order. Each arm uses a fresh root and checks the four successful job states and the exact four replay notifications for each workflow after reopening. [Exit ledger](status.txt) · [Host conditions](host-before.log) · [Reproduction](../README.md#reproduction)

| Arm | Finished jobs | Jobs/s | First progress median | Terminal median | Foreground GET p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Off 1](off-1/summary.json) | 16 | 4.05 | 22.99 ms | 3,284.61 ms | 1.37 ms |
| [On 1](on-1/summary.json) | 16 | 15.75 | 29.77 ms | 295.08 ms | 13.21 ms |
| [On 2](on-2/summary.json) | 16 | 13.25 | 30.42 ms | 540.18 ms | 2.27 ms |
| [Off 2](off-2/summary.json) | 16 | 4.05 | 24.75 ms | 3,291.46 ms | 2.50 ms |

Progress and terminal times start after enqueue acknowledgement and include WebSocket delivery. Throughput is for these 16 jobs per arm and includes the real scheduler cadence. A single extra eligible handler can run after an acknowledged batch. The run does not measure synchronization occupancy or adaptive scheduling. The limited sample and the first continuation arm's foreground tail leave a default change unqualified. [Focused dependency test](../verification/workflow-continuation.log) · [Previous durability and barrier comparison](../../phase16-iteration6-workflows/README.md)
