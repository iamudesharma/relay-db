# Native sustained qualification

SQLite is the production default. The primary fixture has four physical shards, 1,300 offered requests/s, 80% reads, 32 mutations per write and seed 7204. The compact native profile uses independently decodable WAL envelopes, packed historical events, coalesced checkpoints, a 64 MiB segment, a 48 MiB checkpoint threshold and fixed 1 ms grouping.

## Phase 8.5 sustained result

**The instrumented native candidate with 64 bounded read-queue slots per shard passed three independent 20-minute windows on the macOS qualification host.** Each completed 1,248,000 reads and 312,000 durable writes, with zero refusals, expiries or worker errors. All three used the same release executable and 75 verified source inputs. The queue setting belongs to the load harness. The kernel and production defaults are the same across the 32- and 64-slot arms. [First 64-slot window](read-queue-candidate-1200s.jsonl) · [Two replication windows](read-queue-candidate-repeats-1200s.jsonl) · [Fingerprint reconciliation](read-queue-integrity.jsonl)

| Bounded read slots per shard | Written rows/s in window | Read p99 | Write p99 | Successful writes <50 ms | Read / write refusals | Peak process RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32, matched reference | 8,319.89 | 2.62 ms | 24.12 ms | 99.810% | 47 / 2 | 52.73 MiB |
| 64, candidate 1 | 8,319.92 | 2.49 ms | 25.17 ms | 99.807% | 0 / 0 | 53.03 MiB |
| 64, candidate 2 | 8,319.95 | 2.49 ms | 25.17 ms | 99.791% | 0 / 0 | 51.45 MiB |
| 64, candidate 3 | 8,319.95 | 2.49 ms | 26.21 ms | 99.659% | 0 / 0 | 54.80 MiB |

Each half of the comparison used diagnostics. In the matched reference, all 47 read refusals occurred at the full harness channel in two short bursts. None reached runtime admission. The reference already had sub-50-ms write p99. Different serial host conditions and the single matched 32-slot window limit causal attribution to the queue setting. The three candidate windows all reported zero median outstanding reads and two median outstanding writes in each quarter. Peak retained WAL stayed within 128 MiB, peak native reservations were 45.65–46.39 MiB, and every admitted request drained. Coordinator busy occupancy stayed at 85.17–85.74%, above the 65–75% research objective. [Reference capture](read-queue-reference-1200s.jsonl) · [Queue tracing](READ_REFUSAL_DIAGNOSTICS.md) · [Memory, retention and drain](memory-read-queue.jsonl)

The two-hour evidence below uses 32 slots and the same storage kernel. It establishes long-duration memory and WAL behavior for that reference. A continuous two-hour capture at 64 slots and hardware power-loss or cross-platform qualification remain unmeasured.

## Phase 8.4 reference

| Duration | Written rows/s in window | Read p99 | Write p99 | Successful writes <50 ms | Read / write refusals | Peak process RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 20 minutes, trial 1 | 8,319.9 | 2.62 ms | 54.53 ms | 98.876% | 27 / 0 | 50.5 MiB |
| 20 minutes, trial 2 | 8,319.9 | 5.51 ms | 54.53 ms | 98.892% | 206 / 0 | 51.2 MiB |
| 20 minutes, trial 3 | 8,319.9 | 4.19 ms | 65.01 ms | 98.572% | 27 / 1 | 53.1 MiB |
| 120 minutes, single uninterrupted process | 8,319.6 | 2.75 ms | 44.04 ms | 99.281% | 260 / 95 | 71.5 MiB |

All four runs had zero expiries and worker errors. The two-hour latency calculation pools all successful requests in that window. None of the three independent 20-minute repeats passed the full acceptance criteria. The initial two-hour launch failed the harness duration check. The completed soak on the separate duration-corrected executable has a verified one-file source difference. The log and raw failure are preserved. [Qualification](../phase8-4-native/qualification.jsonl) · [Continuous soak](../phase8-4-native/soak-duration-corrected.jsonl) · [Original refusal to start](../phase8-4-native/soak.jsonl) · [Fingerprint audit](phase84-capture-integrity.jsonl)

The soak's half-hour median RSS values were 41.61, 44.63, 44.95 and 44.80 MiB. Sampled workload peaks were 51.48 MiB RSS and 52.45 MiB physical footprint. The whole-child 71.52 MiB peak covers setup through shutdown and has no timestamp. Native reservations peaked at 50.51 MiB. Page-ID growth accounted for the full 5.81 MiB increase in native reservations at drain. The workload retained distinct idempotency receipts. At the final second two writes remained, both completed during drain, and the median outstanding count stayed at two writes in every half-hour. The global WAL peaked at 128.00 MiB, drained to 99.70 MiB and fell to 35.71 MiB after explicit checkpoint. This establishes stable late-window sampled RSS and bounded WAL on this fixture. [Memory evidence](memory-soak.jsonl) · [Accounting and scope](../../native/RUNTIME_MEMORY_PROFILE.md)

The soak averaged 1.36 logical writes per physical barrier. Physical synchronization occupied 86.01% of the whole window. Serialized coordinator occupancy was 88.13%, rising to 96.90% at the 99th percentile of rolling intervals. The 65–75% headroom objective remains open. [Coordinator measurements](capacity-soak.jsonl)

## Additional Phase 8.5 evidence

- All 44 compression arms verified their input and decoded WAL sizes, frame accounting and reopened values. Compact WAL reduced text and graph payload bytes by 86.4–96.8%, and embedding payload bytes by 32.4–66.9%. The high-entropy fixtures used raw fallback in every frame and still incurred compression-attempt CPU costs. [Paired storage, latency and recovery tables](compression-results.md)
- All six alternating voice controls and the mixed native workload completed. The mixed run verified 4,599 support retrievals across 4,603 voice workflows. All bulk mutations committed, with 2,190 subsequent model-verification workflows overloaded. [Retrieval timings](retrieval-results.jsonl) · [Quality and scope](../../native/MULTIMODEL_BENCHMARKS.md)
- Formatting, strict Clippy, workspace tests, targeted native configurations, standalone tests and release builds passed after correcting a compile error in the standalone fixture. [Verification logs](verification/README.md) · [Reproducible source and commands](README.md)
