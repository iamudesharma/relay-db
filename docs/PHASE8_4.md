# Phase 8.4 · Low-amplification native persistence

SQLite remains the production backend. Phase 8.4 qualifies experimental native changes against the authenticated four-shard, 1,300-request/s, 80/20 workload with 32 mutations per write. The reference uses a 64 MiB segment, 48 MiB checkpoint threshold, 1 ms dwell, 1,024 clean and dirty pages per shard, and background checkpoint synchronization. The baseline Phase 8.3 repeat spent 86.53% of the 20-minute window in shared commit sync calls, recorded 15.33× total file writes per caller byte and reached 209.72 ms write p99. [Historical evidence](benchmarks/phase8-3-native/followup/report.md)

The authenticated Phase 8.4 replay of the prior executable completed at 8,313.9 in-window written rows/s with 167.77 ms write p99, 3.15 ms read p99, 53 write refusals and one read refusal. Five-second historical windows associate peaks in outstanding work most strongly with shared commit sync latency. The measured native full-page stage is the control for the new implementation. [Replay and current measurements](benchmarks/phase8-4-native/report.md) · [Coordinator capacity](native/COORDINATOR_CAPACITY.md)

The first Phase 8.4 20-minute compact WAL and outbox run wrote 8,319.9 rows/s at 3.97× backend amplification and peaked at 49.6 MiB resident memory. It reached 58.72 ms write p99 and 5.24 ms read p99, with 33 read refusals and zero write refusals. That complete window is archived with its original executable and source. A subsequent audit corrected memory charges for compact buffers and retirement-heavy native commit frames before final qualification. [Pre-correction raw capture](benchmarks/phase8-4-native/qualification-pre-reservation.jsonl) · [Buffer accounting](native/WAL_DELTA_DESIGN.md)

The corrected build compared fixed and adaptive group formation twice in alternating order. With fixed 1 ms grouping, write p99 was 31.46 and 35.65 ms. Adaptive grouping reduced serialized occupancy and increased commits per barrier, while reaching 335.54 and 167.77 ms write p99. The fixed 1 ms profile with compact WAL, packed events, bounded preparation and checkpoint coalescing was selected for sustained qualification. [Paired group screen](benchmarks/phase8-4-native/grouping.jsonl) · [Coordinator details](native/COORDINATOR_CAPACITY.md)

| Change | Runtime behavior |
| --- | --- |
| Checkpoint coalescing | Bounded pressure writeback leaves more hot internal images in memory until retirement or checkpoint. A pinned snapshot still controls which generations can retire. |
| Bounded WAL preparation | A shard can encode its one outstanding durable submission while the coordinator is appending or synchronizing another group. Appends and their covering barriers remain ordered on one coordinator. |
| Compact envelopes | Independently decodable full-image payloads use versioned, checksummed compressed envelopes when compression clears a savings threshold. Raw frames remain the compatibility and recovery reference. |
| Page-image reuse | Copy-on-write fills a recycled payload only while the pool owns it exclusively. Reclamation, global reservations and snapshot guards retain their existing roles. |
| Compact outbox | Optional packed historical change metadata preserves event identity, filters, cursor order and replay through reopen and retention. |

The B+tree, logical transaction boundaries, authoritative records, partition routing, graph and vector foundations, and backup/restore remain on the same storage abstraction. New WAL framing and event encoding are opt-in. The WAL choice preserves full images independent of the data-file base, which is required for missing or torn data pages during recovery. [Pipeline](native/DURABILITY_PIPELINING.md) · [WAL decision](native/WAL_FORMAT_DECISION.md) · [Recovery model](native/WAL_DELTA_DESIGN.md) · [Outbox](native/EVENT_STORAGE_OPTIMIZATION.md)

Verification passed 130 default workspace tests, 207 all-feature workspace tests and eight standalone research tests. Formatting, strict Clippy and the release builds passed. The archive rebuilt its source inventory byte-for-byte in a clean directory. The local sync-dispatch replay observed `F_FULLFSYNC` for native and the stronger SQLite configuration and `fsync` for production SQLite. [Verification and fault logs](benchmarks/phase8-4-native/verification/README.md) · [Dispatch evidence](benchmarks/phase8-4-native/darwin-sync-probe.jsonl)

## Sustained qualification

All three corrected 20-minute windows completed on the same source inputs and executable. Each sustained approximately 8,319.9 written rows/s at 3.97× backend write amplification per caller byte. There were zero expiries and worker errors. None passed the full latency and admission gate. [Raw corrected qualification](benchmarks/phase8-4-native/qualification.jsonl) · [Executable and source verification](benchmarks/phase8-5-native/phase84-qualification-integrity.jsonl)

| Repeat | Read p99 | Write p99 | Successful writes below 50 ms | Read / write refusals | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 2.62 ms | 54.53 ms | 98.876% | 27 / 0 | 50.5 MiB |
| 2 | 5.51 ms | 54.53 ms | 98.892% | 206 / 0 | 51.2 MiB |
| 3 | 4.19 ms | 65.01 ms | 98.572% | 27 / 1 | 53.1 MiB |

The original 7,200-second request failed during argument validation on the 3,600-second harness limit. The duration-corrected build completed a continuous two-hour overwrite run. Its 74 source fingerprints differed from the original build only in the harness duration guard. Read p99 was 2.75 ms, write p99 was 44.04 ms and 99.281% of the 1,871,905 successful writes finished below 50 ms. It sustained 8,319.6 written rows/s and refused 260 reads and 95 writes. All admitted requests completed, with two writes finishing during drain. The two-hour aggregate passed both latency thresholds and missed zero-refusal acceptance. Each of the three independent 20-minute trials above missed the write threshold. [Original failure](benchmarks/phase8-4-native/soak.jsonl) · [Continuous soak](benchmarks/phase8-4-native/soak-duration-corrected.jsonl) · [Verified source and executables](benchmarks/phase8-5-native/phase84-capture-integrity.jsonl)

The RSS medians in successive half-hours were 41.6, 44.6, 45.0 and 44.8 MiB. Whole-process peak RSS was 71.5 MiB. Sampled workload physical footprint peaked at 52.5 MiB and native reservations at 50.5 MiB. The global WAL peaked at 128.00 MiB and ended at 99.70 MiB after drain. Backend WAL and data-file traffic totaled 4.04× caller bytes and 2.82× authoritative record bytes. Application qualification, physical power-loss equivalence, cross-platform results and explicit production approval remain separate gates. [Measured working set and storage traffic](benchmarks/phase8-4-native/report.md) · [Readiness](native/PRODUCTION_READINESS.md)
