# Final native qualification

The three accepted 20-minute windows remain Phase 8.5 evidence. Phase 8.6 uses their exact release executable and 64 bounded read slots for the uninterrupted two-hour soak and separate matched sustained controls. The release SHA-256 is `e320bf23046f63752f1c83d9a8e0906f4efe8a214784dcce85a44158085b43c4`. SQLite remains the production default. [Original qualification](PHASE8_5.md) · [Commands and configuration](benchmarks/phase8-6-native/README.md)

## Operational validation

The trusted offline converter takes a verified backup and publishes a new root only after conversion succeeds. macOS tests exercise SQLite to native and native to SQLite with writes after cutover, idempotent retries, recovery of interrupted conversion, graph records, memory and voice. Conversion rejects native-only index layouts without a safe SQLite mapping. Backups and restores verify their recorded checksums. The transport tests exercise authenticated network admission, slow clients, bounded rate limits and tenant isolation. A deterministic worker test checks cancellation of an abandoned queued read. [Operational captures](benchmarks/phase8-6-native/operations/)

Power-loss qualification requires an isolated machine and controlled storage power interruption. The software fault injections, process-crash regressions and Apple device-barrier calls have narrower coverage. The operational record distinguishes the physical macOS host, virtualized Linux and dedicated Linux hardware. Production promotion remains a separate decision. [Durability contracts](native/DURABILITY_CONTRACTS.md) · [Production readiness](native/PRODUCTION_READINESS.md)

## Completed two-hour native window

The frozen release completed 9,329,685 of 9,360,000 offered requests. The 64-slot configuration **failed sustained latency and admission** on this macOS host.

| Two-hour result at 1,300 offered requests/s | Observed |
| --- | ---: |
| Written rows per second inside the window | 8,237.50 |
| Read p99 / write p99 | 67.11 ms / 671.09 ms |
| Completed writes below 50 ms | 1,592,036 of 1,853,439 (85.8963%) |
| Read refusals / write refusals | 11,754 / 18,561 |
| Expiries / worker errors | 0 / 0 |
| Completed during drain | 1 write |
| Write queue p99 / storage service p99 | 603.98 ms / 117.44 ms |
| Maximum outstanding reads / writes | 260 / 144 |
| Retained WAL peak / after drain | 128.00 MiB / 93.90 MiB |
| Commit barriers / logical transactions per barrier | 1,101,744 / 1.682 |
| Commit sync / serialized coordinator occupancy | 85.74% / 88.82% |

The final second had zero outstanding reads and one outstanding write. Backlog repeatedly filled and drained. The generator itself reached 11.53 ms read and 11.01 ms write p99 lateness. In the three passing 20-minute windows the same executable saw median one-minute host load of 3.02–4.18. The two-hour median was 31.61 and the maximum reached 140.99. Concurrent builds ran on this developer host. Load is a system scheduling indicator and the capture cannot isolate its causal contribution. [Reconciled result](benchmarks/phase8-6-native/soak-summary.jsonl) · [Host and quarter comparison](benchmarks/phase8-6-native/soak-by-period.jsonl) · [Raw capture](benchmarks/phase8-6-native/soak-64-7200s.jsonl)

Every refusal was accounted for by bounded harness admission. The diagnostics retained the first 256 full-read events per shard. All 1,024 sampled queue-full events had a reader in flight. Four of the five five-second windows with the deepest write backlog had no WAL rotation. Among 1,437 rolling observations, the correlation of peak write backlog was 0.770 with cumulative shard transaction staging, 0.733 with pressure-writeback time, 0.700 with mean physical synchronization duration and 0.102 with rotation time. Longer service times, late arrivals and bounded worker capacity can explain intermittent saturation. Isolating an individual storage mechanism requires a controlled host. [Queue-full event evidence](benchmarks/phase8-6-native/soak-read-diagnostics.jsonl) · [Rolling coordinator observations](benchmarks/phase8-6-native/soak-capacity.jsonl)

Memory stayed within the observed four-shard working range throughout this run. Half-hour median RSS was 42.27, 43.55, 43.06 and 43.52 MiB. The largest in-window RSS sample was 49.97 MiB and the whole-process high-water mark was 81.62 MiB. Physical footprint medians were 43.19, 48.73, 50.39 and 50.67 MiB. Allocator live-byte medians rose from 31.77 to 37.64 MiB and native reservation medians from 39.75 to 44.36 MiB. Reservations peaked at 51.30 MiB. Acknowledged distinct retry keys imply 1,853,439 durable receipts. File lengths grew from 66.30 to 517.35 MiB. The final sample had zero retired pages and recorded 48,776,224 page-image reuses. RSS stability over these two hours and slower growth in accounted live state have different meanings. [Memory and durable state](benchmarks/phase8-6-native/soak-memory.jsonl)

## Matched sustained controls

Six fresh four-shard, 20-minute processes used the same release, workload seed, 64 reader queue slots, authentication, event generation, idempotency and 1,300 offered requests/s. The profile order was reversed on the second trial. All six recorded zero expiries and zero worker errors. [Full results and synchronization counters](benchmarks/phase8-6-native/qualification-summary.jsonl) · [Six raw cases](benchmarks/phase8-6-native/matched-1200s.jsonl)

| Profile | Trial | In-window written rows/s | Read p99 ms | Write p99 ms | Writes below 50 ms | Refused reads / writes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite production | 1 | 8,320.00 | 4.46 | 13.11 | 99.831% | 0 / 0 |
| Native compact | 1 | 8,319.84 | 4.72 | 67.11 | 98.584% | 94 / 3 |
| SQLite device barrier | 1 | 8,310.48 | 7.86 | 385.88 | 91.612% | 69 / 355 |
| SQLite device barrier | 2 | 8,311.55 | 9.96 | 335.54 | 88.016% | 20 / 309 |
| Native compact | 2 | 8,319.57 | 5.51 | 88.08 | 98.327% | 8 / 14 |
| SQLite production | 2 | 8,320.00 | 4.06 | 12.58 | 99.828% | 3 / 0 |

Production SQLite recorded 332,808 and 332,929 successful normal-flag VFS xSync calls. The device profile recorded 264,727 and 252,549 successful full-flag calls. Native recorded 224,618 and 225,343 shared commit barriers. These counters have different scopes. Comparing corresponding trials, native write p99 was 73.8–82.6% lower than device-barrier SQLite. Production SQLite had the lowest write p99 in both trials. Native missed acceptance in both. A fixed offered rate does not establish a 1.5× sustainable throughput advantage. Neither promotion route is established at qualifying latency and admission. The physical behavior of a device during actual power loss remains unverified.

## Transport and Linux

The local HTTP trial exercised 234,000 scheduled requests in six 30-second windows using 48 client connections. Each profile returned explicit rate-limit responses. Three of the six windows also returned 2–6 read overload responses. Native write p99 was 30.31 and 25.23 ms, and read p99 was 2.67 and 4.63 ms. The trial used the connection, rate and worker limits in place at the time. The 64-slot harness setting applied only to the embedded generator. [Paced HTTP captures](benchmarks/phase8-6-native/operations/paced-final/) · [Transport methodology](benchmarks/phase8-6-native/operations/report.md)

An ARM64 Linux VM on the same Mac passed 18 backup, migration, rollback, crash and interrupted-conversion tests. The captured successful run used Docker Desktop, Linux 6.10.14-linuxkit and Rust 1.96. The first VM stopped during compilation. Its logs and the successful retry are preserved. Dedicated Linux performance, hardware power interruption and other physical platforms remain open. [Linux output](benchmarks/phase8-6-native/operations/linux-desktop-functional.log) · [Operational reconciliation](benchmarks/phase8-6-native/operations/slot-finished.json)

## Sustained document, graph and replay controls

A separate 20-minute fixture used a mixed 32-mutation transaction, authenticated reads of documents, adjacency and scalar indexes, concurrent event replay and idempotent retries. The first series exposed a reproducible 128 KiB current-read failure after relationship history filled. The corrected graph reader validated the same metadata one revision at a time. The second series retained the same work, seed, barrier settings and request budgets. All three corrected profiles replayed every acknowledged event and verified all 32 scopes after reopening. [Both full series, fingerprints and recovery checks](benchmarks/phase8-6-native/SEMANTIC_CONTROLS.md)

| Corrected backend | Read p99 | Write p99 | Read worker overloads | Harness refusals, reads / writes |
| --- | ---: | ---: | ---: | ---: |
| SQLite production | 3.54 ms | 29.36 ms | 3,913 | 21 / 50 |
| Native compact | 3.28 ms | 58.72 ms | 2,125 | 0 / 1 |
| SQLite device barrier | 7.86 ms | 385.88 ms | 7,693 | 182 / 891 |

Native wrote 8,319.89 mutations/s and verified 9,983,968 acknowledged events. The 2,125 worker overloads belonged to 1,056 outgoing reads and 1,069 property reads. The capture identifies their operation families and error class. It does not identify which internal admission check rejected each call. All three profiles missed the complete acceptance target. [Reconciled final windows](benchmarks/phase8-6-native/semantic-sustained-v2/reconciled.jsonl)
