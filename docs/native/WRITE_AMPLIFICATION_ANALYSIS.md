# Phase 8.4 write amplification

Backend bytes are the sum of shared WAL appends and data-file writes at the instrumented file interface. The caller denominator is document payload submitted by the harness. The authoritative denominator includes encoded primary documents, durable outbox, idempotency receipts and revision records, with the recorded key and value bytes. Both measures include accepted work that finishes during final drain. These counters describe file traffic. Device-level amplification and writes to control files such as manifests have separate accounting.

The Phase 8.3 lower-load-start 20-minute repeat recorded 3,955.2 MiB of caller payload and about 8,234 MiB of instrumented authoritative records. The shared WAL accounted for 34,364.6 MiB and the data file for 26,270.6 MiB, yielding 15.33× per caller byte and about 7.36× per authoritative byte. Internal and leaf page images accounted for about 10,945.7 MiB and 23,065.3 MiB of WAL traffic respectively. Frame metadata accounted for 346.2 MiB, checksums for 34.4 MiB and shared envelopes for 7.4 MiB. [Original capture and accounting](../benchmarks/phase8-3-native/followup/report.md)

The five-minute replay of the Phase 8.3 executable recorded 15.04× per caller byte and 7.24× per authoritative byte. The resulting traffic can be reconciled by subtracting outer envelope headers and comparing the remainder with the sum of the inner frame components. This reconciliation also provides a control for the compressed envelopes, which separately count their decoded bytes and their on-disk bytes. [Replay](../benchmarks/phase8-4-native/baseline-replay-300s.jsonl) · [Reconciliation tool](../benchmarks/phase8-4-native/wal_comparison.py)

The B+tree assigns mutable page versions within a logical transaction. Repeated updates to a page already staged by that transaction edit the staged image. The harness now counts local edits, new copy-on-write internal and leaf images, split and separator changes, root replacements, final versioned WAL images, and retirement. The full-page screen made about 5.3 million local edits and 123,014 internal copy-on-write images across 15,600 logical writes. A root changed once per logical write in this fixture. Final frames retain all versioned images required to replay those commits and to preserve visibility for pinned snapshots. [B+tree counters in the runtime report](../benchmarks/phase8-4-native/report.md)

The phase isolates dirty-page coalescing, serialized envelope preparation, independent frame compression and compact outbox records in successive arms. Each can be measured before combining it with the next. The repeated-string and varied-payload experiments are reported separately because compression results depend on payload entropy. [Runtime captures](../benchmarks/phase8-4-native/report.md) · [WAL choice](WAL_FORMAT_DECISION.md) · [Checkpoint traffic](CHECKPOINT_AMPLIFICATION.md) · [Outbox storage](EVENT_STORAGE_OPTIMIZATION.md)

| 60-second screen | Data MiB | Physical WAL MiB | Writes / caller | Writes / authoritative |
| --- | ---: | ---: | ---: | ---: |
| Full-page reference | 1,219.43 | 1,639.32 | 14.40× | 6.98× |
| Dirty-page coalescing | 905.00 | 1,639.33 | 12.82× | 6.21× |
| Bounded preparation | 904.07 | 1,639.33 | 12.81× | 6.21× |
| Compact WAL | 901.11 | 222.00 | 5.66× | 2.74× |
| Compact WAL and packed outbox | 536.10 | 208.96 | 3.75× | 2.65× |

The last arm stored 87.3% fewer physical WAL bytes and 73.9% fewer total file bytes than the full-page reference over the same offered window. Its encoded event bytes dropped from 186.18 to 57.91 MiB. The compressed-only arm verified codec savings independently and recorded worse latency than the full-page and preparation controls. [Frame reconciliation](../benchmarks/phase8-4-native/wal-comparison.jsonl) · [Complete screen](../benchmarks/phase8-4-native/report.md)

The preserved 20-minute compact WAL and outbox window appended 4,629.68 MiB to the shared WAL and wrote 11,141.96 MiB to the data file. This was 3.97× caller traffic and 2.77× the encoded authoritative bytes. The fixture recorded 4,436.18 MiB of primary documents, 1,215.10 MiB of outbox operations, 26.57 MiB of receipts and 9.22 MiB of revision data. This longer run retained the amplification improvement while missing the full latency and acceptance gate. [20-minute evidence](../benchmarks/phase8-4-native/qualification-pre-reservation.jsonl)
