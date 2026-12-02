# Phase 8.4 WAL format decision

Phase 8.3's lower-load-start sustained run wrote 34,364.6 MiB of WAL, including 23,065.3 MiB of leaf images, 10,945.7 MiB of internal images and 34.4 MiB of checksums. Full native page images carry nearly all of the logged bytes. This points to reducing the byte representation of image contents before changing logical replay. Data-file traffic is a separate part of the 15.33× aggregate amplification. [Phase 8.3 sustained results](../benchmarks/phase8-3-native/followup/report.md)

| Candidate | Evidence and design consequences |
| --- | --- |
| Reference full-page WAL | `RLS1` continues to be the default write format. Phase 8.4 can prepare its payload checksum on the shard committer while an unrelated group syncs. The checksum and grouping profile can be compared in the same binary without a format change. |
| Optimized full-page images | Each transaction already edits its private page image in place after taking exclusive ownership. Subsequent edits to that image produce one final serialized image per transaction. Shared framing also takes ownership of each shard buffer. Normal writes update copy-on-write child pointers even when separators stay stable. Page layout can retain stale bytes inside a free range, so eliding that range while preserving exact page identity would require another persistence invariant. |
| Physical changed-run delta | The Phase 8.3 prototype reduced bytes by 14.6–23.6% for 3,160,848 bytes of deterministic native redo with 8 to 192 groups per segment. It took 26.29–30.13 ms to encode and 24.83–25.56 ms to decode in the recorded release trials. Reused page IDs often changed enough to require full images. Integrating the format would add write-path anchor state and recovery dependencies. |
| Physiological redo | Page-specific record operations would need explicit semantics for separators, splits, retirement, overflow links and idempotent replay. Full anchors would still be required for a torn arbitrary data page. The existing page images permit the first byte-reduction experiment without replacing these replay paths. |
| Independent compact full-page redo | `RLS2` can compact repeated bytes within one shard submission and can fall back to `RLS1`. It retains all underlying native page images and commit bytes. Its compression, storage and recovery costs can be evaluated independently of the tree format and physical barrier policy. |
| Logical mutation redo | Deterministic recovery would require reproducing index, allocator, event and idempotency results under previous transaction semantics. Existing native transactions already supply the explicit physical changes needed for recovery. |

The experimental choice is `RLS2` with `DomainConfig.compact_wal` enabled. The storage harness exposes it through `PHASE84_COMPACT_WAL=1`. The experimental comparison uses the same logical WAL byte thresholds, 64 MiB physical segments and native barrier as the full-page fixture. The compact arm adds encoding work on the shard committer and decoding on reopen. It leaves the steady-state read path on the existing data file and cache. [Envelope and replay design](WAL_DELTA_DESIGN.md) · [Runtime benchmark artifacts](../benchmarks/phase8-4-native/)

Measure `logical_payload_bytes` and `appended_bytes` separately. The former describes the full native WAL stream and is comparable to the breakdown by leaf, internal, overflow, metadata and checksums. The latter includes compressed or full shared envelopes. Combine physical WAL appends and data-file writes to calculate backend amplification over successful caller payload bytes. A second denominator that includes the encoded authoritative records is needed to distinguish representation overhead from transactionally required writes.

The five-minute reference replay reconciled 8,861,544,176 native WAL bytes against the sum of all frame counters. Removing the 2,006,648 shared envelope header bytes gave exactly the same payload total. Combining shared WAL appends with 6,779,981,824 data-file bytes gave 15.04× per caller payload byte and 7.24× per encoded document-record byte. Both calculations use the window start through the final drain. [Five-minute reference replay](../benchmarks/phase8-4-native/baseline-replay-300s.jsonl)

## Authenticated codec screen

The two 60-second arms used the same seed, four shards, 1,300 offered requests/s, 32 mutations per write, checkpoint coalescing and producer-side checksums. The codec flag was the only configuration difference. Both completed 15,600 writes and reported the same caller and encoded document-record bytes. Ordinary copying and transaction grouping can vary between runs, so the reduction uses the decoded native bytes observed in the compact arm.

| Arm | Decoded native bytes | Stored WAL payload bytes | Compact submissions | Producer mean per submission |
| --- | ---: | ---: | ---: | ---: |
| Pipeline with full-page envelopes | 1,718,558,064 | 1,718,558,064 | 0 / 14,524 | 69.52 µs |
| Pipeline with compact envelopes | 1,721,999,784 | 232,385,798 | 14,163 / 14,163 | 308.94 µs |

The compact payload was 86.50% smaller than the stream it represents. The sum of the native frame counters matched the decoded stream in both arms. The compact arm wrote 232,782,362 WAL bytes including envelope headers. The full-page and compact arms wrote 12.81× and 5.66× per caller payload byte, or 6.21× and 2.74× per encoded document-record byte. The producer measurement covers checksum and codec work on shard threads, with wall time summed across those threads. This screen uses the repeated-text fixture. It establishes byte savings for this input. Sustained latency and broader payload qualification use the runtime report. [Screen captures](../benchmarks/phase8-4-native/screen.jsonl) · [Runtime benchmark report](../benchmarks/phase8-4-native/report.md)

Run the extraction from the repository root. The changed-run rows describe the earlier memory VFS fixture. The authenticated runtime rows use a separate durable fixture, so the percentages alone do not establish a same-input codec speed or size ranking. [Byte comparison](../benchmarks/phase8-4-native/wal-comparison.jsonl)

```sh
python3 docs/benchmarks/phase8-4-native/wal_comparison.py \
  --changed-run-capture docs/benchmarks/phase8-3-native/wal-delta/runs.jsonl \
  docs/benchmarks/phase8-4-native/baseline-replay-300s.jsonl \
  docs/benchmarks/phase8-4-native/screen.jsonl
```
