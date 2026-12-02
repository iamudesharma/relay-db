# Native event storage in Phase 8.4

The Phase 8.3 lower-load-start 20-minute run reported 3,778.3 MiB of native document outbox operations, including scoped keys, event values, retention deletes and counters. The primary-document counter reported 4,420 MiB. These are encoded logical operation bytes, before page persistence and WAL framing. [Phase 8.3 follow-up report](../benchmarks/phase8-3-native/followup/report.md)

`ChangeEvent` stores event and transaction IDs, scope, sequence, time, schema version, collection, record ID, operation, and two optional labels. It records metadata and labels captured at mutation time. A delete captures labels from the document it removed. Document bodies have no copy in this outbox. References to the latest document would lose historical labels after a rewrite or deletion. Changing to changed-field events or retaining separate document versions would change this API and add persistence work.

Set `Options.native_compact_events = true` to write compact values for native document, graph, vector and finalized voice-turn events. The write option defaults to legacy JSON. The B+tree key, transaction contents, retention frontier, cursor scope and replay output stay compatible across both encodings on a current reader. The value no longer repeats the tenant, partition and sequence encoded in the key, or the shard bound to the open engine. The same 128-bit random IDs are stored as raw bytes and retain their lowercase hexadecimal representation on replay. The codec preserves event labels independently of the mutable document and maintains the existing public schema version.

## Format and compatibility

| Field | Compact v1 representation |
| --- | --- |
| Magic and format version | `00 01` |
| Operation | `01` insert, `02` update, `03` upsert, `04` delete, `05` finalize turn |
| Label flags | Bit 0 records conversation ID and bit 1 records topic |
| Creation timestamp | Little-endian `i64` milliseconds |
| Event ID and transaction ID | 16 bytes each |
| Collection, record ID and present labels | Little-endian `u16` byte length and UTF-8 text in that order |

The on-disk format version describes event value encoding. Compact v1 yields public `ChangeEvent.schema_version = 2`. The decoder validates the scoped key and positive sequence for all formats. JSON values also carry scope and sequence and the reader validates that they match the key. Compact values reject an unknown version or operation, unknown flags, invalid UTF-8, malformed lengths and trailing bytes.

A database can contain JSON and compact values on the same stream. Turning off compact writes after an experiment switches subsequent writes back to JSON. Current readers can replay, back up and restore both formats. Previous executables with JSON-only replay need the compact reader before replaying a directory or archive containing compact values. Existing rows retain their original encoding. The engine's WAL, checkpoints and page verification continue to protect the event values as ordinary transaction data.

The batch repeats the 16-byte transaction ID. A separate transaction record could save at most 496 duplicate ID bytes in a 32-event batch before its own key and metadata. It would add a point lookup during replay and a retention dependency between the oldest remaining event and the shared record. This phase uses self-contained historical values. Batch-level WAL compression can exploit repetition in page images.

## Verification and comparison

The native adapter tests cover equivalent decoded values for both formats, malformed values, mixed-format reopen under rolling retention, delete-label history, tenant and partition cursor isolation, retry idempotency and page-image reuse while an older snapshot retains removed events. The shared-WAL integration test exercises finalized voice and document event replay after backup and restore.

### Measured event-only switch

Two paired 10-second mixed-model trials alternated JSON and compact v1 with full-page global WAL and equal checkpoint settings. Each successful background commit contributed four mutations and one idempotency receipt. The outbox counter includes document and model event keys, values, counters and retention deletes. Voice event writes also use the selected encoding and are outside this counter.

| Trial | Outbox bytes per acknowledged batch, JSON / compact | Reduction | Physical WAL bytes per native transaction, JSON / compact |
| --- | ---: | ---: | ---: |
| 1 | 1,452.96 / 391.35 | 73.1% | 38,887.73 / 34,587.18 |
| 2 | 1,453.00 / 391.34 | 73.1% | 38,902.96 / 34,088.02 |

The event-only arm in the separate matched-rate 60-second runtime screen reduced outbox traffic from 186.18 MiB to 57.91 MiB in the rolling-retention document fixture, a 68.9% reduction. Both arms used coalesced checkpoints, pipelined preparation and compact WAL. Their measured data-file writes fell from 901.11 MiB to 536.10 MiB. The physical WAL comparison and acceptance metrics are in the runtime report. [Mixed-model raw data](../benchmarks/phase8-4-native/mixed-outbox.jsonl) · [Mixed workload reproduction](MULTIMODEL_BENCHMARKS.md) · [Matched runtime capture](../benchmarks/phase8-4-native/report.md)
