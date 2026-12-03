# Native compact WAL and replay

The Phase 8.4 experimental shared WAL stores each shard submission as an independently decodable envelope. The decoded bytes are exactly the existing native redo stream, including every page image, transaction boundary and checksum. Compression can reference earlier bytes of the same envelope. Recovery needs no external dictionary or older page image. The shared coordinator continues to issue a positioned append followed by one physical barrier, then release the corresponding shard committers.

## Wire format

The 28-byte envelope header preserves the shared WAL layout. Integers are little endian.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | `RLS1` for original full-page redo or `RLS2` for compact redo |
| 4 | 4 | Stored payload length |
| 8 | 4 | Physical shard ID |
| 12 | 8 | Contiguous per-shard envelope sequence |
| 20 | 4 | CRC-32C over header bytes 0 through 19 |
| 24 | 4 | CRC-32C over the stored payload |

An `RLS2` payload begins with its four-byte decoded length and contains one complete raw DEFLATE stream. The writer uses the pinned `miniz_oxide` level 1 encoder for inputs of at least 1 KiB. It emits `RLS1` when the compact payload saves less than one-eighth of the input rounded to whole bytes or encoding cannot reserve its bounded memory. The reader checks the outer header and payload CRCs before allocating decoded storage, caps decoded size at 16 MiB, and requires the stream to consume the stored input and produce exactly the declared length.

The encoder charges its fixed workspace and candidate output to the global WAL staging budget. A successful candidate keeps a reservation for its actual capacity until the coordinator drops the buffer. The shard discards the original redo buffer before calculating the compact checksum. Domain recovery charges both encoded input and decoded output to the recovery budget as it visits one envelope at a time. Startup writes the logical bytes of retained envelopes to disk-backed shard projections, so temporary recovery disk usage can exceed the physical retained WAL bytes. The standalone research reader also caps the decoded payloads it collects at 64 MiB. Physical group bytes, segment offsets and retention use stored lengths. Per-shard WAL positions and local checkpoint byte thresholds use decoded lengths.

The source also charges the complete serialized size of the original stream when its commit frame and retired IDs exceed the page-based staging estimate. A successful transaction can have retirement records or a commit with zero page images. The reservation covers the raw buffer while a compact candidate is prepared, including those cases. [Fault and budget tests](../benchmarks/phase8-4-native/verification/README.md)

## Full-image anchors and recovery frontier

| Property | Compact envelope |
| --- | --- |
| Page identity and version | The original native record supplies the physical page ID, transaction ID and LSN. The commit supplies the transaction sequence, root ID and retired page IDs. A reused page ID has the version selected by native transaction replay. |
| Base and result | Every result page is serialized in full after decoding. No separate base version or page generation field is needed by this format. Page generation in a physical-delta format would require explicit on-disk validation. |
| Required anchor | Each envelope carries all bytes for every image it contains. The matching native redo record supplies the CRC, and the restored page retains the original page CRC. |
| Transaction boundary | The decoded native commit record identifies its exact page images. An incomplete active shared envelope can be discarded as one tail unit. A corrupt complete required envelope stops recovery. |
| Recovery order | Recover retained segments in inventory order, require contiguous per-shard envelope sequences, and reconstruct each shard projection in that order. Apply complete native transactions newer than the durable data checkpoint in sequence. |
| Reclamation | The same per-shard checkpoint coverage must cover the end of a sealed segment before the durable manifest advances its recovery start. An envelope creates no dependency on a preceding segment. |

Full redo can repair a missing or torn image it covers. Earlier data covered by the checkpoint must satisfy the existing data-file durability and integrity contract. Replaying a fully restored segment again sees the same native byte stream and uses the checkpoint sequence to skip already durable transactions. The outer framing adds no new page, allocator, index or application event replay rules.

## Compatibility and failure cases

The new shared-WAL reader accepts mixed `RLS1` and `RLS2` envelopes in a segment regardless of the writer flag. That flag controls future writes. A reader predating `RLS2` cannot open a retained segment containing it. Revert to an older binary only after exporting and restoring to a compatible root, or after verifying that all retained compact envelopes have been reclaimed. Native logical backups restore through the existing archive path.

Deterministic tests cover mixed frames, exact offsets, bounded decompression, wrong lengths, invalid block types, trailing bytes, torn active and sealed records, ambiguous shared barriers, and reclamation after both shard frontiers checkpoint. The authenticated crash test writes compact records, exits without a close checkpoint, removes or tears data pages, and reopens with the full-page writer enabled. It verifies both tenants' documents, event replay and idempotent retry. These are software fault tests under the existing durability contract. [Durability contracts](DURABILITY_CONTRACTS.md)

In the authenticated 60-second compact screen, the decoded envelope counter equaled the sum of the native WAL frame counters byte for byte. The stored payload was 232,385,798 bytes for a decoded 1,721,999,784 bytes. The codec screen uses repeated text. The benchmark runner also defines varied-text and overflow payload profiles. [Measured format decision](WAL_FORMAT_DECISION.md)

```sh
cargo test --offline --locked -p relay-storage-native --features shared-wal-research shared_wal::
cargo test --offline --locked -p relay-core --features native-shared-wal --test native_shared_wal process_exit
cargo test --offline --locked -p relay-core --features native-shared-wal --test native_shared_wal compact_shared_wal
```

## Physical changed runs

Phase 8.3's standalone `RLDLT001` experiment anchors the first image of a physical page in each segment, then stores changed byte ranges where worthwhile. It verifies the base checksum, per-record and segment checksums, and the original reconstructed native frame. It improves the deterministic overwrite sample by 14.6–23.6%. Enabling physical changed runs in the runtime would also require an explicit page generation or exact base version, bounded streaming anchor retention and checkpoint interruption tests for the new dependency. The experimental runtime instead uses independently decodable envelopes. [Changed-run measurements and reconstruction tests](../benchmarks/phase8-3-native/wal-delta/README.md)
