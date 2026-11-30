# Write-ahead log

Format v1 uses 32-byte record headers. Little-endian fields store payload
length, CRC-32C, kind, transaction ID and LSN. Reserved bytes are zero.
The checksum covers header bytes 8–31 and the payload. The WAL byte offset
is the recovery position. Commit sequence is the durable logical ordering.
The LSN is local to the WAL writer lifetime and is not a public cursor.

A page frame holds a u32 page ID and a full page image. A commit frame
holds a u64 sequence, u32 root, retired-page count and u32 page IDs.
The writer and reader share a finite frame-size limit. Groups append all
page images before their independently recoverable commit records.
WAL synchronization precedes visibility and acknowledgments.
[Recovery policy](RECOVERY.md).

Format v1 has no independent header checksum for the length field. The
incomplete-tail decision assumes a sequential short write. Arbitrary
length-field corruption and sector reordering require a stronger format
and failure model before production qualification.
