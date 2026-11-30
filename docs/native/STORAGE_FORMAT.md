# Storage formats v1 and v2

A shard uses a data file and a sibling with suffix `-wal`. Pages are 4,096
bytes, aligned at a page ID times 4,096. Page IDs are little-endian u32.
IDs 0 and 1 are metadata, and page ID 0 also represents an absent root in
metadata. The 40-byte header contains the magic integer 0x524c4e50, type,
level, slot bounds, links or child metadata, sequence and CRC-32C. The
checksum covers the page with its checksum field zeroed. The workspace
uses the Rust `crc` crate for the existing Castagnoli encoding. Page kinds 1–4
are metadata, freelist, leaf and internal. Version 2 adds page kind 5 for
overflow chunks. Its leaf length high bit distinguishes a head page ID
from inline bytes. Normal checkpoints convert metadata from v1 to v2.

Metadata stores format version, page size, generation, root, sequence, WAL
base, next page and freelist head. The adapter keeps its event generation
in a reserved tree key. Format v1 has no standalone database UUID or shard
ID in the WAL header. Preserve both files together and use explicit
migration if the experimental format changes. Keys and small values share one slotted cell. Values above 1 KiB use a
checksummed chain, with a 64 KiB logical value limit. [WAL framing](WAL.md).
