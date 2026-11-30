# Known limitations

- Embedded native document shards are opt-in. Native SQL, voice, vector
  memory, coordinated maintenance and general secondary indexes remain open.
- The shared budget accounts for configured cache capacity and queued
  input estimates. Total process RSS remains outside the admission contract.
- Values use a 64 KiB cap. Background checkpointing, allocator compaction,
  and a page-size and occupancy study remain open.
- The single-shard archive preserves keys and values. Catalog-aware
  multi-shard publication and interrupted restore cleanup are open.
- File checksum verification detects corruption. A lost required WAL
  cannot be reconstructed from checksums.
- The experimental shared WAL operates on tagged opaque records.
  It has no provision for full shard publication or safe reclamation.
- Physical power-loss validation and Linux and Windows qualification
  remain open.
