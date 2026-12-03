# Overflow storage and amplification

The v2 leaf stores the logical length and head page ID for values above 1 KiB. A 64 KiB value occupies 17 checksummed overflow pages of 4 KiB each. The native transaction logs those images along with its tree modifications. Replacing a value retires its previous chain at the commit sequence. A live snapshot keeps that chain readable until its last reader releases it.

`Snapshot::copy_value_to` accepts a Rust `Write` sink and returns the number of bytes, or `None` for a missing key. It walks the same validated immutable chain as the ordinary materializing read and passes each chunk directly to the sink. A caller can stream to a digest or file or reuse a destination buffer. A sink or validation failure can leave a prefix in that destination. Random reads that need an owned result can continue to use `get`. The streaming walk uses scan-mode page admission to protect hot cache entries. The regression test holds an old snapshot across replacement, streams the complete old value, exercises a failing sink and reads the new inline value.

## Random replacements

`overflow_random ROWS OPERATIONS SEED` writes fixed-width keys in 16-row transactions, captures separate WAL and data byte counts by page type, checkpoints, closes and starts a fresh engine with an 8 MiB pager. A fixed 64-bit PRNG selects lookup keys uniformly across the full keyspace. Every read compares all 65,536 bytes to its generating version. Every fourth lookup replaces the value while holding its previous snapshot and checks the old bytes. A final reopen checks every distinct replaced key against its expected last version. The process owns its temporary files and removes them after verification. This procedure exercises random replacements and random reads. File-level byte counts describe the database’s writes at its VFS boundary. Filesystem, OS-cache and device-level traffic are separate.

A 256-row, 128-lookup screen repeated three times per read mode compared the owned result with streaming into a reusable buffer. Median trial-level p50/p95/p99 were 62/133/173 µs for owned reads and 51/164/374 µs for streaming. The median random-phase data bytes read were 7,614,464 and 10,608,640 respectively. The host was simultaneously running the beyond-RAM workload and other builds. Streaming reduced caller allocation but did not improve the observed tail on this fixture. The separate scalar CRC-32C microbenchmark measured a median 1.53 µs per 4 KiB page across six trials using the kernel's slicing-by-16 table and segmented checksum input. Integrated page decoding also validates layout. [Streaming and CRC measurements](../benchmarks/phase8-2-native/durability/overflow-stream-screen.jsonl) · [Fingerprints and timing](../benchmarks/phase8-2-native/durability/overflow-stream-run.json)

Each seeded maximum-size value copies its payload into overflow cells once and places those full page images in the redo stream. Both the data file and WAL must carry enough bytes for their respective publication and recovery roles. The per-page checksum field occupies four bytes (0.098% of page size). The remaining headers and partly filled last chunk further amplify stored bytes. Large extents or vector-specific blocks could remove some framing and I/O calls. The present measurements retain format v2, logical WAL recovery and snapshot-safe reclamation. A device endurance comparison or a quantified extent-layout improvement would require separate physical-media measurements.

[Phase 8.1 sequential results](../benchmarks/phase8-1-native/beyond-ram-m1.json) · [Phase 8.2 reproduction](../benchmarks/phase8-2-native/durability/README.md)

## Dataset larger than installed RAM

The 270,000-row seed wrote 17,694,720,000 logical payload bytes on a machine with 17,179,869,184 bytes of physical RAM and an 8 MiB pager. Seeding took 1,518.26 seconds and the checkpointed file occupied 18,806,730,752 logical file bytes (1.063× payload). The database issued 19,017,207,808 data-file bytes and 19,171,387,124 WAL bytes, or **2.158× combined backend write amplification**. Concurrent workspace builds and tests were active on the same APFS volume. The independent files and device conditions differ from Phase 8.1. [Raw workload](../benchmarks/phase8-2-native/durability/overflow-random.jsonl) · [Host and executable](../benchmarks/phase8-2-native/durability/overflow-host.json)

| Data-file component | Pages written | Bytes written |
| --- | ---: | ---: |
| Overflow | 4,590,000 | 18,800,640,000 |
| B+tree leaf | 18,342 | 75,128,832 |
| B+tree internal | 31,151 | 127,594,496 |
| Metadata, including initialization/checkpoint | 2,254 | 9,232,384 |
| Allocation free list | 1,126 | 4,612,096 |
| **Total** | **4,642,873** | **19,017,207,808** |

The 16-record seed batches issued 16,875 native commits, 3,379 data-file syncs and 18,001 WAL syncs including resets. WAL framing can be reconciled exactly for this single-writer, write-through fixture. Its 4,639,493 tree/overflow page images account for 19,003,363,328 bytes, page IDs for 18,557,972 bytes, record headers for 149,003,776 bytes and commit payloads for 462,048 bytes, including 192,048 bytes of retired page IDs. No secondary index was declared for this workload. Allocation and tree metadata form a small share of the total. Retaining full payload-bearing pages in both the WAL and the data file explains most of the measured amplification.

The random phase completed 16,000 fully checked lookups and 4,000 replacements in 85.61 seconds. The snapshot-acquisition-plus-read p50/p95/p99 were 0.777/4.763/20.028 ms. Every replacement also checked the held snapshot immediately after committing, and all 3,977 distinct updated records matched their expected final versions after reopening. The random phase read 1,175,732,224 data-file bytes and wrote 327,925,760 data-file plus 331,072,000 WAL bytes. The full run took 1,611.36 seconds wall time, 28.02 seconds user CPU and 61.74 seconds system CPU.

The largest of 182 process-RSS samples was **16,171,008 bytes**. Sampling started during seeding and ran at five-second intervals through final verification. This is a sampled lower bound on lifetime peak RSS. The process pager budget was 8,388,608 bytes. OS file-cache residency is outside both numbers. The timing wrapper could obtain CPU and wall times but the sandbox denied its final `kern.clockrate` query, so it exited 1 after the benchmark emitted the successful reopen record. [RSS samples](../benchmarks/phase8-2-native/durability/overflow-rss.json) · [Timing wrapper output](../benchmarks/phase8-2-native/durability/overflow-resource.txt)
