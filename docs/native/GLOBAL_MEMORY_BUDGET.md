# Shared memory budget

Native kernel hosts can supply the same `Arc<MemoryBudget>` to multiple
shards. Opening a shard reserves its configured page slots. A surviving
snapshot retains that reservation after shutdown. A submitted batch reserves
its estimated input bytes until commit or rejection. Queue entries and
pending bytes also have per-shard caps. Commit staging rejects entries whose
page retirements would exceed the configured snapshot-retention threshold.

This API accounts for selected resources, not complete RSS. Allocator
metadata, derived B+tree images, WAL staging capacity, materialized results,
and OS page cache have no common allocator accounting. Embedded runtime
native shards currently use their default cache configuration. A global
runtime resource policy remains open. The external-drive probe verified a
9.18 GB logical dataset with an 8 MiB pager. Peak process RSS was 22.45 MB
in that workload. This demonstrates the bounded streaming scan, while
mixed workloads and full heap accounting remain open.
[Beyond-RAM capture](../benchmarks/phase8-1-native/beyond-ram-m1.json).

Phase 8.2 prepared requests declare an estimated encoded-byte cap, enter
the existing bounded queue and keep any configured global reservation
until their outcome. The committer rejects a prepared batch exceeding
that cap. This does not account for the whole process heap or for all
overlay and WAL staging allocations.
