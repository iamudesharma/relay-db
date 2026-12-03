# Native durability groups

A physical shard owns independent preparation, publication and read snapshots. A durability group owns segment append, the synchronization barrier, and reclamation for the shards named in its layout. The choices below use the same embedded routing and transaction interfaces.

| Runtime option | Physical durability domain |
| --- | --- |
| `NativeDurability::Independent` | One local WAL per shard. This is the native reference configuration. |
| `NativeDurability::Grouped(groups)` | One domain per explicit list of physical shard IDs. Group and member order are persisted. |
| `NativeDurability::Global` | One domain for all physical shards. |

SQLite is the production backend. To create a new experimental grouped root, compile `relay-core` with `native-shared-wal`, set `native_storage = true`, then set `native_durability` and the initial physical count.

```rust
use std::time::Duration;

use relay_core::{NativeDurability, Options};

let mut options = Options::new("./experimental-relay");
options.native_storage = true;
options.initial_shards = 4;
options.native_durability = NativeDurability::Grouped(vec![vec![1, 3], vec![2, 4]]);
options.native_shared_wal.group_delay = Duration::from_micros(100);
```

A shared catalog supports at most 64 physical shards and 32 per domain. Every physical ID must occur exactly once. Reopening requires the same mode, ordered assignments and a present catalog with the matching inventory. Initial shard count can be lower than the persisted inventory, since the complete inventory comes from the layout, and it can never enlarge it. Segment size, retained-byte cap and dwell are runtime limits. Reopen can fail if the previously retained WAL already exceeds the requested cap. The kernel currently supports the integrated layout on Unix.

The embedded default uses opportunistic grouping with zero added dwell, a 16 MiB segment target and a 512 MiB retained-byte cap per shared domain. An explicit shared-domain dwell is bounded at 5 ms. An accepted voice submission ends the current collection window. Independent and grouped roots are opened with independent shard-ordered scheduler workers. Unloading a shared shard releases those runtime workers while the domain keeps its kernel and its configured pager reservation alive. Limits cover staged requests and buffers, and low RSS at small budgets requires cache sizing across all attached shards.

`Database::native_durability_stats` reports shared-domain counters and positions by physical shard ID. `Database::native_shard_diagnostics` reports native shard working sets and I/O. `Database::checkpoint_native_shard` is an explicit trusted-owner operation. Shared group failures are recoverable through reopen, and bounded retention can refuse new writes while checkpointing catches up. [Shared architecture](SHARED_WAL_ARCHITECTURE.md) · [Checkpoint scheduling](CHECKPOINT_SCHEDULING.md)

For the four-shard native latency follow-up, use `NativeDurability::Global` with `initial_shards = 4`, 64 MiB `native_shared_wal.segment_bytes`, and the default 512 MiB retained-WAL cap. The native `Config` uses 1,024 `cache_pages`, 1,024 `dirty_cache_pages` and 48 MiB `checkpoint_bytes`. Set `checkpoint_schedule` to `CheckpointSchedule::foreground_aware(0)` and set its `background_sync` field to `true`. The first sustained comparison uses a 1 ms `native_shared_wal.group_delay`. The repeat uses 5 ms. [Measured configurations and commands](../benchmarks/phase8-3-native/followup/README.md)

## Physical shard screens

The five-second fixed-load and concurrency screens cover 1, 2, 4, 8, 16 and 32 physical shards. At 1,300 offered requests/s, 16 and 32 global shards both recorded 27.26 ms write p99, read p99 under 3 ms and zero refusals. They delivered 8,307.2 and 8,300.8 written rows/s inside the window. The short windows and final drain limit conclusions about sustained capacity.

At 32 shards with four submitters and 200 offered requests/s per shard, the independent and global layouts received 6,400 requests/s. Independent WAL completed 25,715 written rows/s with 1,271 write queue refusals, zero write worker errors and 1,879 ms write p99. Global completed 36,006 written rows/s with two write queue refusals, 740 write worker errors and 671 ms write p99. The corresponding fixed-total screen used one write submitter per shard and 1,300 total offered requests/s. Its independent and global write p99 values were 52.43 ms and 37.75 ms. These settings separate measured offered load and write concurrency caps. [Fixed load](../benchmarks/phase8-3-native/shards.jsonl) · [Fixed total submitters](../benchmarks/phase8-3-native/fixed-total.jsonl) · [Fixed per-shard submitters](../benchmarks/phase8-3-native/fixed-per-shard.jsonl)
