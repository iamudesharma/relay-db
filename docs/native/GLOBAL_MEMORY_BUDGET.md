# Native memory admission

Embedded native databases create a shared 1 GiB admission budget in `Options::new`. All lazy-loaded shards use the same `Arc<MemoryBudget>` from `Options::native_config`. The default native runtime allows 4,096 clean cache slots and 1,024 dirty slots per open shard. Raw `Engine::open` retains the existing write-through configuration. Hosts of raw engines can set an explicit budget in `Config`. `Database::native_memory_usage` returns capacity, currently reserved bytes and peak reserved bytes.

| Allocation | Accounting lifetime |
| --- | --- |
| Pager and dirty buffers | Configured slots reserve page images, cache-table allowances and bounded contiguous-flush scratch before opening. Surviving snapshots retain the pager. |
| Allocation and retirement lists | A charge per physical page ID covers allocator and checkpoint bookkeeping. Retirements remain ordered by commit sequence. The oldest snapshot determines when IDs can be reused. |
| Snapshot registry | The currently published generation has a reservation. All snapshots of a generation share it, and an old generation keeps its charge until its final snapshot drops. |
| COW transaction, overlay and local WAL | Growth is charged per allocated COW page before the pager assigns its ID. The reservation covers the page, overlay references and serialized WAL staging through commit or rejection. A budgeted WAL releases its staging allocation after the barrier. |
| Recovery | Opening validates the log with one reusable frame. Replay tracks charged file offsets for outstanding transaction images and reads each committed image directly into the pager. The same budget can recover a log spanning many groups. |
| Shared-log domain | The optional coordinator reserves its bounded staging envelope. Independent shard data and pinned versions retain their own charges. |
| Worker state | Each loaded embedded shard reserves reader and writer control storage and queue slots. Thread stacks are measured in process RSS. |
| Native requests | Kernel batches include retained key/value capacities. The runtime bounds document, voice and memory payloads and charges queued owned allocations. Prepared callbacks have a declared maximum and the committer checks the returned batch. |
| Reads and responses | Point materialization reserves the actual value size. Range construction charges accumulated key and value bytes. `Snapshot::range_charged` hands the reservation to the adapter along with its rows. Adapters reserve decode and traversal scratch separately. |
| Subscribers | Ephemeral values retain their charge in the broadcast ring as long as a reference survives. Subscriptions charge channel storage. Voice gates and buffered frames have separate lifetimes and share the native runtime budget. Live frames stay outside durable storage. |
| Secondary indexes, graph and vectors | Build and verification pages, pinned scans, bounded traversal and exact top-K searches use the same reservation interface. The public APIs limit result sizes and concurrency. |

Reservations fail before the associated allocation or return an explicit overload result. The kernel can reject new writes at the snapshot-retirement limit. Existing snapshots keep their contents. Arbitrary host-supplied preparation callbacks must honor their declared working set. The accounting boundary ends when ownership of a response transfers to the caller.

Budget counters describe application admission. Allocator size classes, thread stacks, SQLite's catalog, OS file cache and memory retained by callers have different lifetimes. Qualification records child peak RSS and configured/reserved/peak budget independently. A process-wide RSS ceiling requires deployment-level measurement.

During the four-shard, 800 requests/s ten-minute run, native reserved up to 135,988,883 bytes against its 1 GiB budget. The native process reached 440,107,008 bytes RSS. The paired SQLite process reached 16,056,320 bytes RSS. Qualification uses these process figures when comparing memory with SQLite. [Ten-minute capture](../benchmarks/phase8-2-native/final-soak.jsonl)

The pressure tests exercise spare-capacity input, multiple readers of a 64 KiB value, replacement under a live snapshot, cancellation-free reservation release, and a range rejected while a single point read still fits. The beyond-RAM random fixture and runtime captures report resident memory separately. [Kernel pressure tests](../../crates/relay-storage-native/tests/phase81.rs) · [Benchmark captures](../benchmarks/phase8-2-native/)
