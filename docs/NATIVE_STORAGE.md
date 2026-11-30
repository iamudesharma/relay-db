# RelayDB Native storage kernel · Phase 8 reference

`relay-storage-native` is the parallel native Rust storage track. It is an
experimental engine, not the production default. SQLite remains the production
backend; redb remains the research backend in `experiments/native-storage`.
The native crate is a workspace member and can be enabled in `relay-core` with
the optional `native-storage` feature.

This document records the Phase 8 implementation and historical results.
See [Phase 8.1](PHASE8_1.md) for the format v2 changes and the current
experimental runtime.

The goal is a self-contained kernel that combines WAL-oriented durable writes,
copy-on-write indexed retrieval and RelayDB-specific real-time admission. The
first implementation covers a durable ordered key/value store, batch
transactions, persistent B+tree indexes and concurrent read snapshots. It does
not yet implement SQL, voice or vector memory.

## Format and invariants

The data file is an array of 4096-byte pages. Every page starts with a 40-byte
header and ends with reachable cell payloads addressed by a slotted offset
array. The checksum is CRC-32C over the whole page with the checksum field
zeroed.

| Page kind | Purpose |
| --- | --- |
| `Meta` | Two alternating copies at pages 0 and 1. `generation`, root page, commit sequence, WAL base, free-list head, next page id and format version. Both copies are written on every checkpoint. |
| `FreeList` | A chain of pages containing reusable page ids. Written at checkpoint. |
| `Leaf` | Ordered keys and inline values. |
| `Internal` | Ordered separator keys and child page ids. |

Invariants:

1. A page image is immutable after it is published. A writer clones every page
   on its root-to-leaf path, allocates new page ids and publishes a new root.
2. A page id is reused only after every snapshot that could reach it has been
   dropped. Safe pages are those freed by commit `T` when the oldest active
   snapshot is at least `T`.
3. A commit is acknowledged only after its page records and commit record are
   in the WAL and the WAL has completed a full `sync_all`.
4. The format version is stored in both metadata copies. A mismatch or a failed
   metadata checksum is a startup error; the other copy is used when exactly one
   copy is invalid.
5. The logical commit sequence is dense and increasing. Recovery rejects a gap
   in WAL commits instead of silently discarding history.
6. Values and keys must fit in one leaf cell (about 3.8 KiB after headers). A
   larger request fails before any page is published. Overflow pages and 32 KiB
   document bodies are a follow-up, not a silent truncation.

## Write path

One committer thread serializes write transactions. Callers enqueue a batch and
block until its own result is published. The committer:

1. Drains already-queued work within configured limits. It never waits for a
   filler; a group is whatever is available.
2. Applies each batch to the tentative root, cloning only the pages it touches.
   `WriteBatch::expect` conditions are evaluated against the group's tentative
   state before that batch's writes, which gives atomic compare-and-swap and
   idempotency-key insertion.
3. Appends page records for every staged transaction, writes the page images,
   appends independent commit records, and performs one WAL `write_at` followed
   by one `sync_all`.
4. Publishes each transaction's root and sequence in order, moves its retired
   pages into the pending-free set, and returns each caller's own result.

A batch that fails validation or a precondition does not abort sibling batches
in the same group. Its pages are discarded and reclaimed before the group
commits. If the WAL write or sync fails, every staged transaction fails and the
engine is poisoned; acknowledged data is never reported as successful.

Queue controls:

| Control | Default | Meaning |
| --- | ---: | --- |
| `max_group_entries` | 32 | Transactions per durable group. |
| `max_group_bytes` | 2 MiB | Estimated payload cap per group. |
| `max_queue` | 512 | Total pending transactions. |
| `per_tenant_queue` | 128 | Pending transactions per tenant. |
| `per_tenant_group` | 4 | Entries one tenant may contribute to a group. |
| `checkpoint_bytes` | 16 MiB | WAL size that triggers a checkpoint. |
| `checkpoint_transactions` | 8192 | Commit count that triggers a checkpoint. |
| `cache_pages` | 4096 | 16 MiB page cache budget. |

Priority order is `Voice > Realtime > Bulk`; within a lane the queue is FIFO
subject to the per-tenant group cap. This is the same admission shape as the
production writer, with a native durability barrier shared by the whole group.

## Snapshots and reclamation

`Engine::snapshot()` captures the current root and sequence and registers the
sequence in the engine. Its reads never take a writer lock and never observe a
later root. Dropping a snapshot advances the oldest active sequence; pending
frees at or below that sequence move to the reusable list. Checkpoint persists
the reusable list and advances the metadata root.

A range scan descends child ranges in order and prunes children whose separator
interval cannot intersect the requested bounds. Point reads are one page path
from the cached root.

## WAL and recovery

Each WAL record has a 32-byte header (payload length, CRC-32C, kind, transaction
id, LSN) and a payload. Page records contain a page id and a full checksummed
page image. Commit records contain the commit sequence, new root and retired
page ids.

Recovery:

1. Select the valid metadata copy with the highest generation.
2. Scan WAL records and stop at a physically incomplete trailing frame.
   Reject a complete checksum-invalid frame and preserve the WAL for inspection.
3. Stage page records by transaction. Apply a commit only when its sequence is
   greater than the checkpointed sequence and exactly the next sequence.
4. Resolve retired pages in commit order: a page freed by an earlier commit is
   removed from the free set if a later commit reallocates it, and pages written
   by replayed commits are removed from the checkpoint's older free list.
5. Synchronize the page file, write and synchronize a fresh free-list chain,
   publish and synchronize metadata, then reset the WAL.

The crash tests cover a killed process, torn WAL tails, torn page writes,
injected sync failure, disk-full write failure, interrupted checkpoint,
corrupted data pages and one corrupted metadata copy. A sync failure poisons the
engine; a later reopen either sees the complete WAL commit (durable but
unacknowledged) or discards the incomplete tail.

## RelayDB adapter

`relay-core` exposes `NativeShard` when built with:

```sh
cargo test -p relay-core --features native-storage
```

The adapter stores documents, revision counters, idempotency receipts and
durable change events in one native keyspace. A partition transaction writes
the document mutation, secondary-index entries, the outbox event and its
retention update in one native batch. Compare-and-swap is enforced with native
`expect` conditions, and concurrent losers retry, then return
`VersionConflict`. Event cursors carry the shard generation and a SHA-256 stream
id compatible with the SQLite event model.

Implemented adapter surfaces: document get/list (ordered, after-id), atomic
insert/update/upsert/compare-and-swap/delete, idempotency, event replay/head,
checkpoint. Voice, vector memory and SQL return an explicit unsupported error.
The adapter is not selectable through `Database::open` yet; SQLite remains the
runtime default.

## Correctness tests

```sh
cargo test -p relay-storage-native --release
cargo test -p relay-core --features native-storage --release
```

The native crate has 26 tests across:

- CRUD, ordered ranges, deletes, reopen, sequence continuity.
- Group commit with independent results, conditional single-winner races and a
  rejected batch that does not abort its group.
- Snapshot stability across commits and checkpoints while readers are active.
- Randomized property tests against `BTreeMap` after every commit and reopen.
- A secondary-index consistency test over randomized document updates.
- Recovery: killed process, torn WAL tail, torn page image, sync failure,
  disk-full failure, interrupted checkpoint, corrupted metadata copy,
  corrupted data page and free-page reuse.
- Idempotent replay and event cursor/filter behavior through the RelayDB
  adapter.

## Three-engine measurements

Host: Apple M1, 8 GiB RAM, macOS 27.0.1, Rust 1.95.0, SQLite 3.54.1, redb
5.0.0, internal Apple SSD, scratch under `/private/tmp`. The machine was also
used for development during the run.

The lab gives every engine the same 384-byte value, ordered key/value table,
8 MiB cache target and strongest local sync. SQLite is explicitly configured
with `synchronous=FULL`, `fullfsync=ON` and `checkpoint_fullfsync=ON` because
native `sync_all` and redb's file backend request `F_FULLFSYNC` on macOS.
Production SQLite leaves `fullfsync` off and therefore has a weaker sync class
and lower single-commit latency; native was not weakened to match it.

`compare 5000 500`:

| Workload | SQLite | redb | Native |
| --- | ---: | ---: | ---: |
| Single durable commit p50 / p99 | 4.00 / 7.98 ms | 4.96 / 5.89 ms | 4.03 / 5.88 ms |
| Single commits/s | 242 | 212 | 236 |
| 32-row commit p50 / rows/s | 4.99 ms / 6,491 | 4.99 ms / 6,326 | 4.99 ms / 6,485 |
| Point read p50 / QPS | 10.1 µs / 97k | 3.9 µs / 226k | 2.5 µs / 342k |
| Ordered 100-row range p50 | 96.5 µs | 13.1 µs | 54.7 µs |
| 32-row delete p50 / p99 | 4.01 / 5.03 ms | 5.01 / 5.89 ms | 4.98 / 6.04 ms |
| File bytes / logical | 3.31× | 2.20× | 8.61× |

`group ENGINE 8 500` (eight concurrent single-record submitters, same durable
class):

| Engine | Commits/s | p50 | p99 |
| --- | ---: | ---: | ---: |
| SQLite | 248 | 3.99 ms | 6.06 ms |
| redb | 226 | 4.12 ms | 7.18 ms |
| Native | 952 | 8.93 ms | 13.99 ms |

Native group commit trades per-request latency for a shared durability barrier:
roughly four times the throughput, with each request waiting for its group's
single `F_FULLFSYNC`. A single caller still pays one sync per commit (4.03 ms).
Bounded group size and priority lanes keep the tail bounded; there is no fill
timer.

`voice ENGINE 4 100` (four saturating 32-row bulk writers plus one voice-class
single-record writer):

| Engine | Voice p50 | Voice p99 |
| --- | ---: | ---: |
| SQLite | 3.97 ms | 16.73 s |
| redb | 4.03 ms | 17.1 ms |
| Native | 5.97 ms | 13.0 ms |

Native's `Voice` lane and per-group tenant cap keep a real-time commit near the
durability floor instead of behind an unbounded bulk queue. SQLite's single
writer mutex showed severe starvation in this closed-loop harness.

Crash recovery from a killed process after 1,000 durable rows (open plus full
verification):

| Engine | Reopen and verify |
| --- | ---: |
| SQLite | 1.86 ms |
| redb | 17.9 ms |
| Native | 18.2 ms |

Native recovery includes WAL replay, a fresh checkpoint and verification of
every row. Recovery is correctness-first; incremental replay and a bounded
checkpoint are follow-ups.

`shards ENGINE SHARDS 4 200` (four submitters per physical shard):

| Shards | SQLite commits/s | redb commits/s | Native commits/s | Native p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 241 | 240 | 460 | 11.0 ms |
| 2 | 253 | 207 | 520 | 21.0 ms |
| 4 | 296 | 270 | 597 | 41.0 ms |

On this single SSD, additional shards mostly add concurrent `F_FULLFSYNC`
traffic; aggregate throughput rises slowly while per-commit latency grows. This
matches the Phase 7.2 shard result and is why shard count remains a workload
and device decision rather than a fixed default.

Raw JSON Lines: [native benchmark capture](benchmarks/phase8-native-m1.jsonl).
The native file amplification includes both the data file and the WAL and
retains copy-on-write history because online compaction is not implemented yet.

## Reproduction

```sh
cargo build --locked --release --manifest-path experiments/native-storage/Cargo.toml --example native_lab
lab=experiments/native-storage/target/release/examples/native_lab
TMPDIR=/private/tmp "$lab" compare 5000 500
TMPDIR=/private/tmp "$lab" group native 8 500
TMPDIR=/private/tmp "$lab" voice native 4 100
TMPDIR=/private/tmp "$lab" recover native 1000
TMPDIR=/private/tmp "$lab" shards native 2 4 200
```

## Limitations and next steps

- Values are inline and bounded by one page. Overflow chains and 32 KiB
  document bodies are not implemented.
- The B+tree does not merge underfull pages. Space is reclaimed at the page
  level through copy-on-write retirement; a compacting checkpoint is future
  work.
- JSON/structured query, vector memory, voice state and SQL are absent from the
  native adapter. The runtime backend selector is not exposed.
- Recovery replays from the last checkpoint. There is no incremental or
  parallel recovery yet.
- Encryption, device power-loss testing, Linux/Windows validation and
  large-database stress tests remain open.
- File-based engine opens lock the data handle. The lock stays held through
  surviving snapshots. Injected VFS handles require caller-owned exclusivity.
- The native engine must not become the production default until those
  correctness and recovery gaps are closed.

See the [Phase 8 milestone index](PHASE8.md) and
[updated benchmark methodology](native/BENCHMARKS.md) for the current evidence.
