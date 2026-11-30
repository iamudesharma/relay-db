# RelayDB implementation checklist

Check an item when its code, tests and documented guarantees are available.
Record the test command and remaining evidence in [implementation status](IMPLEMENTATION_STATUS.md).
Item identifiers are stable across phases.

## Phase 0 · Correctness contracts

- [x] P0-01. Define identity and routing, atomicity, durability, admission and SQL authorization.
- [x] P0-02. Define fenced sessions, playback and context, cursor/replay, ephemeral event and shard lifecycle contracts.
- [x] P0-03. Define measurable performance targets, acceptance criteria and optional crate boundaries.

## Phase 1 · Database kernel

- [x] P1-01. Embedded runtime and local CLI with one SQLite WAL writer per file, bounded read pools, verified independent writes and shared physical shards.
- [x] P1-02. Exclusive data-directory lock, persistent catalog, strict default, storage startup and unclean-exit recovery tests.
- [x] P1-03. Separate tenant/user/partition/shard identities; authorize partition access; persist placement; migrate legacy tenants without moving their data.
- [x] P1-04. Versioned records, atomic compare-and-swap and stable ID pagination.
- [ ] P1-12. Parameterized partition-scoped structured filters, counts and aggregation.
- [x] P1-05. Commit request fingerprints, successful response metadata and mutations together for partition-scoped idempotency.
- [x] P1-06. Engine-neutral public errors, pin SQLite and verify JSONB, FTS5, authorizer and backup support.
- [x] P1-07. Versioned catalog and shard schema migration from v1 to v2 with fail-closed startup checks.
- [ ] P1-13. JSONB validation, dedicated hot columns, indexes selected by query patterns and timestamp metadata.
- [ ] P1-08. Strict WAL/FULL default, explicit balanced WAL/NORMAL, unsafe disk mode and RAM-only ephemeral profile with distinct semantics.
- [ ] P1-09. Global queued byte budgets, execution budgets/cancellation, disk-full admission and transaction safety when requests time out.
- [x] P1-10. Basic SQLite-backed backup and restore with checksums and an isolated integrity/restore test before irreplaceable data.
- [ ] P1-11. Tenant data deletion and retention rules, controlled schema administration, and diagnostics for corrupted or interrupted migrations.

## Phase 2 · Real-time runtime

- [x] P2-01. Authenticated versioned HTTP/WebSocket commands with connection admission, multiplexing, rate limits, heartbeats, deadlines and graceful shutdown.
- [x] P2-02. Real-time and bulk write lanes, reserved capacity, weighted fairness, per-tenant admission, bounded bulk batches with explicit client-side splitting and hot-tenant admission.
- [x] P2-03. Atomic outbox, event IDs, shard/generation/sequence cursors and replay after commit-before-publish crashes.
- [x] P2-04. Race-free replay-to-live handoff, ring acceleration with SQLite fallback, expiration/RESYNC_REQUIRED, slow-client disconnect and deduplication.
- [x] P2-05. RAM-only TTL, expired-entry eviction, quotas, counters, compare-and-swap, bounded snapshot fan-out, latest-snapshot coalescing and bounded recoverable text appends.
- [x] P2-06. Signed single-use resume tokens, credential expiration and revocation, JWT/API-key policy, roles and collection grants, authorization regression tests and Rust client.
- [x] P2-07. Deterministic load driver, observed queue-wait and event-delivery-age metrics, and runnable two-client chat.
- [x] P2-08. Collection, record, conversation and topic filters; tenant fan-out; durable partition acknowledgements and checkpoints; documented SQL live-query evaluation.

## Phase 3 · Voice coordination

- [x] P3-01. Session coordinator, generation/epoch fences checked at durable mutation boundaries, restart recovery and idempotent interruption.
- [x] P3-02. Provider-neutral cancellation and media adapters, end-to-end stale-frame rejection, and expiring ownership leases.
- [x] P3-03. Playback acknowledgements, alignment-backed heard-text truncation and separately retained original content where required.
- [x] P3-04. Single-hop versioned context, caller-supplied embeddings, context budget semantics and provider calls outside transactions.
- [x] P3-05. Durable tool-call claims and recovery, optional versioned session snapshots, TTL and persisted transcripts/turns.

## Phase 4 · WebRTC and SDKs

- [x] P4-01. Optional authenticated WebRTC DataChannels with signaling, ICE/STUN/TURN, reliability profiles, limits and backpressure.
- [x] P4-02. Rust, Python, JavaScript/TypeScript and Flutter SDK contracts with reconnect and replay; supported native/web transport matrix.
- [x] P4-03. Voice application integration examples with bounded media handling and provider independence; build and test with WebRTC disabled.
- [x] P4-04. Evaluate optional QUIC, Unix sockets, gRPC and binary encoding behind the shared dispatcher once core transports stabilize.

## Phase 5 · AI memory and administration

- [x] P5-01. Tenant/partition-scoped FTS5 plus vector retrieval, metadata filters, exact Float32 baseline and resource-isolated indexing; batch CRUD, dimensions, top-K and distance metrics.
- [x] P5-02. Float16, Int8 and binary comparisons with latency and Recall@K; quantify dimensions, SIMD, cache, RAM, filtering and concurrent load.
- [x] P5-03. Shard lifecycle states, atomic leases, lazy loading, idle unloading, administrative draining and bounded timeout/failure handling.
- [x] P5-04. Tenant rebalancing with drain-copy-verify-cutover, hot-shard monitoring, weighted placement, cursor handling, and no automatic relocation on expansion.
- [x] P5-05. Tiered checkpoints, coordinated backup consistency, restore verification, online migrations and graceful maintenance mode.
- [x] P5-06. Management and audit capabilities for shards, retention/deletion, roles, backups and tenant-wide fan-out reads. Cover config file/env/CLI overrides, status, metrics, resource limits, doctor and admin commands.

[Phase 5 implementation and verification](IMPLEMENTATION_STATUS.md#phase-5--ai-memory-and-administration-complete)

## Phase 6 · Production hardening

- [x] P6-01. Fault injection for process death, disk-full, checkpoints, corruption, migrations, backup/restore and retry safety.
- [x] P6-02. TLS, credential and permission review, fuzzing and property-based verification; measure resource exhaustion and recovery.
- [x] P6-03. Sustained concurrent bulk, real-time, vector, checkpoint, reconnect and fan-out benchmarks with p50/p95/p99, throughput, errors, RAM and disk.
- [ ] P6-04. Validate Linux/macOS/Windows, packaging, documentation, release binaries and production readiness.
  - [x] Verify and package local macOS arm64 and Linux arm64 builds.
  - [ ] Run the hosted matrix, including native Windows, and verify the target deployment.

[Phase 6 verification and remaining release gates](docs/PHASE6.md)

## Phase 7 · Native Rust storage research

- [x] P7-01. Evaluate native engines on transactions, parity, durability, operational tooling, licensing and production maturity.
- [x] P7-02. Prototype only after SQLite baseline verification; keep optional transport and storage research independent of MVP delivery.

[Phase 7 decision, prototype and verification](docs/PHASE7.md)

## Phase 7.1 · Storage optimization and multi-shard benchmarking

- [x] Record the legacy redb flush contribution and add matched engine-native
  schemas and phase timings.
- [x] Add paired direct batch runs for nine transaction sizes and an
  isolated bulk batch cap that drains available work without a fill timer.
- [x] Add fixed-duration open-loop arrivals, shared timing, queue refusals and
  separate read/write metrics. Run both engines for 60 and 300 seconds on the
  matched four-shard workload.
- [x] Exercise 1, 2, 4, 8, 16 and 32 physical shards per engine and screen every
  workload ratio across uniform, hot-key and skewed-tenant traffic.
- [x] Run the embedded RelayDB benchmark and synthetic lifecycles through
  10,000 clients in two independent sweeps.
- [x] Add native storage-capacity fault cases and write down the partition
  storage policy and transaction boundary.
- [ ] Repeat the full 60/300-second matrix at multiple offered rates and validate
  the latency/throughput knee using an explicit service objective.
- [ ] Repeat the five-minute and simulated voice cases on a dedicated host.
  Vary database admission in the voice case and measure transports separately.
- [ ] Measure SQLite's dedicated sync timings and distinguish process I/O from
  device-wide bandwidth.
- [ ] Qualify a redb adapter through the same RelayDB runtime, including storage
  capability detection, cross-engine admission tests and backup migration.
- [ ] Exercise the two durable engines with real filesystem exhaustion and
  physical power-loss testing on the target deployment hardware.

[Phase 7.1 coverage and raw results](docs/PHASE7_OPTIMIZATION.md)

## Phase 7.2 · Latency, concurrency and storage kernel optimization

- [x] P7.2-01. Coalesce already-queued document transactions into one durable
  SQLite commit, with per-request atomicity, bounded batch size, and
  individual replay when a request fails.
- [x] P7.2-02. Remove authentication and read-admission scheduling overhead:
  bounded token-route cache with revocation invalidation, bounded worker-slot
  waits, and a lock/notification-free active-shard lease fast path.
- [x] P7.2-03. Reduce SQLite transaction work: prepared-statement cache,
  one revision bump per batch, retention pruning bounded by evicted events,
  and no serialize/parse round trip for mutations, memory, or voice requests.
- [x] P7.2-04. Add a voice priority lane and a reserved voice admission budget
  so background document and bulk writes cannot block or reject voice turns.
- [x] P7.2-05. Add embedded-runtime concurrency, sustained, shard-count and
  voice-isolation cases and record before/after results.
- [x] P7.2-06. Measure and reject `mmap_size` and `wal_autocheckpoint` changes
  that did not improve the latency objective.
- [ ] P7.2-07. Repeat the sustained and voice matrices on a dedicated host and
  on Linux, and measure device-wide bandwidth alongside process I/O.
- [ ] P7.2-08. Qualify group commit through a redb runtime adapter and rerun the
  full ratio/distribution/shard cross-product.
- [ ] P7.2-09. Evaluate bounded background checkpointing and native I/O hints
  (`io_uring`, `F_NOCACHE`) under a dedicated device-bandwidth measurement.

[Phase 7.2 optimization and raw results](docs/PHASE7_2.md)

## Phase 8 · Parallel native Rust storage kernel

- [x] P8-01. Define the page format, WAL record contract, recovery ordering,
  snapshot and free-page invariants, and storage format version.
- [x] P8-02. Implement positioned native file I/O, checksummed pages, dual
  metadata copies, a persisted free-list chain and a bounded page cache.
- [x] P8-03. Implement the append-only WAL, crash recovery, torn-tail
  truncation, free-delta resolution and checkpoint reset.
- [x] P8-04. Implement coalesced group commit with independent transaction
  results, bounded batch limits, real-time priority and per-tenant fairness.
- [x] P8-05. Implement a persistent copy-on-write B+tree with ordered range
  scans, point lookups, inserts, deletes and transactions.
- [x] P8-06. Implement concurrent read snapshots, page retirement and
  snapshot-safe reclamation.
- [x] P8-07. Implement transactional preconditions for atomic compare-and-swap
  and idempotency-key insertion.
- [x] P8-08. Integrate documents, ordered lists, idempotency and durable events
  through the RelayDB storage traits behind an optional feature.
- [ ] Add general transactional secondary-index and query parity.
- [x] P8-09. Add deterministic, property-based, fault-injection and
  process-termination tests.
- [x] P8-10. Benchmark SQLite, redb and Native on equivalent durable
  key/value workloads, group commit, tail isolation, recovery and shards.
- [x] P8-11. Add overflow pages for values above one page and support the full
  32 KiB RelayDB document limit through the Phase 8.1 native layout.
- [ ] P8-12. Add online compaction and underfull-page merging.
- [x] P8-13a. Expose an opt-in document backend in the embedded runtime.
- [ ] P8-13b. Implement native voice, memory and SQL surfaces.
- [ ] P8-14. Validate Linux and Windows, physical power loss, encryption and
  large-database recovery.

[Phase 8 kernel, contracts and measurements](docs/NATIVE_STORAGE.md)

### Phase 8 follow-up verification

- [x] Capture the optimized Phase 7.2 baseline with raw-artifact digests.
- [x] Guard pinned snapshots against rejected-write reclamation.
- [x] Preserve complete corrupt WAL records and order checkpoint publication.
- [x] Lock file-backed shards and verify ambiguous commits in a deterministic
  volatile/durable filesystem simulation.
- [x] Materialize equivalent raw read results and record native WAL barriers.
- [ ] Add an instrumented sector-level fault matrix and directory lifecycle
  barriers, verified backup and restore, and bounded replay after long soaks.
- [ ] Measure nonzero group windows and datasets beyond RAM.
- [ ] Qualify supported native workloads against the optimized Phase 7.2
  embedded SQLite runtime before evaluating production promotion.

## Phase 8.1 · Native performance and durability

- [x] Profile resident and file-path reads and reproduce the Phase 8 baseline.
- [x] Protect internal-page residency, elide absent-delete page images and
  reduce page/WAL copies. Measure the right-edge and checksum optimizations.
- [x] Screen native group windows and client counts, account for successful
  WAL and data syncs, and execute a 60/300-second fixed-rate shard case.
- [x] Add shared cache/input reservations, snapshot backpressure and bounded
  format-v2 overflow values. Verify a bounded scan over 9.18 GB of payload.
- [x] Verify a single-shard logical backup and restore. Run the isolated
  shared-WAL synchronization and recovery experiment.
- [x] Route the embedded document and replay path through an explicit
  native-layout option. Verify same-request mutation order and rollback.
- [ ] Deliver native voice, general secondary indexes and catalog-wide
  administration and backups.
- [ ] Make approved runtime groups share native barriers and qualify
  sustainable embedded throughput and p99 against optimized SQLite.
- [ ] Bound total memory beyond cache and input reservations, qualify
  physical recovery, and run controlled cross-platform I/O comparisons.
- [ ] Add shared-WAL checkpoint frontiers, retention and live shard
  publication only if the integrated experiments justify them.

[Phase 8.1 milestone evidence](docs/PHASE8_1.md).

## Phase 8.2 · Runtime acceleration

- [x] Connect approved runtime scheduler groups to the native committer.
- [x] Verify same-partition predecessors, isolated failures, idempotent replay,
  distinct outbox records and an ambiguous WAL barrier.
- [x] Add measured scheduler and WAL group counters and a concurrent
  open-loop runtime variant alongside the exact Phase 8.1 replay.
- [x] Add feature-gated typed unique and non-unique secondary index primitives.
- [ ] Qualify the latency and admission targets on a dedicated host with
  repeated sustained comparisons and correlated read dispatch spans.
- [ ] Complete runtime index definitions, rebuild, verification and query plans.
- [ ] Complete native voice and memory, catalog-wide backup and RSS bounds.
- [ ] Qualify integrated shared WAL publication, retention and recovery.
- [ ] Build and benchmark authenticated graph and exact-vector foundations.

[Phase 8.2 results](docs/PHASE8_2.md).
