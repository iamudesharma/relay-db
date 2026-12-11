# RelayDB implementation checklist

Check an item when its code, tests and documented guarantees are available.
Record the test command and remaining evidence in [implementation status](IMPLEMENTATION_STATUS.md).
Item identifiers are stable across phases.

Phase 15 audits the open items below with six evidence states. A checked item has code and local verification for its stated scope. An open item is labeled **Implemented but qualification pending**, **Partially implemented**, **Not implemented**, **Deferred research**, or **Blocked by hardware or deployment prerequisites**. Checked audit subtasks are **Implemented and verified**. Historical captures stay with their original phases. The [production acceptance gates](docs/PRODUCTION_READINESS.md) define the current tests for repeated qualification work.

Iteration 13 tracks the optional Native preparation and writer policies, bounded verification, representative retrieval and durable agent execution. The evidence records which workload and release gates completed. [Iteration 13 evidence](docs/benchmarks/phase16-parallel-iteration13/README.md)

Iteration 14 adds WAL timelines, actual writer wait instrumentation and
opt-in declarative execution. Local evidence tracks regression coverage,
retrieval scale, Voice Duplex integration and remaining qualification gates.
[Iteration 14 evidence](docs/benchmarks/phase16-parallel-iteration14/README.md)

## Phase 0 · Correctness contracts

- [x] P0-01. Define identity and routing, atomicity, durability, admission and SQL authorization.
- [x] P0-02. Define fenced sessions, playback and context, cursor/replay, ephemeral event and shard lifecycle contracts.
- [x] P0-03. Define measurable performance targets, acceptance criteria and optional crate boundaries.

## Phase 1 · Database kernel

- [x] P1-01. Embedded runtime and local CLI with one SQLite WAL writer per file, bounded read pools, verified independent writes and shared physical shards.
- [x] P1-02. Exclusive data-directory lock, persistent catalog, strict default, storage startup and unclean-exit recovery tests.
- [x] P1-03. Separate tenant/user/partition/shard identities; authorize partition access; persist placement; migrate legacy tenants without moving their data.
- [x] P1-04. Versioned records, atomic compare-and-swap and stable ID pagination.
- [ ] P1-12. **Partially implemented.** Parameterized partition-scoped structured filters, counts and aggregation.
  - [x] P1-12a. Bound parameters for scoped document access, typed retrieval and graph filters, native named secondary-index ranges, and local owner SQL. [Query scope and evidence](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
  - [x] P1-12b. Verify scoped SQLite document queries with a primary-key range, bound scalar equality, bounded pages, count and numeric sum. [Scope, wire and indexed-plan tests](docs/STRUCTURED_QUERIES.md#verification)
  - [ ] P1-12c. **Partially implemented.** The typed planner selects declared single-field and gated two-field indexes, verifies residuals and runs bounded snapshot-wide COUNT, SUM, MIN, MAX and AVG with optional grouping. Fresh persisted samples can reorder equality probes. Initial covering projection and count, primary-key joins and RelayQL are experimental. Automatic statistics refresh, broader index and join coverage, and extended predicates remain open. [Query engine](docs/PHASE16_QUERY_ENGINE.md)
  - [x] P1-12d. Verify bounded structured document query parity on SQLite and experimental Native, including inclusive numeric ranges, scalar equality, primary-key pagination, page-local counts and sums, authorization and deadlines. [Focused query evidence](docs/benchmarks/phase15-1-stabilization/query/README.md)
- [x] P1-05. Commit request fingerprints, successful response metadata and mutations together for partition-scoped idempotency.
- [x] P1-06. Engine-neutral public errors, pin SQLite and verify JSONB, FTS5, authorizer and backup support.
- [x] P1-07. Versioned catalog and shard schema migration from v1 to v2 with fail-closed startup checks.
- [ ] P1-13. **Partially implemented.** JSONB validation, dedicated hot columns, indexes selected by query patterns and timestamp metadata.
  - [x] P1-13a. Verify SQLite JSONB support at startup. Validate runtime JSON through typed decoding, and index hot identity, version and timestamp columns in domain tables. [Schema evidence](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
  - [ ] P1-13b. **Not implemented.** JSONB document storage and format validation. Documents retain JSON text. Add query-specific hot projections and indexes when measured query patterns justify them.
- [ ] P1-08. **Partially implemented.** Durability profiles and explicit acknowledgement contracts.
  - [x] P1-08a. Strict SQLite WAL/FULL, native barrier-before-ack accounting, and separate RAM-only ephemeral operations. [Durability contracts and evidence](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
  - [x] P1-08b. Verify an explicit opt-in SQLite balanced WAL/NORMAL shard writer. Strict FULL remains the default and continues to apply to catalog, backup and maintenance writers. [Profile tests](docs/benchmarks/phase15-stabilization/foundation/README.md)
  - [ ] P1-08c. **Deferred research.** Disk sync-off mode for disposable test roots. Keep it outside the production release scope unless a current test requirement warrants integration.
  - [ ] P1-08d. **Implemented but qualification pending.** Qualify balanced-mode acknowledgement and recovery behavior on representative deployment storage before adopting it there.
- [ ] P1-09. **Partially implemented.** Global queued byte budgets, execution budgets/cancellation, disk-full admission and transaction safety when requests time out.
  - [x] P1-09a. Account serialized durable writes across shards in one runtime, with bulk and reserved voice limits. Enforce request timeouts and existing operation-specific deadlines and skip abandoned queued reads.
  - [x] P1-09b. Recover from SQLite disk exhaustion with atomic rollback and idempotent retry. Test native injected capacity and barrier failures. [Failure evidence](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
  - [x] P1-09c. Verify retained input byte accounting across shards with reserved voice capacity, expiry before queued work enters execution, and atomic outcome recovery after an in-flight timeout. The wire API distinguishes pre-entry expiry from `WRITE_OUTCOME_UNKNOWN`. [Timeout contracts](docs/TRANSACTIONS.md) · [Focused verification](docs/benchmarks/phase15-stabilization/foundation/README.md)
  - [ ] P1-09d. **Implemented but qualification pending.** The opt-in disk floor accounts for estimated growth, including Native catalog WAL in backups and independent Linux filesystems for shard, shared WAL, artifact and archive destinations. Non-Linux platforms retain conservative common accounting. Verify actual emergency headroom on deployment layouts. [Iteration 4 storage evidence](docs/benchmarks/phase16-parallel-iteration4/README.md)
  - [ ] P1-09e. **Implemented but qualification pending.** Measure production resource bounds and timeout attribution under multi-tenant contention across network, query scratch and maintenance queues. [SQLite workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [x] P1-10. Basic SQLite-backed backup and restore with checksums and an isolated integrity/restore test before irreplaceable data.
- [ ] P1-11. **Partially implemented.** Tenant deletion, retention, controlled schema administration and migration diagnostics.
  - [x] P1-11a. Verify resumable SQLite tenant purge, partition event retention, live compatible DDL, corruption rejection and rollback on migration failure.
  - [x] P1-11b. Verify offline SQLite-to-native and native-to-SQLite conversion, interruption recovery and rollback in disposable roots. [Conversion evidence](docs/PHASE8_6.md)
  - [ ] P1-11c. **Partially implemented.** Local interrupted purge and reopen tests cover persistent-memory Linear Int8 files, staged artifacts, pinned readers, authorization and archive retention. Qualify tenant-wide cleanup and operator diagnostics on deployment layouts. [Foundation gate](docs/PRODUCTION_READINESS.md#foundational-correctness)
  - [ ] P1-11d. **Partially implemented.** Native resumable tenant purge passed local tests. Native replacements for SQLite-specific schema and event-retention operations remain open. [Independent native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
  - [x] P1-11e. Verify a failed SQLite purge closes tenant access and resumes cleanup on retry or startup. Verify startup migration diagnostics carry shard and schema step without advancing a failed migration. [Focused Phase 5 tests](docs/benchmarks/phase15-stabilization/verification/phase5-focused.log)
  - [x] P1-11f. Verify legacy SQLite backfill, read-only rejection, the catalog schema 7 old-writer rejection and rollback through a pre-upgrade backup with fingerprinted releases. [Frozen upgrade verifier](docs/benchmarks/phase15-stabilization/verification/upgrade.log)
  - [x] P1-11g. Verify experimental Native tenant purge across both WAL modes. Test failed and interrupted cleanup, protected state, stale cursors, unrelated tenants and archive boundaries. [Focused purge evidence](docs/benchmarks/phase15-1-stabilization/purge/README.md)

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
- [ ] P6-04. **Implemented but qualification pending.** Validate Linux/macOS/Windows, packaging, documentation, release binaries and production readiness.
  - [x] Verify and package local macOS arm64 and Linux arm64 builds.
  - [ ] **Blocked by hardware or deployment prerequisites.** Run the hosted matrix, including native Windows, and verify the target deployment. [Release gate](docs/PRODUCTION_READINESS.md#release-and-deployment)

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
- [ ] **Implemented but qualification pending.** Extend the multi-rate 60/300-second controls to an explicit capacity objective. Use the [current sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads).
- [ ] **Blocked by hardware or deployment prerequisites.** Repeat the five-minute and simulated voice cases on a dedicated host. Vary database admission and measure transports separately. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [ ] **Blocked by hardware or deployment prerequisites.** Measure SQLite sync timing on a dedicated host and distinguish process I/O from device-wide bandwidth. [Native comparison gate](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [ ] **Deferred research.** A redb runtime adapter, cross-engine admission and backup migration require a current product requirement. [Engine decision](docs/PHASE7.md)
- [ ] **Blocked by hardware or deployment prerequisites.** Repeat filesystem exhaustion on deployment filesystems and power-loss testing on isolated hardware. The real Linux tmpfs SQLite exhaustion fixture passed. [SQLite fault fixture](docs/PHASE6.md) · [Native failure gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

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
- [ ] P7.2-07. **Blocked by hardware or deployment prerequisites.** Repeat the sustained and voice matrices on dedicated Linux and measure device-wide bandwidth alongside process I/O. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [ ] P7.2-08. **Deferred research.** Qualify group commit through a redb runtime adapter and rerun its matrix if a current product requirement warrants it.
- [ ] P7.2-09. **Deferred research.** Evaluate SQLite background checkpoint alternatives and native I/O hints (`io_uring`, `F_NOCACHE`) if a dedicated measurement establishes a bottleneck. Native bounded shared-WAL checkpointing is covered in Phase 8.3.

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
- [ ] **Partially implemented.** Native declared secondary indexes and bounded structured document query parity are verified. General field-index selection remains tracked with [P1-12](#phase-1--database-kernel) and the [native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates).
- [x] P8-09. Add deterministic, property-based, fault-injection and
  process-termination tests.
- [x] P8-10. Benchmark SQLite, redb and Native on equivalent durable
  key/value workloads, group commit, tail isolation, recovery and shards.
- [x] P8-11. Add overflow pages for values above one page and support the full
  32 KiB RelayDB document limit through the Phase 8.1 native layout.
- [ ] P8-12. **Partially implemented.** Native compaction and storage reclamation.
  - [x] P8-12a. Reclaim empty B+tree branches, compact leaf slots, reuse pages after snapshot retirement and reclaim covered WAL segments. [Kernel evidence](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
  - [ ] P8-12b. **Deferred research.** Underfull-page merging and online file compaction or shrinkage require measured space pressure and a crash-safe qualification plan.
- [x] P8-13a. Expose an opt-in document backend in the embedded runtime.
- [ ] P8-13b. **Partially implemented.** Native voice, memory and SQL surfaces.
  - [x] P8-13b1. Verify durable voice, legacy memory, persistent memory, restore and cross-backend conversion in supported experimental layouts.
  - [ ] P8-13b2. **Not implemented.** General native SQL. The local SQLite authorizer and SQL entry point remain SQLite-only. [Native capabilities](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [ ] P8-14. **Partially implemented.** Validate supported production platforms, recovery and encryption.
  - [x] P8-14a. Verify backup, migration, rollback and interrupted conversion on macOS and an ARM64 Linux VM. [Operational verification](docs/PHASE8_6.md#operational-validation)
  - [ ] P8-14b. **Blocked by hardware or deployment prerequisites.** Dedicated Linux and Windows performance, large-database recovery and physical power loss on isolated hardware. [Native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
  - [ ] P8-14c. **Not implemented.** Native at-rest encryption qualification. Existing filesystem and operator protections have separate scope.

[Phase 8 kernel, contracts and measurements](docs/NATIVE_STORAGE.md)

### Phase 8 follow-up verification

- [x] Capture the optimized Phase 7.2 baseline with raw-artifact digests.
- [x] Guard pinned snapshots against rejected-write reclamation.
- [x] Preserve complete corrupt WAL records and order checkpoint publication.
- [x] Lock file-backed shards and verify ambiguous commits in a deterministic
  volatile/durable filesystem simulation.
- [x] Materialize equivalent raw read results and record native WAL barriers.
- [x] Verify backup and restore, directory publication barriers and bounded WAL replay in the exercised layouts. Record failures from the soak. [Operations](docs/PHASE8_6.md) · [Failure model](docs/native/FAULT_MODEL.md)
- [ ] **Implemented but qualification pending.** Extend deterministic VFS and checksummed replay tests with sector faults and long-run recovery on representative devices. [Native failure gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [x] Measure nonzero group windows and scan the 9.18 GB external-volume logical fixture with bounded process RSS. [Measured scope](docs/PHASE8_1.md)
- [ ] **Implemented but qualification pending.** Establish sustained promotion evidence against optimized SQLite at matched durability and acceptance. [Native comparison gate](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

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
- [x] Deliver embedded native voice, declared secondary indexes and catalog-wide
  backup/restore in Phase 8.2.
- [x] Make approved runtime groups share native barriers and measure
  sustained embedded throughput and p99 against optimized SQLite in Phase 8.2.
- [x] Extend native memory admission beyond cache and input reservations in Phase 8.2.
- [ ] **Blocked by hardware or deployment prerequisites.** Qualify physical power-loss recovery and controlled cross-platform I/O. [Native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [x] Exercise shared-WAL checkpoint frontiers, retention and live shard
  publication behind the Phase 8.2 research feature.

[Phase 8.1 milestone evidence](docs/PHASE8_1.md).

## Phase 8.2 · Runtime acceleration

- [x] Connect approved runtime scheduler groups to the native committer.
- [x] Verify same-partition predecessors, isolated failures, idempotent replay,
  distinct outbox records and an ambiguous WAL barrier.
- [x] Add measured scheduler and WAL group counters and a concurrent
  open-loop runtime variant alongside the exact Phase 8.1 replay.
- [x] Add feature-gated typed unique and non-unique secondary index primitives.
- [x] Implement and verify runtime index declarations, atomic maintenance, rebuild, named query plans and snapshot pagination.
- [x] Integrate scoped native voice and memory, catalog-wide backup/restore and budgeted runtime/storage working sets.
- [x] Exercise real shard commits through grouped WAL domains with retention, checkpoint and recovery faults.
- [x] Implement and benchmark authenticated graph and exact-vector operations and a shard-local mixed-model commit.
- [x] Model acknowledgement loss, pinned-page reclamation, interrupted checkpoints, backup/restore and recovery within the original memory budget.
- [x] Complete exact, repeated, fixed-capacity, 60/300-second and ten-minute runtime measurements and publish raw evidence and reproduction commands.
- [ ] **Implemented but qualification pending.** Meet the sustained latency and admission gates and demonstrate the separate [native promotion criteria](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates).

[Phase 8.2 results](docs/PHASE8_2.md).

## Phase 8.3 · Shared durability architecture

- [x] Verify Darwin synchronization dispatch and document native and SQLite contracts.
- [x] Attach explicit grouped and global WAL domains to the existing embedded runtime.
- [x] Preserve shard generations, recovery boundaries and catalog backup/restore under shared durability.
- [x] Bound segment retention and schedule staggered, incremental checkpoint work.
- [x] Meter document and WAL bytes, physical barriers, per-shard working sets and process allocator retention.
- [x] Compare eight WAL dwell settings and shard counts through 32 under fixed total rate and fixed shard concurrency.
- [x] Run the five-arm, 40-case one-minute offered-rate sweep, 12 native refinement cases and matched five- and ten-minute comparisons.
- [x] Profile reader latency during checkpoint, overflow, index, graph, vector and voice work, and publish the embedded workload captures.
- [x] Evaluate a checksummed page-delta format with torn-page replay in an isolated prototype.
- [x] Reclaim empty B+tree branches and recycle page images under the existing native memory budget.
- [x] Isolate soft shared checkpoint barriers and prepare successor headers with durable rotation ordering.
- [x] Rerun native five-, ten- and twenty-minute benchmarks and save the low-latency five-minute result with zero refusals.
- [x] Demonstrate repeatable local 20-minute write p99 below 50 ms with zero write refusals in the Phase 8.5 four-shard fixture. Preserve the unsuccessful longer Phase 8.6 soak. [Passing windows](docs/PHASE8_5.md) · [Two-hour failure](docs/PHASE8_6.md)
- [ ] **Implemented but qualification pending.** Establish a long-run RSS bound across varied workloads and platforms. [Native sustained gate](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [ ] **Blocked by hardware or deployment prerequisites.** Validate the current performance thresholds, physical power-loss behavior and dedicated Linux results before requesting production promotion. [Native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

[Phase 8.3 results](docs/PHASE8_3.md).

## Phase 8.4 · Low-amplification persistence and qualification

- [x] Replay the Phase 8.3 binary and correlate historical coordinator windows with queue, sync, rotation and checkpoint activity.
- [x] Add bounded producer-side WAL preparation with serialized append and sync, preserve dependent transaction ordering and test failed barriers.
- [x] Compare raw full-page WAL with independently decodable, checksummed compact envelopes and retain raw fallback and mixed-format recovery.
- [x] Measure transaction-local tree edits and physical page images, reuse exclusively owned payload allocations, and test retirement under snapshots.
- [x] Add an experimental coalesced checkpoint policy and a packed durable outbox encoding with existing replay and retry semantics.
- [x] Exercise concurrent durable voice, temporal preferences, product constraints and filtered exact retrieval on the authenticated embedded runtime.
- [x] Meet the four-shard sustained gates in three 20-minute repeats with the Phase 8.5 bounded 64-slot harness. Account for memory, backlog and retained WAL in the two-hour 32-slot overwrite soak. The soak missed zero-refusal admission.
- [ ] **Blocked by hardware or deployment prerequisites.** Establish physical power-loss equivalence, dedicated cross-platform results and the current [native promotion criteria](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates) before requesting explicit approval.

[Phase 8.4 results](docs/PHASE8_4.md) · [Captures and reproduction](docs/benchmarks/phase8-4-native/README.md).

## Phase 8.5 · Targeted durability qualification

- [x] Separate generator queue refusals from runtime failures and add bounded, timestamped attribution for new read and late-write captures.
- [x] Document rolling coordinator utilization and per-shard ordering constraints. Retain fixed 1 ms grouping and depth one for the reference.
- [x] Complete and fingerprint all three Phase 8.4 corrected 20-minute repeats. Record the failed acceptance gates.
- [x] Complete and verify the continuous two-hour soak from the frozen storage kernel with the harness duration corrected. It passed aggregate read/write latency, sustained stable late-window median RSS, and refused 260 reads and 95 writes.
- [x] Measure 32 and 64 waiting read slots against zero refusals, end-to-end tail latency and bounded memory at the reference rate. The three 64-slot candidate windows passed.
- [x] Compare compact and full-image WAL on 11 representative payload fixtures and verify all 64 final values after reopen in each of 44 arms.
- [x] Measure authenticated hybrid support retrieval across SQLite, SQLite device barrier and native, plus concurrent native graph, exact vector and durable voice quality.
- [x] Meet three passing 20-minute windows on the local qualification host.
- [ ] **Blocked by hardware or deployment prerequisites.** Establish hardware power-loss and cross-platform evidence and receive explicit promotion approval. [Native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

[Phase 8.5 evidence](docs/PHASE8_5.md) · [Capture commands](docs/benchmarks/phase8-5-native/README.md).

## Phase 8.6 and Phase 9

- [x] Expose bounded, indexed, tenant-scoped temporal graph reads and transactional graph mutations on SQLite and experimental native storage.
- [x] Protect ordered graph indexes, receipts and published events against rollback. Verify explicit graph corrections, scoped graph references, aliases, retained snapshots and finalized-turn evidence.
- [x] Validate graph writes and temporal retrieval across Rust HTTP/WebSocket dispatch and the Python, JavaScript and Dart clients.
- [x] Exercise offline migration, interruption recovery and rollback in disposable database roots. Native-only unique secondary indexes require an equivalent SQLite mapping before conversion.
- [x] Complete the frozen 64-slot two-hour qualification. Observed write p99 was 671.09 ms and 30,315 arrivals were refused. The sampled RSS peak was 49.97 MiB. [Measured outcome](docs/PHASE8_6.md)
- [x] Complete six alternating sustained SQLite and native controls. Native missed the sustained admission and latency gates in both matched trials. [Control results](docs/PHASE8_6.md)
- [x] Measure graph retrieval, evidence and scale through one million nodes and edges on both backends. Account for native bulk retries at the shared WAL limit. [Phase 9 results](docs/graph/BENCHMARKS.md)
- [x] Expose per-member WAL frontiers and wake lagging members before the retention cap. Two controlled proactive trials recovered every commit with zero refusals. [Pressure fixture](docs/benchmarks/phase10-vector-fulltext/hardening/README.md)
- [x] Add structured rejection reasons for graph reads. Every refusal in the instrumented control came from shared foreground search admission. The older capture predates this instrumentation. [Matched measurements](docs/benchmarks/phase10-vector-fulltext/hardening/README.md)
- [ ] **Blocked by hardware or deployment prerequisites.** Qualify dedicated Linux hardware and physical power interruption before an explicit promotion decision. [Native gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

[Final native qualification](docs/PHASE8_6.md) · [Graph engine](docs/PHASE9_GRAPH.md) · [Graph evidence](docs/graph/BENCHMARKS.md)

## Phase 10 · Vector, full-text and multi-model retrieval

- [x] Add collection definitions and rebuildable exact, HNSW and positional text indexes on SQLite and experimental native. Keep the authoritative vectors, receipts, journal and outbox in the shard transaction.
- [x] Enforce authorized scope, hard metadata and temporal graph eligibility before ranking. Report incomplete results, per-branch scores, evidence and visibility watermarks.
- [x] Support finalized-turn indexing and bounded fenced context retrieval. Exercise Python, JavaScript, Rust and Dart against the authenticated server on both backends.
- [x] Evaluate four dimensions, memory refusal, bounded million-row scans, quantization, real product embeddings, independent relevance judgments and external vector and full-text controls.
- [x] Verify the final authenticated release at 10,000 committed real vectors per backend and preserve the prior transport timeout control. Use exact scoring for selective filters. [Scale results](docs/benchmarks/phase10-vector-fulltext/vector/http-scale/README.md)
- [x] Complete both 20-minute paced mixed windows with durable voice, graph and document updates, vector retrieval, BM25, replay and background builds. Verify every acknowledged event after reopening. [Sustained evidence](docs/benchmarks/phase10-vector-fulltext/mixed/README.md)
- [ ] **Implemented but qualification pending.** Extend existing disk-backed approximate search to broader models, selective filters and dedicated-host recall and tail-latency qualification. [Retrieval gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [ ] **Blocked by hardware or deployment prerequisites.** Establish repeatable end-to-end product and voice latency under controlled CPU, memory and storage contention. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)

[Phase 10 implementation](docs/PHASE10_VECTOR_FULLTEXT.md) · [Reproducible measurements](docs/benchmarks/phase10-vector-fulltext/README.md)

## Phase 10.1 · Scalable retrieval

- [x] Compare uniform-vector recall and topology against Faiss with a separate holdout. Measure eight real-product selectivity bands and expose plan and fallback details.
- [x] Add opt-in persistent Int8 and Float16 disk candidates with authoritative exact reranking, bounded scans, recovery and watermark validation.
- [x] Fit the compact SciFact lexical catalog under 96 MiB on both backends and preserve every Phase 10 ordered top-ten result.
- [x] Measure one million clustered Float32 records and bounded Int8 querying with independently generated exact references on both backends.
- [x] Screen persistent Int8 and Float16 with 10,000 clustered records at 768, 1536 and 3072 dimensions on both backends.
- [ ] **Deferred research.** Evaluate disk graph navigation if measured IVF recall or cost remains insufficient. Evaluate disk lexical segments when a representative corpus exceeds the compact resident budget. [Retrieval gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [ ] **Implemented but qualification pending.** Qualify real million-vector and wider datasets and concurrent disk index publication. [Current disk evidence](docs/PHASE10_2_RETRIEVAL_PERFORMANCE.md)

[Scalable retrieval report](docs/PHASE10_1_SCALABLE_RETRIEVAL.md)

## Phase 11 · Unified GraphRAG

- [x] Add bounded source ingestion jobs, atomic shard-local publication, guarded corrections and deletion, typed source fields and deterministic evidence assembly.
- [x] Join graph, lexical, vector and existing fenced voice context under one response budget. Preserve original quotations and conflicting evidence.
- [x] Expose the scoped pipeline through existing SDKs, CLI, MCP, Agent Skills and Studio discovery.
- [x] Compare six retrieval profiles against 64 independently judged bridge questions on SQLite and native storage. Verify every returned quotation against its recorded source.
- [x] Complete matched 60-workflow/s mixed windows on both backends and reconcile recovery and 180-workflow/s failures.
- [ ] **Blocked by hardware or deployment prerequisites.** Repeat higher arrival rates on a dedicated host and qualify graph and search admission under controlled contention. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [ ] **Partially implemented.** Extend verified current evidence to authorized archived quotations and qualify larger, multilingual, concurrent corpora. [Retrieval gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [ ] **Deferred research.** Evaluate atomic multi-source manifests and provider-specific costs when workloads justify them.

[GraphRAG report](docs/PHASE11_GRAPHRAG.md)

## Phase 10.2 · Retrieval performance

- [x] Requalify the frozen V3 executable on both backends, including independent quality, mixed load, scoped interoperability and interrupted ingestion recovery.
- [x] Test a fixed hybrid profile on a holdout after independent development. Preserve the current defaults.
- [x] Implement and verify opt-in disk IVF Int8 with bounded probe I/O, versioned recovery and exact authoritative reranking.
- [x] Compare 100,000 real, 100,000 uniform 768-dimensional and one million clustered vectors with sequential controls. Preserve deadline failures and poor uniform recall.
- [x] Trace reader queue and service separately and evaluate HTTP reuse without raising runtime admission limits.
- [ ] **Implemented but qualification pending.** Qualify real and wider million-vector datasets and dedicated-host interactive latency. [Retrieval gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [ ] **Partially implemented.** Disk IVF and linear rebuilds reuse a verified unchanged artifact. Opt-in IVF can atomically publish a bounded mutation overlay, validate candidates from the authoritative snapshot, and rebuild after exceeding the journal or overlay budget. Larger incremental runs, compaction costs and linear incremental publishing remain open. [IVF continuation and fallback](docs/vector/DISK_BACKED_ANN.md)

[Phase 10.2 report](docs/PHASE10_2_RETRIEVAL_PERFORMANCE.md)

## Phase 12 · Intelligent persistent memory

- [x] Support versioned remember, inspect, recall, list, correct, supersede, forget, history and bounded expiry cleanup on both backends.
- [x] Enforce per-agent private scope, explicit shared scope, independent evidence authorization and fenced conversation joins.
- [x] Validate SDK, CLI and scoped MCP access, disposable skill installation and macOS memory inspector rendering.
- [x] Evaluate the held-out memory fixture and mixed recall, correction and replay workloads. Record acceptance failures and verify acknowledged revisions after recovery.
- [ ] **Implemented but qualification pending.** Qualify the indexed candidate discovery at corpus scale, including representative historical, residual and broad queries. [Retrieval gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [ ] **Partially implemented.** Qualify scheduled cleanup under long-running foreground load and add policy-driven conservative consolidation. Scoped scheduled cleanup and manual lifecycle operations passed local verification. [Memory lifecycle](docs/memory/LIFECYCLE.md)
- [ ] **Blocked by hardware or deployment prerequisites.** Extend measured workload coverage to dedicated hosts and independently judged real multi-session memory corpora. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)

[Phase 12 report](docs/PHASE12_INTELLIGENT_MEMORY.md)

## Agent ecosystem

- [x] Verify remote HTTPS MCP negotiation and scoped tools with Codex, Claude Code, Cursor and OpenCode against a disposable authorization server. Record the client-specific login and trust requirements.
- [x] Install all eleven standard Agent Skills and export credential-free MCP stdio settings through a client-neutral workflow. Verify OpenCode discovery and scoped stdio access with a generic MCP client.
- [x] Add the deployed HTTPS verifier and exercise all supported MCP revisions against the private-CA SQLite fixture.
- [ ] **Blocked by hardware or deployment prerequisites.** Qualify the client-neutral remote MCP flow against a deployed issuer and public-CA HTTPS resource. [Release gate](docs/PRODUCTION_READINESS.md#release-and-deployment)
- [x] Add durable agent identities with credential rotation, explicit legacy namespace adoption, revocation and SQLite backup continuity.
- [x] Add SQLite memory expiration and physical cleanup, opt-in local model tools and balanced cross-strategy context selection.
- [x] Extend Studio with an opt-in operator listener for metrics, credential issuance and revocation, and managed SQLite archives. Verify restore through the local CLI.
- [x] Build and stage the native Rust AppKit Studio bundle for Apple Silicon with scoped discovery, document browsing, tool inspection and operator workflows.
- [x] Evaluate CPython, Dart and the Flutter native test host against remote SDK results and credential boundaries. Record the packaging and asynchronous integration requirements for production bindings.
- [x] Package the Rust, Python, JavaScript/TypeScript and Dart/Flutter SDKs locally. Bundle the shared Rust transport in the Apple Silicon Python wheel and Flutter native assets package and verify against SQLite.
- [x] Run sustained mixed audio and agent retrieval transport measurements and document their relationship to the Phase 8.5 storage controls.
- [x] Pin sustained benchmark runs to a verified release executable, synchronize client readiness, and verify the five-arm capture on Apple Silicon.
- [ ] **Blocked by hardware or deployment prerequisites.** Repeat the sustained comparison on a dedicated host to qualify latency and missed audio slots. [Sustained workload gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [x] Build, smoke-test and verify local macOS arm64 and Linux amd64 release archives, including portable installation, scoped MCP and all ten SQLite agent scenarios.
- [x] Stage a native Windows CI job with extracted CLI, portable skills and scoped MCP smoke checks. Bind the opt-in SLSA signing job to the validated release set and retain verification receipts.
- [x] Cross-check the installer, Studio stub and experimental storage for Windows MSVC. Require release-matched stdio and HTTPS results before hosted provenance signing.
- [ ] **Blocked by hardware or deployment prerequisites.** Run the hosted release matrix, including Windows, and verify signed provenance after maintainer approval. [Release gate](docs/PRODUCTION_READINESS.md#release-and-deployment)
- [ ] **Blocked by hardware or deployment prerequisites.** Obtain approval and ownership credentials before publishing any release, package or MCP Registry metadata. [Distribution](docs/DISTRIBUTION.md#phase-15-release-evidence)

## Phase 15 · Consolidated stabilization

Phase 15.3 qualification runs alongside independently reviewed engine, retrieval and application-runtime milestones. The parallel roadmap tracks new development and its integration requirements. The production gates still apply to their respective releases. [Parallel roadmap](docs/ROADMAP.md#parallel-development-and-release-qualification)

- [x] P15-01a. Reconcile the prior open work with verified code, separate unresolved scopes and link repeated work to current acceptance gates. [Foundation audit](IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
- [ ] P15-01. **Partially implemented.** Complete foundational resource, timeout, disk capacity, tenant retention, migration and scoped query requirements. See [Phase 1](#phase-1--database-kernel) for the reconciled subtasks.
- [ ] P15-02. **Partially implemented.** The opt-in accelerated 100,000-record E5 repeat cleared 0.95 Recall@10 and sub-100 ms response p95 at the original 250 ms budget on both engines. One SQLite deadline remained and Native peak RSS increased on this sample. Broader relevance, deadline reliability and representative concurrent maintenance remain open. [Memory acceptance gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory) · [Corpus evidence](docs/memory/BENCHMARKS.md#iteration-3-accelerated-integrity-repeat)
- [ ] P15-02a. **Partially implemented.** Scoped expiry has short local foreground and reopen evidence. The opt-in exact-source review persists bounded progress and a chained audit digest. Long-running isolation and automated cross-record rewrites remain open. [Phase 15.3 expiry control](docs/benchmarks/phase15-3-stabilization/maintenance/README.md) · [Retention and consolidation](docs/memory/CONSOLIDATION.md)
- [x] P15-02b. Verify shard-local indexed recall beyond the original prefix, transactional index updates, bounded reindex and indexed expiry pages. Recheck evidence and credential scope before returning candidates. [Memory integration tests](crates/relay-core/tests/phase12_persistent_memory.rs) · [Backfill reopen test](docs/benchmarks/phase15-stabilization/foundation/core-default.log)
- [x] P15-02c. Verify bounded server expiry scheduling, configured-scope isolation, removal counters and clean shutdown. [Scheduler test output](docs/benchmarks/phase15-stabilization/workspace/tests-default.log)
- [x] P15-02d. Run selective subject and rare-term memory discovery at 1,000, 10,000 and 100,000 records on both backends. Verify known targets beyond the original prefix, bounded unfiltered results, isolation and recovery. [Original scale capture](docs/memory/BENCHMARKS.md#bounded-selective-recall-at-100000-records) · [Phase 15.1 repeat](docs/memory/BENCHMARKS.md#phase-151-frozen-candidate-repeat)
- [ ] P15-03. **Partially implemented.** Opt-in IVF serves journal-covered publication races at the current watermark. Journal exhaustion and base release retain the archived bounded-fallback failures. Both opt-in accelerated true-width GloVe arms cleared 0.975 Recall@10 and sub-100 ms p95. The representative passage target and broader independent lexical and GraphRAG relevance remain open. [Publication evidence](docs/benchmarks/phase15-3-stabilization/retrieval-availability/vector/README.md) · [Baseline and accelerated GloVe controls](docs/benchmarks/phase16-parallel-iteration3/vector/README.md) · [Retrieval acceptance gate](docs/PRODUCTION_READINESS.md#retrieval-and-memory)
- [x] P15-03a. Measure matched uniform-vector probe and row budgets, compare shared GraphRAG corpora and verify correction/deletion evidence across reopen. [Vector control](docs/benchmarks/phase15-stabilization/vector/README.md) · [GraphRAG capture](docs/benchmarks/phase15-stabilization/graphrag/README.md)
- [ ] P15-04. **Partially implemented.** Improve resource isolation where separate queue, permit, scheduling, storage and execution metrics show contention. Extend operator maintenance scheduling and cancellation. [SQLite qualification](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [ ] P15-05. **Blocked by hardware or deployment prerequisites.** Qualify the release on dedicated SQLite workload and recovery hosts with independent CPU, RAM and disk contention controls. [SQLite acceptance gate](docs/PRODUCTION_READINESS.md#sqlite-workloads)
- [ ] P15-06. **Blocked by hardware or deployment prerequisites.** Repeat native performance, durability and operations qualification on dedicated hardware. Require a validated rollback and explicit approval before changing the production default. [Native acceptance gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)
- [ ] P15-07. **Blocked by hardware or deployment prerequisites.** Finish hosted, signed, public-gateway and publication qualification with the approved release. [Release acceptance gate](docs/PRODUCTION_READINESS.md#release-and-deployment)
- [x] P15-07a. Verify the extracted local macOS candidate with default SQLite, portable skill installation and release-matched scoped stdio and private-CA HTTPS MCP reports. [Local release evidence](docs/DISTRIBUTION.md#phase-15-release-evidence)

### Phase 15.1 · Parity and qualification follow-up

- [x] P15-01b. **Implemented and verified.** Audit the SQLite dependency graph, static symbols, catalog and shard files. Build the SQLite-free standalone Native kernel and verify shared-WAL reopen. Replace the shared temporary FTS5 analyzer with equivalent Rust unicode61 tokenization. [Independence audit](docs/native/NATIVE_INDEPENDENCE.md)
- [x] P15-04a. **Implemented and verified.** Reconcile fixed arrival schedules with client dispatch, HTTP timing, worker activity, errors and reopened data against frozen and candidate executables in serial short controls. [Matched control and attribution](docs/benchmarks/phase15-1-stabilization/local-controls/report.md)
- [ ] P15-04b. **Failed acceptance.** The archived Phase 15 shared-host SQLite and Native controls missed the zero-scheduling-miss criterion. Keep these failures attached to the measured binaries and workloads. [Historical captures](docs/PHASE15_STABILIZATION.md#phase-15-candidate-windows)
- [ ] P15-05a. **Externally blocked.** The repeated 20-minute SQLite qualification and two-hour soak require an authorized dedicated benchmark host. The configured environment has no verified target. [Host availability and acceptance](docs/PRODUCTION_READINESS.md#phase-151-host-availability)

### Phase 15.2 · Native-only release boundary

- [x] P15-01c. **Implemented and verified on Apple Silicon.** The isolated Native-only application release and extracted package passed dependency, symbol, runtime, backup, restore and process-crash checks without SQLite. The dual release converted pinned legacy independent and global archives. Platform coverage, deployment-layout migration and production promotion retain separate gates. [Historical independence failure](docs/native/NATIVE_INDEPENDENCE.md#independence-acceptance) · [Phase 15.2 release proof](docs/benchmarks/phase15-2-stabilization/README.md#native-only-application-release) · [Migration evidence](docs/benchmarks/phase15-2-stabilization/archive/README.md)
- [ ] P15-04c. **Qualification pending.** The archived Native Phase 15.2 window failed with 16 pre-dispatch scheduling misses and 13 independent admission refusals. The later traced local mixed repeats passed the bounded-refusal profile with zero scheduling misses and verified recovery on both backends. The deliberate burst identified both permit holders at every refusal. The historical client stall cause remains unresolved and the dedicated rerun is externally blocked. [Archived failure](docs/benchmarks/phase15-2-stabilization/local-controls/report.md) · [Historical diagnosis](docs/benchmarks/phase15-2-stabilization/local-controls/followup/report.md) · [Permit diagnostics](docs/benchmarks/phase15-2-stabilization/permit-diagnostics/report.md) · [Dedicated host check](docs/benchmarks/phase15-2-stabilization/local-controls/followup/host-preflight.json)

[Phase 15.3 audit, current measurements and remaining gates](docs/PHASE15_3_FEATURE_STABILIZATION.md)

### Parallel development workstreams

Iteration 9 uses the existing backlog identifiers and separates spoken
prompt attachment, evidence-fenced publication and local correctness from
sustained voice, retrieval and deployment qualification.
[Current workstream evidence](docs/benchmarks/phase16-parallel-iteration9/README.md)

P16-01 adds bounded exact numeric materialization. P16-03 adds opt-in fenced
voice expiry and scoped agent task checkpoints. Terminal retention,
representative corpus qualification and sustained mixed foreground isolation
remain open within their existing requirements.
[Numeric and checkpoint verification](docs/benchmarks/phase16-iteration9-checkpoints-numeric/README.md)

Iteration 10 extends P16-01 with opt-in adaptive materialization and P16-03
with a gated agent inbox and bounded expiry sweeps. It uses the existing voice
and memory lifecycle for revision-checked generated summary review. Keep
automatic summary inclusion, inbox scheduled cleanup, terminal identity
retention, cross-shard coordination and deployment qualification open.
[Iteration 10 workstreams](docs/benchmarks/phase16-parallel-iteration10/README.md)

Iteration 11 extends P16-02 with evidence-balanced context ranking and
bounded summary-aware retrieval. P16-03 gains recipient-scoped inbox
notification waits and scheduled cleanup. Keep production-corpus relevance,
complete mixed voice isolation, terminal identity reclamation and the
independent deployment gates open. [Iteration 11 workstreams](docs/benchmarks/phase16-parallel-iteration11/README.md)

Iteration 12 corrects the shard writer's request-level fairness under bulk
backlog and specializes two-term phrase matching. The regression and
invariant registries record which contracts have concrete verification.
P16-02 and P16-03 share an opt-in unified context command, and the Voice
Duplex application uses the existing task, inbox and committed document
paths for prompt attachment across restart. Keep production relevance,
sustained mixed voice isolation, Native write tail qualification and the
independent deployment gates open. [Iteration 12 evidence](docs/benchmarks/phase16-parallel-iteration12/README.md)

- [ ] P16-01. **Partially implemented.** Gated covering reads, persistent optimizer hints, bounded same-shard joins and RelayQL reuse the typed query and storage paths. Persistent refresh automation, broader join indexes and scale qualification remain open under P1-12c. [Query engine](docs/PHASE16_QUERY_ENGINE.md)
- [ ] P16-02. **Implemented but qualification pending.** Graph-to-memory, explicit source composition and optional adaptive shared candidate discovery run under the existing graph feature. The optional context token estimate includes evidence. The paired Iteration 5 control preserved ordered results and reduced logical work, with mixed p99 changes. Independent relevance and sustained concurrency remain open. [Adaptive context evidence](docs/benchmarks/phase16-iteration5-context/README.md)
- [ ] P16-03. **Partially implemented.** Opt-in workflow polling, recurring activation, bounded terminal payload compaction, scoped workflow status replay and shared predicate evaluation extend the existing job and subscription paths. Terminal identity reclamation, broader sharing and deployed foreground isolation remain open. [Durable workflows](docs/DURABLE_WORKFLOWS.md) · [Reactive contract](docs/REACTIVE_SUBSCRIPTIONS.md)

[Parallel iteration 3, including separate vector and capacity gates](docs/benchmarks/phase16-parallel-iteration3/README.md)

[Parallel iteration 5 implementation, failed screens and open qualification](docs/benchmarks/phase16-parallel-iteration5/README.md)

Iteration 6 extends P16-01 with gated parameterized network RelayQL and P16-03
with opt-in workflow reconciliation batching, status wakes and selective
subscriber replay. The Voice Duplex adapter advances the existing voice and
memory integration. Provider-aligned playback, broader model concurrency and
sustained isolation remain open. The historical capacity failures retain their
original acceptance status. [Iteration 6 verification](docs/benchmarks/phase16-parallel-iteration6/README.md)

Iteration 7 adds scoped prepared handles and typed aggregate materializations
under P16-01. P16-03 adds bounded workflow triggers and opt-in continuation.
Voice Duplex can seal fully acknowledged local-TTS segments in consented
sessions. Haru assets, device playback, broader model concurrency, sustained
isolation and the previously recorded production gates remain open.
[Iteration 7 verification](docs/benchmarks/phase16-parallel-iteration7/README.md)

Iteration 8 extends P16-01 with bounded incremental materialized counts and
P16-03 with fenced voice lifecycle transitions and a foreground-write-aware
continuation option. Voice Duplex exercises reduced setup command counts,
grounded post-call review and signed client recovery. Observed database
expiry still requires a known session and a caller. Acoustic playback,
representative million-passage retrieval and dedicated release gates retain
their own qualification. [Iteration 8 evidence](docs/benchmarks/phase16-parallel-iteration8/README.md)
