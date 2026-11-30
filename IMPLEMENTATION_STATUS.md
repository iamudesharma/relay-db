# Implementation status

## Phase 0 · Correctness contracts delivered

The follow-up review is incorporated in
[correctness contracts](docs/CORRECTNESS_CONTRACTS.md),
[benchmarks](docs/BENCHMARKS.md) and the [phase checklist](TODO.md).
The checklist defines the remaining work and each phase's exit criteria.

## Phase 1 · Kernel in progress

The embedded Rust API and CLI support physical SQLite shards, bounded worker
queues, API keys, document CRUD, parameterized local administrative SQL and
atomic mutations. Schema v2 adds tenant-aware partition routing, scoped
credentials, record versions, compare-and-swap, and persisted idempotency
receipts. Schema v1 automatically acquires a default partition per tenant
while preserving its original key, shard and records. Startup verifies the
bundled SQLite JSONB, FTS5, backup and authorizer capabilities.

Offline backup and verified restore cover the catalog and every shard. Tested
restores preserve credentials, routes, data, versions and idempotency metadata.
A corrupt artifact fails checksum verification. An incomplete restore cannot
open as a live database.

Verified on macOS with `cargo fmt --all -- --check`,
`cargo clippy --locked --workspace --all-targets -- -D warnings`,
`cargo test --locked --workspace` (15 passed), and
`cargo build --locked --release`. A release CLI smoke test exercised partition
provisioning, retries, compare-and-swap, backup and restore.

Remaining kernel work includes structured filters, hot columns and JSONB
storage, durability profiles beyond strict, disk-full admission, non-write
resource budgets, and retention and maintenance tooling.

## Phase 2 · Real-time runtime complete

- The loopback server exposes versioned HTTP and WebSocket endpoints with
  partition bearer keys, connection and command admission, bounded envelopes,
  WebSocket heartbeat and socket shutdown. The Rust client and chat example
  exercise the same protocol.
- Shard schema v4 preserves the transactional outbox and adds change labels.
  It atomically writes change metadata alongside mutations and
  idempotency receipts. Durable replay uses a generation-bound cursor,
  collection/record filters, bounded retention and SQLite fallback. Restoring
  a backup invalidates old cursors.
- Realtime and bulk lanes reserve slots and payload bytes, with weighted
  scheduling, per-tenant admission and a 16 MiB process-wide serialized write
  budget. Running SQLite writes remain nonpreemptive.
- The RAM-only path has TTL, atomic counters, compare-and-swap, quotas and
  snapshot fan-out, coalescing and recoverable bounded text appends. One WebSocket can dispatch an ephemeral command while a
  durable command is waiting for SQLite.

- API keys can expire or be revoked, including on active WebSockets. The owner
  issues partition reader/writer and tenant-reader roles with optional
  collection grants. Keys exchange for short-lived access JWTs. Named
  partition subscriptions store ordered acknowledgements and can reconnect
  with an identity-bound single-use token or their saved checkpoint.
- Conversation and topic filters use mutation-time labels. Tenant readers
  can follow up to eight explicitly selected partitions per subscription
  with an ordered cursor for each. The live-query evaluation keeps generic
  SQL live queries out of this transport.
- Queue wait and event-age histograms are available to the trusted owner.
  The fixed two-shard load driver delivered 512 ordered events with zero
  failures. The setup and observed results are in [benchmarks](docs/BENCHMARKS.md).

Verified on macOS with formatting, Clippy, 28 tests, the release CLI and
examples, the CLI smoke test, and the load driver. Network tests cover expired and revoked
credentials, tampered access JWTs, single-use resume across restart, durable
checkpoints, outbox replay, partition isolation and live tenant fan-out.
The [checklist](TODO.md) records phase scope. Cross-platform verification and production load tests remain open.


## Phase 3 · Voice coordination complete

The embedded runtime and protocol v1 now expose session, turn, provider
lease, playback, memory, context, snapshot and tool-call operations.
Active ownership is exclusive and expiring. The provider-neutral media
bridge validates leases, fences and frame order. The Rust SDK rejects
outdated and duplicate frames. Interruption cancels registered work before
waiting for the SQLite writer and rejects old durable commits.

Playback acknowledgements advance monotonically. A barge-in can seal the
last acknowledgement and move the epoch in one transaction. Original
generated content is retained for audit. Versioned conversation context uses
heard text for aligned turns, caller-supplied embeddings and a bounded UTF-8
text budget. Tool claims and outcomes survive restart. An ambiguous external
result can be verified and reconciled by the current leased owner. Optional
session snapshots use compare-and-swap.

Verified on macOS with all 37 tests, formatting, Clippy, and the release build.
End-to-end tests cover turn cancellation while SQLite is write-locked,
lease expiry and handoff, stale media rejection at server and client,
aligned playback and context, tool and snapshot recovery, and v5 history
migration. A release HTTP smoke test verified the aligned interrupt,
heard-only context and tool reconciliation after restart.

The [voice contract](docs/VOICE.md) and [Phase 3 checklist](TODO.md#phase-3--voice-coordination)
record the delivered scope. Provider-specific connectors, production media
transport, device playback, cross-platform and production load verification
remain later work.


## Phase 4 · WebRTC and SDKs complete

The optional `webrtc` feature adds authenticated full-offer ICE and
DataChannel signaling to protocol v1. Reliable and ephemeral channels use
separate admission rules. Loopback ICE is the default, with opt-in LAN mode
and STUN/TURN configuration. Browser WebSockets use origin-checked,
single-use upgrade tickets. The runtime dependency graph excludes WebRTC
and TURN when the feature is disabled.

Rust, Python, JavaScript/TypeScript and Dart/Flutter clients replay from the
last handled cursor after reconnect. The provider-neutral voice bridge
example verifies bounded media delivery and interruption over a server
built without WebRTC. QUIC, Unix sockets, gRPC and binary encoding are
evaluated in the [transport assessment](docs/TRANSPORTS.md).

Verified on macOS with formatting, Clippy, 40 tests without WebRTC, 42 tests
with the feature enabled, and an optimized WebRTC-enabled build. The native
WebRTC test covered live durable events, replay, incompatible lane
rejection, oversized replies and an authenticated local TURN relay.
SDK interoperability tests replayed events across a server restart.
Chrome verified JavaScript WebSocket and WebRTC plus compiled Dart web.
The [transport and SDK contract](docs/WEBRTC.md) records commands and runtime
coverage. Public-network NAT, additional browsers and mobile device tests
remain open.


## Phase 5 · AI memory and administration complete

Scoped memory collections support atomic batch CRUD, FTS5 phrase retrieval,
metadata tag filters, and exact Float32 cosine, dot product and Euclidean
search. Per-process read admission and the existing bulk write queue bound
search and indexing work. The Apple M1 benchmark compares Float32, Float16,
Int8 and binary at 64, 256 and 512 dimensions, with SIMD, filtering, cache
pressure and concurrent requests. [Measurements](docs/BENCHMARKS.md#phase-5-vector-retrieval).

Shard workers load lazily. Administrative drains bound waits on outstanding
leases. Controlled partition moves verify the copy before catalog cutover and
invalidate stale cursors. Journal recovery resolves interrupted moves and
tenant purges. Future routes use weighted placement. Expansion keeps
existing routing in place.

Coordinated backups quiesce the live runtime and verify restorable snapshots.
The owner can apply the compatible conversation replay index on a running
database and select passive, restart or truncate WAL checkpoints.
Configuration precedence is CLI, environment, file, then defaults.
Owner commands cover status, integrity, placement, retention, purge, audit
and backup. Tenant-reader credentials can fetch a page of events or one
document ID across selected partitions. [Operations guide](docs/PHASE5.md).

Verification on macOS covered formatting, strict Clippy, the plain and
WebRTC-enabled workspace suites, and an optimized all-features build.
The release CLI and authenticated HTTP smoke exercised config precedence,
memory isolation, document fan-out and role checks, compatible migration,
partition move, backup verification and restore, retention, and purge.
Tests also covered rollback of a failed memory batch, voice fence stability
across idle unload, cursor invalidation after moving back to the original
shard, drain timeout recovery, and startup recovery around both sides of
catalog cutover.

Compatible online DDL and coordinated moves pause admission. Binary schema
upgrades apply during startup. Quantized formats remain benchmarked
alternatives, and tenant purge is logical removal from live storage.
Sustained mixed workloads, process-crash and disk-full injection, and
cross-platform production verification remain in Phase 6.

## Phase 6 · Production hardening

Storage tests cover committed and interrupted process exits, disk-full
rollback of records and receipts, checkpoint contention, corruption,
failed migrations, and verified restore. The server returns HTTP 507 for
SQLite capacity failures. Backup completion flushes files before publishing
the destination and synchronizes directory entries on Unix. Newly created
Unix data directories are owner private.

TLS is terminated at the same-host Caddy proxy. The local fixture verifies
certificate trust, authenticated HTTPS and WSS. The protocol tests use
2,048 seeded byte mutations and canonical round trips. Queue pressure tests
exercise admission rejection and recovery. The RustSec review moved RelayDB
to patched SQLite and WebRTC releases and raised the minimum Rust version
to 1.89. The updated lockfile has zero vulnerability advisories in the
audited snapshot and one unmaintained dependency warning.
[Operations and dependency review](docs/PHASE6.md).

A 90-second, two-shard local baseline completed 6,537 mixed operations
with zero failures before the dependency upgrades. It records p50/p95/p99,
throughput, RSS and sampled disk growth.
[Mixed-workload measurements](docs/BENCHMARKS.md#phase-6-mixed-database-workload).

On macOS arm64 with Rust 1.89, 58 default-feature tests and 60 all-feature
tests passed. Strict Clippy and the HTTPS and WSS fixture also passed.
On Debian Linux arm64 under OrbStack, 58 default-feature tests passed. A
real 8 MiB tmpfs filled to capacity verified HTTP 507, atomic rollback and
an idempotent retry after reclaiming space. Both optimized default-feature
archives passed their unpacked CLI smoke tests and SHA-256 checks.

The Linux, macOS and Windows workflow passed actionlint. Native Windows
validation, the hosted matrix and target deployment validation remain
release gates. The workflow and Phase 6 implementation are currently local.


## Phase 7 · Native Rust storage research complete

The engine review compared SQLite, redb, Turso Database and Fjall. SQLite
remains the production engine. The redb 5.0.0 prototype lives outside the
release workspace and has its own Rust 1.90 minimum and dependency lockfile.

The SQLite core baseline passed 46 tests on macOS ARM64. The prototype
passed four tests covering SQLite differential parity, replay and verified
offline file restore, snapshot isolation, a concurrent compare-and-swap,
separate-file writer progress, and forced process exit recovery. Strict
Clippy passed. The production CLI's dependency tree excludes redb. The
research library's normal dependency tree excludes SQLite.

The benchmark ran three rounds with fixed sequential workloads. Under the
tested configurations, median single-commit p95 was 294 µs for SQLite and
9,113 µs for redb. Median warmed point-read p95 was 21 µs and 5 µs,
respectively. Worker paths, outbox payloads and macOS flush profiles differ.
[Engine decision and benchmark](docs/PHASE7.md).


A scale follow-up loaded one million rows and completed 267,501 timed
requests per engine. It includes random hits and misses, 100-row keyset
queries, a verified million-row scan, concurrent reader and writer lanes,
and batch deletes. [Million-row benchmark](docs/PHASE7.md#million-row-benchmark).

## Phase 7.1 · Storage optimization and multi-shard benchmarking

The research crate has separate matched engine-native and embedded RelayDB
benchmark paths. The local results include dual-engine durable commit profiling,
the nine direct batch sizes, six physical shard counts per engine, and
open-loop mixed tests across seven request ratios and three access patterns.
Both engines completed two 60-second trials and one five-minute trial on the
matched four-shard workload, with read and write completions in every second
of both five-minute trials. The embedded SQLite voice fixture exercised all
five simulated client counts through 10,000 with bounded admission, with
every lifecycle completing across two independent sweeps. Both adapters
passed injected capacity-failure rollback, reopen and retry.
The proposed partition storage policy retains SQLite in production and keeps
redb available in the research crate. The complete sustained matrix and
second production adapter remain open. See the
[Phase 7.1 results and exact coverage](docs/PHASE7_OPTIMIZATION.md).

## Phase 7.2 · Latency, concurrency and storage kernel optimization

The production SQLite writer now coalesces already-queued document transactions
into one durable commit while preserving per-request atomicity. Authentication
uses a bounded token-route cache with revocation and topology invalidation,
read workers wait briefly for a slot instead of rejecting, and the active-shard
lease path no longer allocates watch receivers or broadcasts on completion. The
SQLite path uses a prepared-statement cache, one partition revision bump per
batch, retention pruning bounded by evicted events, and moves requests directly
to the writer. Voice transitions have a priority lane and a reserved byte
budget.

On the recorded M1 host, the identical 300-second four-shard fixture that
previously produced 738 ms write p99 and 1,745 write refusals now produces
14.7 ms write p99, 0.31 ms read p99, and zero refusals. Closed-loop throughput
at eight clients on one shard rose from 24.1k to 85.9k write rows/s, and the
measured shard-count knee is two physical shards near 110k rows/s on this
device. The full core suite passes 49 tests, and strict Clippy passes for both
workspaces. Dedicated-host, Linux, redb runtime and background-checkpoint work
remain open. See the
[Phase 7.2 results and coverage](docs/PHASE7_2.md).

## Phase 8 · Parallel native Rust storage kernel

The experimental `relay-storage-native` crate implements a 4 KiB page store
with CRC-32C page and WAL records, dual checksummed metadata copies, a persisted
free-list chain, a copy-on-write B+tree, ordered range scans, atomic batches,
concurrent read snapshots and snapshot-safe page reclamation. A committer
thread performs native group commit: multiple independent transactions share
one WAL sync while each keeps its own result and failure isolation. Priority
lanes are `Voice > Realtime > Bulk` with per-tenant queue and group limits.
Transactional preconditions provide atomic compare-and-swap.

Recovery selects the newest valid metadata copy, truncates an incomplete
trailing WAL frame, rejects complete checksum failures, and replays only
contiguous post-checkpoint commits. It resolves reallocated free pages in
commit order and checkpoints the result.
Tests cover killed processes, torn WAL tails, torn pages, injected sync and
disk-full failures, interrupted checkpoints, corrupt metadata and data pages,
property-based model equivalence, concurrent readers and page reuse.

The optional `native-storage` feature of `relay-core` provides a `NativeShard`
adapter for documents, ordered lists, idempotency, durable events and event
cursors. Voice, memory and SQL remain unsupported, and SQLite remains the
production default.

In the earlier raw M1 experiment, native point
reads measured 2.5 µs p50 versus 10.1 µs for SQLite and 3.9 µs for redb. Eight
concurrent submitters reached 952 native commits/s versus 248 for SQLite and
226 for redb, through one shared WAL sync per group. A voice-class commit kept
a 13 ms p99 under four saturating bulk writers while the SQLite mutex case
starved for seconds. Native recovery of 1,000 durable rows took 18.2 ms.
See the [native storage contracts, tests and measurements](docs/NATIVE_STORAGE.md).

### Phase 8 recovery and I/O hardening

The native kernel now locks the data file through the final snapshot lifetime,
retries interrupted positioned transfers, preserves complete corrupt WAL
records for diagnosis, and synchronizes freelist pages before metadata
publication. A failed checkpoint requires reopen before more writes. Aborted
allocations are reclaimed independently of snapshot retirement. The deterministic
VFS model confirmed acknowledged data survives loss of unsynchronized bytes.
The kernel also supports byte-prefix scans and counts successful WAL barriers,
logical transactions and transferred bytes. The final build seeded one million
rows. With eight submitters and an eight-entry cap it reached 914–1,084
durable single-record transactions/s in the raw test, against 255–261 when
each transaction used a separate barrier. That throughput does not measure
the full RelayDB runtime.

The [Phase 8 milestone index](docs/PHASE8.md) records work still needed for
overflow values, backups, global memory bounds and full-runtime parity.

## Phase 8.1 · Native pager, storage and embedded document integration

The native kernel now protects internal-page residency, skips new leaf
admission during scans, elides page writes on delete misses, and compacts
slotted pages without copying each cell into a separate allocation. The
optimized format-v2 probe reduced the 100,000-row footprint from 2.16× to
1.47×, with materialized profiled uniform point-read p95 between 4.5 and
9.8 µs in two trials. The capture records exact binary versions.

A shared budget reserves configured cache slots and submitted batch bytes.
Format v2 supports up to 64 KiB overflow values and verified single-shard
logical archives. An external USB APFS probe reopened a 9.18 GB logical
dataset and verified every row in 78.65 seconds with 22.45 MB peak RSS.
The isolated shared-WAL feature verifies shard-tagged
frames and one actual log sync per group. The embedded native option shares
RelayDB document routing and event delivery. It trails optimized SQLite on
the matched document workload. Production continues to select SQLite.

Full voice, general indexing, catalog-wide backup, integrated shared-WAL
reclamation and complete RSS bounds remain open.
[Phase 8.1 report and milestones](docs/PHASE8_1.md).

## Phase 8.2 · Native runtime group commit

The native adapter submits distinct scheduled requests to the existing
committer. Preparation observes the successful preceding transactions in
its tentative root. Native group recovery, atomic request failure and
receipt behavior have deterministic tests. An experimental typed
secondary index API can stage updates with authoritative records.

The exact prior benchmark permits one in-flight write per shard. The
concurrent arm permits four and reports the actual scheduler groups and
barriers. Runtime latency, storage parity and production promotion remain
open. [Phase 8.2](docs/PHASE8_2.md).
