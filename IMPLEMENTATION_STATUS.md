# Implementation status

## Parallel development · Iteration 28

Native now reads directly into exclusive page payloads and allocates and
copies copy-on-write pages outside the cache mutex. The sustained fixture
reused 2,474,895 read payloads. The previous 1120–1130 s hotspot passed at
24.708 ms. The 20-minute run offered 1,300 requests/s and recorded 90,145
generator misses. Overall write p99 was 145.938 ms, and 62 of 120 windows
missed 50 ms. The host and delivered load differed substantially from
Iteration 27. All 32 sampled receipts replayed.
[Trace, measured workload, and replay](docs/benchmarks/phase16-parallel-iteration28/README.md)

## Parallel development · Iteration 27

Background checkpoints now take bounded write turns within a Native
shared WAL domain. The 20-minute unthrottled run at 1,300 requests/s
reached 28.810 ms write p99, with five of 120 windows at or above 50 ms.
The previous 1160–1170 s hotspot improved to 52.779 ms. The longest
physical WAL sync was 46.458 ms, and background dirty-flush p99 fell to
48.536 ms. All 32 sampled receipts replayed.
[Burst trace, sustained run and replay](docs/benchmarks/phase16-parallel-iteration27/README.md)

## Parallel development · Iteration 26

Soft shared-WAL checkpoints now flush their captured dirty pages on the
background worker. The 20-minute unthrottled run at 1,300 requests/s moved
all 1,420 flushes and lowered committer preparation p99 from 46.353 ms to
0.227 ms. Both previously targeted windows passed. Overall write p99
rose to 34.390 ms and eleven of 120 windows missed 50 ms. A late burst
included a 401.819 ms physical WAL sync and two worker flushes above two
seconds. All 32 sampled receipts replayed.
[Checkpoint trace, sustained run and receipt replay](docs/benchmarks/phase16-parallel-iteration26/README.md)

## Parallel development · Iteration 25

The Native coordinator can collect up to four shard submissions within
the existing two-millisecond window when adaptive grouping is active
with zero fixed dwell. The full unthrottled run at 1,300 requests/s used
14.0% fewer WAL barriers and reached 30.637 ms write p99. Seven of 120
ten-second windows reached 50 ms. The prior 740–750 s hotspot improved
to 51.671 ms. A new series of physical WAL stalls drove the worst window
to 205.404 ms. All 32 sampled receipts replayed.
[Trace, sustained benchmark and receipt replay](docs/benchmarks/phase16-parallel-iteration25/README.md)

## Parallel development · Iteration 24

The 407.828 ms Native sync in Iteration 23 overlapped a macOS Software
Update mount on the same APFS container. The host-controlled 20-minute
unthrottled rerun used the same executable and reached 33.077 ms write
p99 at 1,300 requests/s. Eight of 120 ten-second windows reached 50 ms.
The longest physical sync was 55.259 ms and all 32 sampled receipts
replayed.
[Host correlation and every-window result](docs/benchmarks/phase16-parallel-iteration24/README.md)

## Parallel development · Iteration 23

The server leaves business request quotas to the application. A local
probe verified one organization's 32 user partitions across four physical
shards with zero rate refusals on both backends. Native's opt-in adaptive
group commit now also considers estimated unbatched WAL demand. The
20-minute unthrottled run at 1,300 requests/s reached 34.996 ms write p99,
with 12 of 120 ten-second windows at or above 50 ms. All 32 sampled
receipts replayed.
[Tenant policy and Native benchmark](docs/benchmarks/phase16-parallel-iteration23/README.md)

## Parallel development · Iteration 22

Native sparse tracing accounts for long physical WAL syncs across a
full capacity run. The shared background profile batches a larger soft
WAL interval while preserving explicit hard caps. At 1,300 requests/s,
the guarded 20-minute rerun reached 35.836 ms write p99, with 11 of 120
ten-second windows at or above 50 ms and all 32 sampled receipts replayed.
[WAL sync trace and sustained result](docs/benchmarks/phase16-parallel-iteration22/README.md)

## Parallel development · Iteration 21

Native checkpoint tracing isolated foreground dirty-page writes and
measured queueing behind physical WAL sync. Extending the active adaptive
singleton wait from one to two milliseconds reduced barrier count in the
20-minute, 1,300 requests/s run with compact WAL and background
checkpoints. Full-run write p99 reached 47.809 ms and 29 of 120 ten-second
windows were at or above 50 ms. All 32 sampled receipts replayed.
[Checkpoint trace and sustained rerun](docs/benchmarks/phase16-parallel-iteration21/README.md)

## Parallel development · Iteration 20

The opt-in Native background checkpoint profile sizes the dirty cache to
the local checkpoint threshold and runs soft shared-WAL checkpoints'
ordered barriers on a worker. At 1,300 requests/s it eliminated measured
foreground pressure writeback and brought 20-minute write p99 from 89.724
to 51.032 ms. The strict 50 ms gate remains open. All 32 sampled receipts
replayed.
[Writeback trace and sustained rerun](docs/benchmarks/phase16-parallel-iteration20/README.md)

## Parallel development · Iteration 19

Compact Native WAL with adaptive grouping reached 89.724 ms write p99 in
a clock-qualified 20-minute run at 1,300 requests/s. It missed the 50 ms
target in 100 of 120 ten-second windows. The largest bursts coincided
with pressure writeback across shards and growing queues. All 32 sampled
receipts replayed.
[Sustained run and window traces](docs/benchmarks/phase16-parallel-iteration19/README.md)

## Parallel development · Iteration 18

Compact Native WAL reached 47.869 ms write p99 against 78.080 ms for
reference WAL in one clock-qualified five-minute pair at 1,300 requests/s.
Both arms used adaptive grouping and replayed all 32 sampled receipts.
Compact met the aggregate 50 ms target and crossed it in three ten-second
windows. Longer and dedicated-host qualification remains open.
[Matched results and raw captures](docs/benchmarks/phase16-parallel-iteration18/README.md)

## Parallel development · Iteration 17

Benchmark traces identify foreground flushes of old dirty pages as the
source of long Native pre-WAL writeback stalls. The experimental
`native-bounded-writeback` feature reduces large flushes for fitting
commits. It cut pre-WAL intervals of at least 5 ms by 80% across three
local pairs, with higher HTTP p99. Each arm used adaptive WAL grouping.
[Writeback evidence and recovery checks](docs/benchmarks/phase16-parallel-iteration17/README.md)

## Parallel development · Iteration 16

The Native capacity fixture aligns generator, server, and storage records
on a shared monotonic clock. The opt-in adaptive shared-WAL policy now
allows a bounded observation-relative wait at zero fixed dwell when
physical sync pressure is high. All three local matched runs reduced
barriers and write p99. The strict 50 ms target and sustained qualification
remain open.
[Native write trace and paired runs](docs/benchmarks/phase16-parallel-iteration16/README.md)

## Parallel development · Iteration 15

Native shared WAL appends for one known shard now validate and update just
that shard's frontier. The update still occurs after successful sync. New
shards and multi-frame groups preserve staged validation. The checkpoint
reclamation fixture now waits for the automatic frontier before triggering
the next rotation. Isolated allocations fell, while the paired HTTP tests
recorded higher write tails in both candidate arms.
[Verification and performance evidence](docs/benchmarks/phase16-parallel-iteration15/README.md) ·
[Native development plan](docs/native/NEXT_ITERATIONS.md)

## Parallel development · Iteration 14

The opt-in declarative agent runtime reuses task checkpoints, registered tool
execution and inbox delegation. Native WAL instrumentation and writer lane
wait metrics expose the time spent in durable groups and selected queues.
The iteration also extends the regression registry, verifies Native replay
and derived-file recovery, and resumes the pinned HotpotQA corpus.
[Implementation and local evidence](docs/benchmarks/phase16-parallel-iteration14/README.md)

## Parallel development · Iteration 13

Native producer-side document encoding, bounded writer background progress, durable tool execution and reference-based agent context checkpoints are experimental or opt-in. The existing SQLite WAL/FULL production profile applies. The regression and invariant registries cover the new contracts and record finite verification assumptions. [Implementation and local evidence](docs/benchmarks/phase16-parallel-iteration13/README.md)

## Parallel development · Iteration 9

The legacy Zipformer path now primes the recognizer before captured PCM and skips
empty speech endpoints. The Voice Duplex reviewer uses the shard-local
reviewed-transcript publication path. Policy metadata, scheduled fenced expiry,
checkpoint continuation and exact numeric materialization reuse the existing
memory, maintenance, workflow and query paths. Local verification evidence and
remaining qualification are tracked per workstream.
[Iteration 9 report](docs/benchmarks/phase16-parallel-iteration9/README.md)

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

This records the original Phase 1 cutoff. Later work delivers bounded resource accounting, retention and schema maintenance for specific paths. The [Phase 15 audit](#foundational-correctness-audit) separates verified capabilities from remaining work.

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
The partition storage policy retains SQLite in production and keeps
redb available in the research crate. Further redb runtime integration is deferred pending a current product requirement. Dedicated workload qualification follows the [current production gates](docs/PRODUCTION_READINESS.md). See the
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
workspaces at this cutoff. Dedicated-host and Linux controls follow the [current production gates](docs/PRODUCTION_READINESS.md). Additional redb integration and I/O hint experiments are deferred. See the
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
cursors. At the original Phase 8 cutoff the adapter excluded voice, memory and SQL. Phase 8.2 added voice and memory. General native SQL remains open. SQLite is the production default.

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

At the Phase 8.1 cutoff, voice, general indexing, catalog-wide backup and
integrated shared-WAL reclamation were still open. Phase 8.2 addresses these
contracts and measures process RSS separately from native memory admission.
[Phase 8.1 report and milestones](docs/PHASE8_1.md).

## Phase 8.2 · Runtime, shared durability and multi-model foundations

The native adapter preserves independently durable logical requests in a scheduler group. The runtime now uses bounded WAL-backed dirty pages and records correlated dispatch, page lookup, checkpoint and acknowledgement evidence. Primary documents, declared indexes, idempotency receipts and ordered outbox events share the transaction. Feature-gated graph adjacency and Float32 vectors also participate. Native voice, memory, catalog restore, interrupted-operation recovery and snapshot-safe freelist persistence have integration tests.

The shared-domain experiment uses actual native shard transactions, segment frontiers and bounded retention. It remains opt-in. SQLite remains the production backend. The sustained fixture, supplementary device-barrier control, hardware and platform qualification conditions govern any future promotion decision. [Phase 8.2 implementation and measurements](docs/PHASE8_2.md)

## Phase 8.3 · Integrated shared durability

The embedded native runtime can select independent, grouped or global WAL domains. Layout bindings and retained segments are validated before replay. Catalog backup archives the quiescent logical shard contents and the ordered durability layout, then restore creates new domains and rotates the event generations. The opt-in checkpoint scheduler spreads shard thresholds and writes limited dirty batches during idle intervals. The runtime harness records process and allocator memory, logical record and WAL image bytes, native and SQLite synchronization activity and per-request latency histograms. [Phase 8.3 evidence](docs/PHASE8_3.md)

On the four-shard five-minute fixture, global WAL reduced physical synchronization calls per native transaction from 0.750 to 0.691 and write p99 from 637.53 ms to 369.10 ms relative to independent WALs. The eight-shard twenty-minute candidate sustained 8,319.95 written rows/s with zero refusals and bounded WAL retention. Its write p99 reached 121.63 ms and observed RSS continued rising. The production thresholds remain open, and SQLite is the default. [Production gates](docs/native/PRODUCTION_READINESS.md) · [Verification](docs/benchmarks/phase8-3-native/verification/README.md)

The follow-up added background checkpoint barriers, earlier successor-header preparation, empty-branch reclamation and budgeted page-image reuse. The delivered native build reached 44.04 ms write p99 with zero refusals in the low-load-start five-minute run. In the higher-load-start twenty-minute run, RSS peaked at 68.4 MiB and the final three quarter medians stayed between 47.1 and 48.2 MiB. Write p99 still exceeded 50 ms in that run. [Follow-up measurements](docs/benchmarks/phase8-3-native/followup/report.md) · [Follow-up verification](docs/benchmarks/phase8-3-native/followup/verification/README.md)

## Phase 8.4 · Low-amplification persistence and durability pipelining

The native runtime can experimentally coalesce dirty data pages, prepare the checksummed WAL envelope on the producing shard, append independently recoverable compact envelopes, and store packed durable events read by the existing replay API. The B+tree retains its copy-on-write and snapshot contracts. Recycled payload allocations now serve copy-on-write directly, and tree and allocator counters attribute work within each logical transaction. The runtime compares the successive native arms alongside both SQLite synchronization profiles. SQLite remains the production default. [Implementation and gates](docs/PHASE8_4.md) · [Measurements](docs/benchmarks/phase8-4-native/report.md)

## Phase 8.5 · Targeted qualification and attribution

On the macOS qualification host, the experimental native profile with 64 bounded harness read slots passed three 20-minute windows at four shards and 1,300 offered requests/s. All three sustained roughly 8,320 rows/s with zero refusals, expiries or worker errors, 2.49 ms read p99 and 25.17–26.21 ms write p99. Peak RSS was 51.45–54.80 MiB. The original 32-slot two-hour reference met aggregate latency and maintained stable late-window median RSS, with a 71.52 MiB whole-process peak. Its 260 read and 95 write refusals missed the admission gate. All 44 compression arms verified recovery, six voice controls and the mixed native application workload ran, and workspace and standalone verification passed. SQLite remains the production default. [Qualification report](docs/benchmarks/phase8-5-native/report.md) · [Reproduction](docs/benchmarks/phase8-5-native/README.md) · [Production gates](docs/native/PRODUCTION_READINESS.md)

## Phase 8.6 and Phase 9

The experimental graph API executes bounded plans against an authenticated collection on either SQLite or the native adapter. Graph and document writes share a shard transaction with indexes, outbox and idempotency. Historical graph facts distinguish valid time from the recording interval. The runtime can combine current preferences, product exclusions, evidence and exact vector scores. Python, JavaScript and Dart interoperated against the same SQLite graph through the production server. SQLite is the default backend.

The frozen 64-slot native release completed the two-hour run with stable late-window RSS and bounded WAL. Latency and admission failed on this host. Native storage remains experimental.

Both backends completed a one-million-node, one-million-edge graph with bounded queries. Native required one idempotent bulk retry at its WAL retention limit. The graph-filtered exact ranking returned all labeled products at K=2 across six scenarios with zero hard-constraint violations. Three sustained mixed document/graph/replay profiles verified every acknowledged event after reopening, while bounded graph reads still returned overloads.

[Graph interfaces and contract](docs/PHASE9_GRAPH.md) · [Correctness and SDK evidence](docs/benchmarks/phase9-graph/verification/README.md) · [Native qualification and operational limits](docs/PHASE8_6.md)

The frozen graph candidate passed 131 default, 248 all-feature and 22 standalone Rust tests on macOS. The full shared workspace passed 163 default and 284 all-feature tests. Both passed strict Clippy, formatting and release builds. An ARM64 Linux VM passed 28 additional v2 graph tests. The release CLI passed live Python, JavaScript and Dart interoperability against one default SQLite database. [Test outputs and source fingerprints](docs/benchmarks/phase9-graph/verification/README.md)

## Phase 10 · Vector and full-text retrieval

A collection definition selects a document, graph-node or vector source and a single embedding space. The authenticated runtime adds exact scoring, bounded HNSW, positional BM25, phrase and identifier matching, graph eligibility, rank fusion and finalized-turn search on SQLite and experimental native storage. Authoritative mutations and visibility changes commit together. Readers can stream exact scores or rebuild the derived indexes after restart. The Rust, Python, JavaScript and Dart clients exercised the same records across HTTP and WebSocket on both backends. [Implementation and API](docs/PHASE10_VECTOR_FULLTEXT.md) · [Index and recovery contract](docs/vector/CONSISTENCY.md)

The 100,000-product embedded HNSW experiment measured 0.978 Recall@10 and 1.82 ms p95 using 158.6 MiB of resident arrays. The authenticated runtime caps an index at 96 MiB. Uniform synthetic vectors had substantially lower recall at the same dimensions. On 300 independently judged SciFact queries, the embedded text engine reached 0.662 nDCG@10. SQLite remains the production default. [Measured targets and limits](docs/vector/BENCHMARKS.md) · [Text comparisons](docs/fulltext/BENCHMARKS.md) · [Production readiness](docs/native/PRODUCTION_READINESS.md)

The SQLite and native 20-minute mixed retrieval windows each accepted every scheduled operation and recovered all 12,000 acknowledged events. Database-side fenced context p95 was 5.07 ms and 4.91 ms respectively. The fixture schedules two voice operations per second alongside graph, document and vector writes, replay and rebuilds. [Sustained timings and resource counters](docs/benchmarks/phase10-vector-fulltext/mixed/README.md)

Verification passed on macOS ARM64 with 171 default workspace, 303 all-feature workspace and 23 standalone research tests. Formatting, strict Clippy, locked release builds and live authenticated SDK interoperability passed. The focused suite verified acknowledged search mutations after process termination. [Verification ledger](docs/benchmarks/phase10-vector-fulltext/verification/README.md)

## Phase 10.1 · Scalable retrieval

The planner exposes candidate source, selection reason, completeness and fallback. Published disk snapshots support Int8 and Float16 representations with source-bound exact reranking. Both backends served one million clustered Int8 vectors with roughly 1.8–1.9-second p95. Process peak RSS was 9.47 MiB on SQLite and 36.44 MiB on native. The Float16 arms hit explicit scan and exact fallback limits. Compact lexical retained charge fell by 81.35% on SciFact with identical ordered results. [Architecture and raw evidence](docs/PHASE10_1_SCALABLE_RETRIEVAL.md)

## Phase 11 · Unified GraphRAG

Versioned ingestion stages privately, publishes each bounded source in one shard transaction, and invalidates replaced or deleted evidence. Authorized context combines typed retrieval, current quotations, temporal paths and optional fenced voice history. The existing agent and protocol transports expose the workflow. Focused tests cover crash and backup resume, concurrent staging, provenance, corrections, source deletion and scoped provider results. SQLite remains the production default. [GraphRAG implementation](docs/PHASE11_GRAPHRAG.md) · [Benchmark evidence](docs/benchmarks/phase11-graphrag/README.md)

Both backends returned identical ordered evidence on 384 HotpotQA query profiles. Exact vectors reached 0.820 Recall@3 and hybrid reached 0.773. Both backends completed all 10,800 workflows at 60/s with context p95 below 9 ms in a three-minute control. Neither attained the 180/s qualification gate on the shared host. [Detailed evaluation](docs/graphrag/BENCHMARKS.md)

Verification passed 173 default workspace, 321 all-feature and 23 standalone research tests. Formatting, strict Clippy, the locked release builds and live SDK, CLI and scoped MCP interoperability passed. [Verification ledger and reproduction](docs/benchmarks/phase11-graphrag/README.md#final-release-and-regression-evidence)

## Phase 10.2 · Retrieval performance

The frozen V3 executable reproduced V2's HotpotQA ordering and passed the matched 60-workflow/s controls on both backends. Native met the original V3 180-workflow/s gate with 22 refusals. SQLite missed it with eight scheduler misses. Disk IVF at 32 probes attained 0.950 mean Recall@10 on 100K ESCI vectors with 18.08% of the artifact's bytes at p95. The native clustered million-vector arm reached 68.94 ms p95 at one probe with 1.000 Recall@10 across 24 holdouts. The SQLite arm reached 246.92 ms on the same configuration. The existing hybrid defaults remain active. Reader queue and service spans are available through opt-in timing. [Phase 10.2 report](docs/PHASE10_2_RETRIEVAL_PERFORMANCE.md)

## Phase 12 · Intelligent persistent memory

SQLite and experimental native support idempotent memory writes, explicit corrections, supersession, scoped inspection, history, and bounded recall. A recall can use BM25, exact embeddings, typed predicates, validity and recorded time, checked GraphRAG sources and fenced conversation context. Stable agent identities isolate private memory through key rotation. The SDKs, scoped CLI, MCP, installed skill assets and native Studio memory inspector passed their local probes. Bounded recall, historical retention and expiry cleanup limits are documented. [Phase 12 report](docs/PHASE12_INTELLIGENT_MEMORY.md) · [SDK and Studio evidence](docs/benchmarks/phase12-memory/README.md)

The final release recovered acknowledged revisions after a process kill on both backends. At 60 workflows/s, SQLite completed 10,797 of 10,800 and native completed 10,796, with no scheduling misses and three and four server refusals respectively. Both passed the documented gate. Peak sampled RSS was 25.89 MiB SQLite and 33.41 MiB native. The final regression matrix passed 181 default, 331 all-feature and 23 standalone tests. [Mixed results](docs/memory/BENCHMARKS.md#final-release-repeat) · [Verification ledger](docs/benchmarks/phase12-memory/workspace-complete/summary.jsonl)

## Agent ecosystem

The agent interface adds authenticated capability discovery, versioned tools, the Rust CLI, MCP transports, installable skills, remote SDK methods and optional Studio to the existing runtime. SQLite remains the production backend. Discover graph capabilities on graph-enabled builds and consult Phase 9 for their qualification status.

| Milestone | Current implementation |
| --- | --- |
| E1–E2 | Scoped discovery and tool execution, Rust JSON/JSONL interface, structured errors, deadlines and existing local owner operations |
| E3 | Stdio and authenticated Streamable HTTP, capability-filtered tools, resources and prompts, and loopback OAuth verification |
| E4 | Eleven validated Agent Skills, a portable install and stdio profile, and optional client configuration adapters |
| E5 | Feature-gated temporal graph, exact and hybrid vector retrieval, private and project memory, and bounded selective context |
| E6 | Scoped SDKs for Rust, Python, JavaScript/TypeScript and Dart/Flutter. Verified Apple Silicon packages include one Rust transport for Python and Flutter. [SDK verification](docs/benchmarks/agent-ecosystem/macos-packaged-sdks.md) |
| E7 | Native Rust AppKit dashboard for macOS and optional browser workspace. Both use the scoped Agent API and separate operator listener. |
| E8 | Verified local macOS arm64 and Linux amd64 CLI archives, native Windows CI configuration, opt-in SLSA signing and verification receipts, validated MCP metadata template |

The runtime provides durable agent identities, SQLite memory expiration and scheduled cleanup, optional local inference tools with explicit text sharing, and deterministic balanced context selection. Studio has a separate opt-in loopback listener for operator metrics, credentials and managed SQLite backups. Sustained audio and retrieval captures record successful delivery, missed scheduling slots and overloads. The client-neutral verification covers portable installation, scoped stdio and a disposable HTTPS issuer. Hosted Windows execution, signed provenance, a deployed issuer and dedicated-host load qualification are tracked in the checklist.

Release qualification now checks that both MCP reports match the archived executable before signing. The Windows installer and Studio stub passed MSVC cross-checks, and the deployed verifier passed all supported MCP revisions against a disposable private-CA issuer. The sustained benchmark pins the executable and waits for clients to warm before measuring. [Windows preflight](docs/benchmarks/agent-ecosystem/windows-msvc-preflight.json) · [HTTPS verifier](docs/MCP.md#verify-a-deployed-gateway) · [Dedicated-host run instructions](docs/benchmarks/agent-ecosystem/README.md#dedicated-host-repeat)

[Agent architecture](docs/AGENT_ECOSYSTEM.md) · [Agent verification](docs/benchmarks/agent-ecosystem/README.md) · [Distribution](docs/DISTRIBUTION.md)

## Phase 15 · Consolidated stabilization

The [backlog](TODO.md) preserves the original task identifiers, classifies the open work and splits verified subtasks from broader requirements. Past pass and failure captures retain their original workload and executable. The [production readiness criteria](docs/PRODUCTION_READINESS.md) now provide one reference for repeated SQLite, retrieval and distribution qualification. [Native promotion gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates) remain independent.

### Foundational correctness audit

| Item | Verified implementation | Remaining scope |
| --- | --- | --- |
| P1-08 | SQLite shard writers default to strict WAL/FULL. The explicit `balanced` configuration uses WAL/NORMAL only for those writers. Catalog, backup and maintenance writers retain FULL. RAM-only ephemeral operations and native barrier-before-ack behavior retain their existing contracts. [Focused profile verification](docs/benchmarks/phase15-stabilization/foundation/README.md) · [Sync evidence](docs/native/DURABILITY_CONTRACTS.md) | Balanced can lose recent acknowledged writes after a system crash or power loss. Qualify that behavior before deploying balanced. Sync-off disk work is deferred. |
| P1-09 | Runtime-wide write admission charges the retained decoded payload through worker completion, with separate bulk and reserved voice budgets. Queued expiry leaves no document, event or receipt. An entered write may return `WRITE_OUTCOME_UNKNOWN`, and the test verifies atomicity after reopen. SQLite `SQLITE_FULL` rolls back records, receipts and events and permits a keyed retry after capacity returns. A Linux tmpfs run verified HTTP 507. [Focused deadlines and budget tests](docs/benchmarks/phase15-stabilization/foundation/README.md) · [Retry contract](docs/TRANSACTIONS.md) · [Real exhaustion trace](docs/PHASE6.md) | A configured disk headroom policy and production-scale resource measurement across network, query scratch and background maintenance remain open. Applications retry an ambiguous write with the original idempotency key. |
| P1-11 | SQLite journals a tenant purge before derived cleanup, revokes live access and resumes pending intent on retry or startup. Startup diagnostics identify the database, schema step and attempted version, with rollback on migration failure. Frozen SQLite tests verified legacy memory reindex, old-writer rejection at catalog schema 7 and rollback by restoring a pre-upgrade archive. Phase 15.1 adds Native purge with a separate schema 8 compatibility guard. [Focused SQLite purge and migration](docs/benchmarks/phase15-stabilization/verification/phase5-focused.log) · [Frozen schema 7 upgrade](docs/benchmarks/phase15-stabilization/verification/upgrade.log) · [Native purge tests](docs/benchmarks/phase15-1-stabilization/purge/README.md) | Qualify cleanup and the operator path on deployment layouts. Native equivalents for SQLite-only schema management and event-retention configuration remain open. Backups retain their own policy. |
| P1-12 | Bounded structured document queries use the same typed predicates and page contract on SQLite and Native. Phase 15.1 overlay tests exercise primary-key seeks, inclusive ranges, scalar equality, tenant and partition isolation, unauthorized collection access, counts, sums and deadline behavior. The Native named-index and local owner SQL APIs retain their separate scopes. [Structured query contract](docs/STRUCTURED_QUERIES.md) · [Focused overlay verification](docs/benchmarks/phase15-1-stabilization/query/README.md) | Arbitrary field-index selection, richer predicates and grouped or full-collection aggregation remain open. Each page observes its own snapshot. |
| P1-13 | Startup verifies the bundled JSONB capability. Runtime document decoding validates serialized JSON text, and hot identity, version and timestamp fields in runtime domain tables have dedicated columns and indexes. [SQLite document schema](crates/relay-core/src/sqlite.rs) · [Replay index](crates/relay-core/src/maintenance.rs) · [Operations and DDL tests](crates/relay-core/tests/phase5.rs) | JSONB-backed documents and general hot document projections remain open. Choose additional indexes using measured query usage. |
| P8-12 | Slotted-page compaction, empty B+tree branch reclamation, post-snapshot page reuse and covered shared-WAL reclamation run in the native kernel. Rolling key windows and interrupted checkpoint tests verify their distinct contracts. [B+tree implementation](crates/relay-storage-native/src/btree.rs) · [Rolling window test](crates/relay-storage-native/tests/power_model.rs) · [Shared WAL tests](crates/relay-storage-native/src/shared_wal/tests.rs) | Online file compaction and underfull-page merging are deferred until measured space pressure justifies the change and its crash-safety work. |
| P8-13b | Experimental native supports durable voice, legacy memory and Phase 12 persistent memory. Tests exercise snapshots, scopes, cross-backend backups and conversion. [Voice tests](crates/relay-core/tests/voice.rs) · [Persistent memory tests](crates/relay-core/tests/phase12_persistent_memory.rs) · [Layout conversion](crates/relay-core/tests/layout_conversion.rs) | General native SQL and full index/query parity remain open. |

The frozen Phase 12 verification ledger records `cargo test --locked --workspace`, its all-feature counterpart, focused native feature checks, and the standalone research suite against the archived source inventory. The earlier Phase 6 and Phase 8.6 evidence records the real Linux tmpfs outage and the macOS and ARM64 Linux VM migration checks. [Regression commands and outcomes](docs/benchmarks/phase12-memory/workspace-complete/summary.jsonl) · [Capacity fixture](docs/PHASE6.md) · [Linux conversion capture](docs/benchmarks/phase8-6-native/operations/linux-desktop-functional.log)

Phase 15 focused core runs passed 24 default and 53 all-feature library tests on macOS. Separate structured query evidence covers two all-feature core cases, the scoped SQLite query plan and one authenticated network case. Nine default Phase 5 tests covered purge and migration, including injected cleanup failure and rollback of a failed migration step. These are focused runs. [Foundational logs](docs/benchmarks/phase15-stabilization/foundation/README.md) · [Structured query captures](docs/STRUCTURED_QUERIES.md#verification) · [Phase 5 focused output](docs/benchmarks/phase15-stabilization/verification/phase5-focused.log)

### Persistent memory and upgrade

Ordered shard-local postings discover targeted memories beyond the original 64-record prefix. Updates, forgetting and expiry write affected postings with the authoritative state. Bounded reindex resumes its durable cursor after reopen and exposes coverage until a legacy collection is indexed. Candidate materialization and evidence authorization are rechecked before reply. Focused memory integration passed seven default and eight native-enabled cases. A backward-compatibility probe indexed 72 records from a frozen SQLite release in 18 pages, found a late record in scope, denied reader reindex and confirmed the earlier binary opens the restored pre-upgrade archive. [Integration coverage](crates/relay-core/tests/phase12_persistent_memory.rs) · [Reindex reopen output](docs/benchmarks/phase15-stabilization/foundation/core-default.log) · [Upgrade artifact](docs/benchmarks/phase15-stabilization/verification/upgrade.log)

The optional credential-scoped expiry scheduler passed a runtime test for deletion within its configured tenant, preservation of unrelated tenant data, removal counters and clean shutdown. Phase 15 repeated the 45-scenario memory fixture on both backends and recovered all 55 labeled current facts, with micro precision 0.579. The candidate's live interoperability and forced-process recovery checks passed on SQLite and native. Automating consolidation, a single graph-plus-memory round trip and longer maintenance contention qualification remain open. [Maintenance contract](docs/memory/CONSOLIDATION.md) · [Scheduler test](docs/benchmarks/phase15-stabilization/workspace/tests-default.log) · [Quality metrics](docs/benchmarks/phase15-stabilization/quality/summary.json) · [SQLite interoperability](docs/benchmarks/phase15-stabilization/verification/interop-sqlite.log) · [Native interoperability](docs/benchmarks/phase15-stabilization/verification/interop-native.log)

The sustained SQLite and native comparison fixtures, Linux VM operations, process-crash tests, vector quality results and packaging checks each qualify their recorded conditions. Dedicated hardware, native power interruption, hosted Windows, signed provenance, deployment-equivalent transport and publication approvals remain open. [SQLite qualification](docs/PRODUCTION_READINESS.md#sqlite-workloads) · [Release evidence](docs/DISTRIBUTION.md#phase-15-release-evidence)

Phase 15 verified 100,000-record highly selective memory recall on both backends and retained explicit incomplete status for unfiltered queries. The 100,000-vector uniform comparison and independent memory ranking experiment supported keeping the existing opt-in IVF and default context ranking. The 638-source shared GraphRAG fixture kept verified evidence and recorded the cold identifier fallback bound. The frozen 20-minute SQLite reference and the first candidate three-minute paired series missed the scheduling gate. Local results and their dependencies are reported with their exact executables. [Phase 15 report](docs/PHASE15_STABILIZATION.md)

The lower-overlap SQLite repeat completed 10,790 of 10,800 arrivals, with 7.97 ms context p95, 28.64 MiB peak sampled RSS and three scheduling misses. Dedicated sustained qualification remains open. The final Rust verification ledger contains 194 default workspace, 345 all-feature workspace and 23 standalone research tests passed, plus strict Clippy, formatting and locked release builds. The paired upgrade, expiry, SDK and MCP probes passed with the same pinned runtime. [Verification and workload artifacts](docs/benchmarks/phase15-stabilization/README.md)

## Phase 15.1 · Parity and qualification follow-up

SQLite remains the production default with WAL/FULL. The independent Native promotion gates remain active. Future work follows the parallel development policy. [Stabilization report](docs/PHASE15_STABILIZATION.md) · [Parallel roadmap](docs/ROADMAP.md#parallel-development-and-release-qualification) · [Native promotion gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates)

| Requirement | Status and evidence |
| --- | --- |
| Standalone Native kernel and lexical analyzer | **Implemented and verified.** The locked kernel example links without SQLite. It completed 64 timed commits on a two-shard shared WAL and checked the latest acknowledged values after reopen. Rust unicode61 matched bundled FTS5 tokens and positions for all valid Unicode scalars. The SciFact replay preserved all 300 ordered top-ten rankings. [Independence audit](docs/native/NATIVE_INDEPENDENCE.md) · [SciFact parity](docs/benchmarks/phase15-1-stabilization/independence/scifact-parity.json) |
| Full Native application independence | **Failed acceptance.** The integrated executable statically links bundled SQLite. The live, archived and restored Native fixtures contain a SQLite-format `catalog.db` for startup, authorization, tenant routing and metadata. Native shard payloads and backup streams use the Rust kernel. [Cargo, static symbols and clean-root probe](docs/benchmarks/phase15-1-stabilization/independence/README.md) |
| Bounded document query parity | **Implemented and verified.** The frozen Phase 15 source plus query overlay passed SQLite plan, SQLite and Native parity, native named-index, and scoped HTTP tests. Counts and numeric sums apply to one page. [Exact scope and overlay evidence](docs/benchmarks/phase15-1-stabilization/query/README.md) |
| Resumable Native tenant purge | **Implemented and verified.** Local tests covered independent and global WAL, ambiguous barrier recovery, an unclean exit after the durable intent, stale replay cursors, model records, credentials, derived state and archive boundaries. Catalog schema 8 protects the live-root cleanup and cursor contract. [Focused purge evidence](docs/benchmarks/phase15-1-stabilization/purge/README.md) · [Retention and erasure boundaries](docs/memory/PRIVACY.md) |
| Shared-host workload acceptance | **Failed acceptance in the archived Phase 15 samples.** The frozen 20-minute SQLite reference recorded 118 scheduling misses. The candidate three-minute SQLite repeat recorded three and the Native sample recorded 15. Diagnose those misses before attributing them to storage. [Historical workload results](docs/PHASE15_STABILIZATION.md#phase-15-candidate-windows) |
| Matched scheduling investigation and local controls | **Implemented and verified.** All eight serial controls reconciled, with zero scheduling misses in either generator-only arm or any of the six three-minute HTTP windows. The Phase 15.1 SQLite candidate had one retrieval permit refusal at 8.91 ms context p95. Native completed the entire window at 7.96 ms context p95. The historical gaps were before dispatch. Dedicated long-window reproducibility and separate generator and service hosts remain pending. [Matched measurements](docs/benchmarks/phase15-1-stabilization/local-controls/report.md) |
| Indexed selective memory repeat | **Implemented and verified.** At 1,000, 10,000 and 100,000 records, the final embedded candidate ranked every targeted subject and rare-term result first on both backends, exposed incomplete broad queries and verified scope, history and forgetting after reopen. [Scale records](docs/memory/BENCHMARKS.md#phase-151-frozen-candidate-repeat) |
| Timeout and lost-acknowledgement recovery | **Implemented and verified.** Integrated tests covered expiry before execution and ambiguous in-flight timeout on both backends. The pinned CLI also verified an unread HTTP response, process termination, reopen and original-identity retry without duplicate records or events. Physical power-loss testing remains an independent gate. [Transaction contract and evidence](docs/TRANSACTIONS.md) |
| Integrated regression and local packaging | **Implemented and verified.** Formatting, strict Clippy, 197 default workspace tests, 355 all-feature workspace tests, 23 standalone research tests and locked release builds passed. The pinned binary passed live SDK, CLI, MCP, installed-skill and macOS Studio checks. Both backends passed schema 7 upgrade, schema 8 downgrade rejection, pre-upgrade backup restore and forced-exit durability checks. The extracted macOS archive matched the tested candidate digest. [Workspace ledger](docs/benchmarks/phase15-1-stabilization/workspace/summary.jsonl) · [Live checks](docs/benchmarks/phase15-1-stabilization/verification/) · [Archive report](docs/benchmarks/phase15-1-stabilization/release-local/archive.json) |
| Maintenance during sustained foreground load | **Qualification pending.** Bounded expiry, reindex, checkpoint, backup and purge have functional coverage. The mixed workload exercises periodic indexing and foreground voice, graph and memory traffic. Scheduled expiry, retention and backup contention together still need a sustained representative run. [SQLite workload criteria](docs/PRODUCTION_READINESS.md#sqlite-workloads) · [Memory maintenance contract](docs/memory/CONSOLIDATION.md) |
| Broader corpus and index qualification | **Qualification pending.** Keep the existing indexed memory ranking and opt-in IVF. Earlier ranking and uniform-vector failures remain part of the acceptance record. Independent larger and wider workloads, selective filters and concurrent index maintenance still need dedicated qualification. [Memory benchmark](docs/memory/BENCHMARKS.md#phase-15-indexed-candidate-qualification) · [Vector benchmark](docs/vector/BENCHMARKS.md) |
| Dedicated and deployment qualification | **Externally blocked.** Dedicated SQLite long runs, dedicated Linux Native qualification, device power-loss testing, hosted Windows, signed provenance and public-CA MCP need the required hosts or deployment. Publication and Native promotion require explicit approval. [Host availability](docs/PRODUCTION_READINESS.md#phase-151-host-availability) · [Distribution gates](docs/DISTRIBUTION.md#phase-15-release-evidence) |

## Phase 15.2 · Native-only release boundary

| Requirement | Status and evidence |
| --- | --- |
| SQLite-free Native application artifact | **Implemented and verified on Apple Silicon.** The pinned Native CLI and extracted ZIP had no SQLite dependency, symbol, build artifact, filesystem signature or execution fallback in the tested workflows. The dual build selected SQLite with WAL/FULL by default and confirmed positive linkage and file signatures. The Phase 15.1 audit remains the failed result for the earlier executable. [Phase 15.2 release proof](docs/benchmarks/phase15-2-stabilization/README.md#native-only-application-release) · [Phase 15.1 result](docs/native/NATIVE_INDEPENDENCE.md#independence-acceptance) |
| Native catalog and service restart | **Implemented and verified locally.** The same release exercised scoped credential checks, documents, bounded structured queries, graph, ANN, lexical search, GraphRAG, voice, memory, replay and format 4 archive restoration. The prior replay cursor was rejected after restore. Both executables passed unread-acknowledgement process termination and original-identity retry. [Application fixture](docs/benchmarks/phase15-2-stabilization/native-independence-final/native-runtime.json) · [Recovery and packaging evidence](docs/benchmarks/phase15-2-stabilization/README.md#native-only-application-release) |
| Legacy Native catalog migration | **Implemented and verified locally.** Both pinned legacy archive versions converted through the SQLite-enabled offline path and reopened on the isolated Native-only release. Focused Native-only and dual tests exercised interrupted archive and restore, retained subscription and signer state, and pending purge recovery. Deployment-layout migration and rollback qualification remain pending. [Archive checks](docs/benchmarks/phase15-2-stabilization/archive/README.md) · [Operational gates](docs/native/PRODUCTION_READINESS.md#phase-15-native-gates) |
| Matched catalog timing controls | **SQLite passed; Native failed acceptance.** SQLite completed all 10,800 measured workflows. Native completed 10,771 with 16 scheduling misses and 13 permit refusals. Both verified acknowledged state after reopen. Neither warm-cache window entered the catalog worker, and the embedded fixture measured each backend's catalog operations separately. [HTTP report](docs/benchmarks/phase15-2-stabilization/local-controls/report.md) · [Embedded report](docs/benchmarks/phase15-2-stabilization/embedded-catalog/report.md) |
| Permit-level admission timing | **Implemented and verified locally.** The opt-in trace records foreground and context permit transitions and follows spawned graph and retrieval work. The paired control identified both permit holders at every deliberate burst refusal. In the traced mixed repeats each backend completed 10,799 of 10,800 workflows with zero scheduling misses and verified recovery. Historical miss attribution remains unresolved and dedicated workload qualification is externally blocked. [Diagnostic evidence](docs/benchmarks/phase15-2-stabilization/permit-diagnostics/report.md) |
| Regression and release checks | **Implemented and verified locally.** Formatting, strict Clippy, 197 default tests, 363 all-feature tests, 80 Native-only tests, 23 standalone tests and locked builds passed. Both releases passed SDK, CLI, MCP and scheduled expiry. Native Studio passed an isolated retry after one accessibility history timeout with the same executable. [Verification ledger](docs/benchmarks/phase15-2-stabilization/README.md#verification-and-restart-correction) |
| Sustained and hosted release gates | **Externally blocked.** The shared developer environment has no identified authorized dedicated benchmark target. Dedicated workload, physical power-loss, hosted Windows, signed provenance and public-CA MCP evidence retain their existing requirements. [Host availability](docs/PRODUCTION_READINESS.md#phase-151-host-availability) · [Distribution gates](docs/DISTRIBUTION.md#phase-15-release-evidence) |

## Phase 15.3 · Existing-feature stabilization

| Requirement | Status and evidence |
| --- | --- |
| Native independence and recovery | **Implemented and verified locally.** The Native-only release and exact extracted ZIP passed linkage, file signatures, authenticated workflows, archive restore and process-crash recovery. The new Native-only core run passed 84 tests across the same eight groups as the earlier 80-test run. [Evidence](docs/benchmarks/phase15-3-stabilization/native-independence/README.md) |
| Vector maintenance and scalability | **Verified for journal-covered publication.** Opt-in IVF served all 16 covered races at 100,000 ESCI vectors with the current watermark and explicit incompleteness. The 14 journal-exhaustion or explicit base-release controls still reached the exact-fallback deadline. The unchanged 0.950 recall and all 288 archived rankings held. Large mutation coverage and representative million-vector qualification remain open. [Archived failure](docs/benchmarks/phase15-3-stabilization/continuation/vector/README.md) · [Availability reproduction](docs/benchmarks/phase15-3-stabilization/retrieval-availability/vector/README.md) |
| GraphRAG watermark checks | **Implemented and verified** for diagnostic attribution and controlled correction, deletion, rebuild, retry and reopen. The archived Phase 15.2 resync cause remains unconfirmed. Independent broader relevance qualification remains pending. [Evidence and retry](docs/benchmarks/phase15-3-stabilization/graphrag/README.md) |
| Broad memory and consolidation | **Partially implemented.** The archived authored current and graph-assisted controls each reached 24/24. Compact semantic recall reached 1.000 on both backends at 10,000 warm E5 records. At 100,000 warm records Native reached 0.9875 and SQLite reached 0.7083, below the 0.95 objective when the scan ran out of time. First-query and short-budget quality, context composition and automated cross-record rewriting remain open. The opt-in exact-source review persists its checkpoint and audit digest. [Independent memory evidence](docs/benchmarks/phase15-3-stabilization/retrieval-availability/memory/README.md) · [Consolidation scope](docs/memory/CONSOLIDATION.md) |
| Positional retrieval capacity | **Implemented and verified** for the formerly refused 17,189-record HTTP fixture on SQLite WAL/FULL and SQLite-free Native. The unchanged 96 MiB ceiling covered 99,382,791 charged bytes. Both backends matched all 300 ordered results, and all 300 small-corpus rankings matched the archive. Broader independent corpus capacity remains **qualification pending**. [Lexical capacity evidence](docs/benchmarks/phase15-3-stabilization/continuation/lexical/README.md) |
| Concurrent graph and scheduled maintenance | **Implemented and verified locally.** Both graph backends passed the concurrent adjacency regression. Both scheduled-expiry controls completed all 2,700 workflows with recovery and no admission or scheduling losses. Longer maintenance and audio transport qualification remain open. [Concurrent maintenance evidence](docs/benchmarks/phase15-3-stabilization/maintenance/README.md) |
| Dedicated and deployment gates | **Externally blocked.** The configured environment supplied no authorized benchmark host or release deployment. Preserve the independent strict and bounded-refusal gates and explicit promotion and publication approvals. [Phase audit](docs/PHASE15_3_FEATURE_STABILIZATION.md) |

### Parallel development

| Track | Current milestone |
| --- | --- |
| Stabilization | Opt-in disk growth admission preserves committed receipt replay. Interrupted tenant purge removes staged and published Linear Int8 files after authorization revocation and preserves unrelated tenants and retained backups. Batched hydration and portable Int8 scoring reduce work in existing opt-in recall and keep the same budgets. Multi-volume exhaustion and representative concurrent maintenance remain pending. [Stabilization evidence](docs/benchmarks/phase16-parallel-iteration2/stabilization/) |
| Database execution | The shared planner adds compatible declared-field seeks and one-snapshot COUNT, SUM, MIN, MAX and AVG on both engines. It verifies authoritative residuals, keeps primary-ID paging and reports incomplete aggregates without partial values. Broader index coverage, richer predicates and grouping remain under P1-12c. [Query engine](docs/PHASE16_QUERY_ENGINE.md) |
| Intelligent retrieval | A graph-enabled authenticated composition connects one-hop graph candidates with exact memory revisions and authorized evidence, retaining aliases and separately sourced conflicts. A changed graph projection requires resync. Broader relevance and sustained serving remain pending. [Graph contract](docs/graph/QUERY_ENGINE.md#graph-to-memory-context) |
| Application runtime | Experimental Rust and CLI jobs support scoped enqueue, claims, fenced leases, completion, renewal, retry, cancellation and interrupted-worker recovery. Retention and foreground qualification remain open. The first authorized document subscription remains a planned milestone. [Job contract](docs/DURABLE_JOBS.md) · [Runtime roadmap](docs/APPLICATION_RUNTIME_DEVELOPMENT.md) |

Iteration 2 keeps SQLite WAL/FULL as the production default, with Native and
durable jobs experimental and IVF and memory Linear Int8 opt-in. Dedicated
performance, operational and publication requirements are independent of local
integration. [Iteration evidence](docs/benchmarks/phase16-parallel-iteration2/README.md)

### Parallel development iteration 3

| Track | Implementation and scope |
| --- | --- |
| Storage stabilization | Backup growth includes the Native catalog WAL. Derived IVF publication returns a storage-full error and interrupted Linear Int8 tenant purge resumes under the existing emergency cleanup contract. Actual exhaustion on deployment volumes and operator retention remain open. [Focused verification](docs/benchmarks/phase16-parallel-iteration3/foundations/README.md) |
| Shared execution | An alternate declared field index can win after proving a smaller complete interval in the same read snapshot. The planner charges both probes and retains existing typed residuals and page-local and full-aggregate rules. [Query contract](docs/PHASE16_QUERY_ENGINE.md) |
| Durable runtime | Experimental enqueue, claim, renewal and completion each batch up to eight jobs in one authenticated project. Terminal retention and automatic polling remain open. [Job contract](docs/DURABLE_JOBS.md) |
| Reactive runtime | Experimental authorized document watches pair an initial snapshot with a durable cursor. Bounded page acknowledgements, reconnect, resync and credential validation use the existing WebSocket service. [Reactive protocol](docs/REACTIVE_SUBSCRIPTIONS.md) |
| Intelligent retrieval | The existing graph feature exposes a typed query with independently selectable graph, lexical, semantic and structured candidates. The memory stage uses one authoritative snapshot and rechecks graph and source witnesses at the documented boundaries. [Context evidence](docs/benchmarks/phase16-iteration3-context/README.md) |
| Vector and capacity | The optional checksum backend uses the same disk format and verifies every selected posting block. A separate loopback diagnostic isolates the per-tenant rate policy and generator saturation. [Vector evidence](docs/benchmarks/phase16-parallel-iteration3/vector/README.md) · [Capacity controls](docs/benchmarks/phase16-parallel-iteration3/capacity/README.md) |

SQLite WAL/FULL remains the production default. The locked Native-only release
and extracted package passed the dependency, symbol, startup, recovery and
archive checks. Dedicated hardware, physical power loss, hosted platforms and
release approval remain independent. [Iteration 3 results](docs/benchmarks/phase16-parallel-iteration3/README.md) · [Package audit](docs/benchmarks/phase16-parallel-iteration3/verification/native-independence/summary.json)

### Parallel development iteration 4

The opt-in workflow runtime uses the existing job queue and transaction
domain for bounded DAG readiness, recovery and optional atomic attached
document writes. A predicate watch can classify entry, exit and updates from
its bounded membership checkpoint when authoritative reads match the replay
cursor. Other cases use collection invalidation. The advanced typed-query
feature adds two-field coverage, grouped aggregates and on-demand statistics.
Adaptive context can share complete scoped postings and optionally limits the
estimated size of the complete evidence envelope. Linux headroom accounting
checks both destination volumes before publishing a reservation. SQLite
WAL/FULL remains the production default, and Native promotion is still gated.
[Iteration 4 implementation and evidence](docs/benchmarks/phase16-parallel-iteration4/README.md)

### Parallel development iteration 5

An opt-in scoped workflow runtime polls durable dependency plans, schedules
the latest elapsed occurrence of a recurring plan and compacts terminal job
payloads while retaining bounded retry identities and audit state. Observed
workflow plans emit ordered status metadata through the existing replay path.
Identical authorized subscription boundaries can share in-flight replay and
exact-head predicate checks. Query execution adds persistent cost hints,
covering reads, an initial same-shard typed join and the local RelayQL adapter.
SQLite WAL/FULL remains the production default. Native and all unqualified
capabilities retain their individual gates.
[Iteration 5 verification and limitations](docs/benchmarks/phase16-parallel-iteration5/README.md)

### Parallel development iteration 6

Voice Duplex uses the existing authenticated RelayDB adapter with experimental
socket reuse, finalized consented transcript writes and observed post-call
workflow status. Existing application media and inference retain responsibility
for audio, provider cancellation and model execution. RelayDB now offers
opt-in workflow reconciliation batching, selective shared subscriber replay
and parameterized network RelayQL over the existing planner. Aligned heard
text, model concurrency, representative ANN quality and dedicated capacity
retain separate qualification. [Iteration 6 evidence](docs/benchmarks/phase16-parallel-iteration6/README.md)

### Parallel development iteration 7

Voice Duplex adds opt-in evidence for fully acknowledged TTS segments and
rechecks unverified post-call proposals against recorded user quotes and source
revisions. RelayDB adds bounded committed-event triggers, prepared RelayQL
handles, typed materialized aggregates and opt-in workflow continuation.
The application and storage defaults stay conservative. Haru asset
availability, physical playback, sustained concurrency and production gates
retain their own qualification. [Iteration 7 implementation and evidence](docs/benchmarks/phase16-parallel-iteration7/README.md)

### Parallel development iteration 8

Voice Duplex adds an experimental atomic session/ticket transaction, a
compound live transition, correlated readiness diagnostics and browser
playback scheduling and reconnect observations. RelayDB adds fenced
voice lifecycle triggers, bounded incremental COUNT maintenance and an
optional foreground-write-aware continuation guard. Experimental limits
and promotion gates are recorded with the test and measurement scope.
[Iteration 8 implementation and evidence](docs/benchmarks/phase16-parallel-iteration8/README.md)

### Parallel development iteration 10

The opt-in agent inbox uses shard-local task authorization and ordered,
durable messages with bounded expiry sweeps. The Rust materialization API has
an explicit adaptive strategy. Voice Duplex's opt-in generated summary
checkpoints record transcript revisions and a pinned model revision, and
review revalidates committed workflow state and current retained evidence.
The controlled Native beta profile provides pinned local startup and archive
recovery. The measurements and their remaining qualification limits are
tracked by workstream. [Iteration 10 implementation and evidence](docs/benchmarks/phase16-parallel-iteration10/README.md)

### Parallel development iteration 11

Native compact WAL uses a bounded compressed output buffer and independent
producer checksum preparation. Voice Duplex reserves control headroom in its
existing output queue and fences obsolete queued media before socket writes.
Optional context ranking and summary checkpoints keep existing evidence and
eligibility checks. The agent inbox extends its transaction contract with
notification waits, version-fenced acknowledgement and scheduled expiry.
Both packaged engines completed four real five-minute sessions and passed
the summary attachment and invalidation probes. The local Native
write experiment retained its storage reduction and had mixed latency
results. The historical voice output failure and dedicated qualification
remain open. The verification checkpoint passed 242 default, 485
all-feature, 169 Native-only and 23 standalone research tests, and 124
Voice Duplex Rust tests.
[Iteration 11 implementation and evidence](docs/benchmarks/phase16-parallel-iteration11/README.md)

### Parallel development iteration 12

The shard writer limits real-time selection while bulk is queued and keeps
voice priority at batch boundaries. The phrase executor uses a direct
adjacency check for two-token phrases. SQLite change retention shares its
watermark lookup and count update. The opt-in unified-context API reuses
existing committed storage and revalidates independently observed sources.
Actual LFM requests on both backends attached task progress and committed
tool outcomes after app and database restart, and omitted stale or
cancelled context. [Iteration 12 implementation and evidence](docs/benchmarks/phase16-parallel-iteration12/README.md)
