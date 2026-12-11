# Production readiness

SQLite is the production backend. The native kernel remains experimental.
Promotion requires verified backup and restore, offline migration, supported
record sizes, bounded shard memory and recovery, platform qualification,
physical power-loss validation and sustained tests with real tenant routing,
durable event replay and voice operations.

Run the native adapter and optimized Phase 7.2 SQLite at the same workload,
durability and offered rate. Test the 1.5× sustainable-throughput or 30%
lower p99 gate with acceptance, availability and storage use held comparable.
A raw key/value win cannot satisfy this contract. Promote only after explicit
approval and a tested rollback.

The current opt-in embedded layout supports documents and declared indexes, durable voice and hybrid memory, catalog backup and restore, bounded native reservations and recovery of WAL-backed pages. The separate experimental graph/vector and shared-WAL modes have independent fault and capacity evidence. Native SQL, cross-shard atomic writes, physical power-loss qualification and platform-specific performance qualification remain outside this promotion decision.

Use the accepted workload, in-window row rate, refusals, queue growth and latency together. The exact fixture and grouped variant exercise different in-flight concurrency. The production SQLite comparison and the Apple device-barrier control also exercise different durability configurations. [Phase evaluation](../PHASE8_2.md) · [Runtime comparisons](BENCHMARKS.md) · [Operational limits](KNOWN_LIMITATIONS.md)

The five paired Phase 8.2 trials at 1,300 offered requests/s reached a median 7,995 native rows/s versus SQLite's 8,320. Native refused 744 writes across those trials and reached a 906 ms median write p99. The native read-p99 median of 7.60 ms was about 9% below SQLite's 8.39 ms, with write acceptance lower and latency far above the requirement. The initial and stretch thresholds and the promotion gate remain unmet. [Repeated qualification](../benchmarks/phase8-2-native/final-qualification.jsonl)

Phase 8.3 evaluates native independent, grouped and global configurations alongside both SQLite barrier profiles. Promotion requires controlled repeated evidence at the same offered load and comparable durability, including acceptance, persistent backlog, WAL retention and memory stability. Shared layout selection remains experimental. The durable layout marker, native recovery tests and format-3 backups support explicit qualification. Physical power loss and dedicated Linux hardware still require verification. [Phase 8.3 evaluation](../PHASE8_3.md) · [Durability contracts](DURABILITY_CONTRACTS.md)

| Phase 8.3 gate | Measured status |
| --- | --- |
| A · Four-shard production-style workload | The delivered build reached 44.04 ms write p99 at 8,319.7 rows/s with zero refusals, expiries or errors in a five-minute run. Read p99 was 3.15 ms. Both 20-minute reuse repeats missed the write target, reaching 218.10 and 209.72 ms with 861 and 1,136 write refusals respectively. Full sustained qualification remains open. |
| B · Matched durability advantage | The five-minute background-checkpoint candidate reached 41.94 ms write p99 versus 109.05 ms for the SQLite device-flush control at similar throughput and zero write refusals. This is a 61.5% reduction in one local pair. The profiles use the observed stronger macOS sync dispatch and still require hardware durability qualification. Production SQLite reached 13.63 ms. |
| C · Native architectural improvement | The original 300-second comparison cut measured physical syncs per write from 0.750 to 0.691 and write p99 from 637.53 to 369.10 ms. The follow-up isolates both ordered checkpoint barriers, prepares successor headers, and reclaims covered files after durable manifest publication. Correctness tests cover acknowledgements and recovery across those stages. Several long runs still recorded queue bursts. |
| D · Memory efficiency | Empty-branch removal and a budgeted page recycler address page-ID and heap churn. The two 20-minute reuse runs peaked at 68.4 and 66.25 MiB RSS, with tracked reservations below 48 MiB. Later-quarter median RSS remained between 43.2 and 51.7 MiB across the two runs. Longer and varied fixtures remain part of production validation. |
| E · Safety and operations | Logical corruption, process termination, grouped backup and restore, and tenant isolation passed local tests. Hardware power-loss validation, cross-platform performance and explicit production approval remain pending. |

[Original qualification metrics](../benchmarks/phase8-3-native/report.md) · [Latency and memory follow-up](../benchmarks/phase8-3-native/followup/report.md) · [Follow-up verification](../benchmarks/phase8-3-native/followup/verification/README.md)

## Phase 8.4 qualification

The experimental native changes preserve append and barrier order, receipt persistence, event replay and the full-image recovery reference. The benchmark acceptance criteria require three successful four-shard 20-minute runs at 1,300 offered requests/s with zero refusals, expiries or errors, about 8,320 in-window written rows/s, read p99 below 3 ms and write p99 below 50 ms. Production promotion also requires bounded queue and WAL behavior, accounted memory over the two-hour overwrite soak, repeatable matched durability comparisons, physical power-loss validation, cross-platform results and explicit approval. SQLite remains the production default. [Phase 8.4 evidence](../PHASE8_4.md) · [Qualification captures](../benchmarks/phase8-4-native/report.md)

All three corrected 20-minute repeats missed the full gate. Write p99 was 54.53, 54.53 and 65.01 ms, with exact under-50-ms fractions below 99% in each case. The Phase 8.5 read-queue experiment evaluates full harness sends together with queue and end-to-end tails. The shared WAL remains at preparation depth one under fixed 1 ms grouping. The local dispatch probe and process-fault tests qualify the exercised software failure model. Physical power-loss and cross-platform production evidence remain explicit gates. [Sustained cases](../PHASE8_4.md#sustained-qualification) · [Phase 8.5 evidence](../PHASE8_5.md) · [Reader attribution](../benchmarks/phase8-5-native/READ_REFUSAL_DIAGNOSTICS.md)

## Phase 8.5 qualification decision

The 64-slot experimental harness candidate passed all three 20-minute admission, throughput, latency, backlog and WAL gates on this macOS host. Peak RSS ranged from 51.45 to 54.80 MiB. The continuous two-hour reference ran with 32 read slots, met aggregate latency, and showed stable late-window resident memory. It refused 260 reads and 95 writes. Phase 8.5 measured the 64-slot profile in 20-minute windows. Phase 8.6 completed its two-hour run. Coordinator busy occupancy in the passing 20-minute windows remained above 85%. The Phase 8.5 SQLite comparisons covered one-minute windows. Phase 8.6 added the sustained controls below. Physical power-loss evidence, dedicated-platform qualification and explicit promotion approval remain open. SQLite remains the production default. [All sustained results](../benchmarks/phase8-5-native/report.md) · [Verification](../benchmarks/phase8-5-native/verification/README.md)

## Phase 8.6

SQLite remains the production default. The frozen 64-slot native candidate failed the two-hour admission and latency gate at four shards and 1,300 requests/s. It refused 30,315 arrivals and reached 671.09 ms write p99. Sampled workload RSS peaked at 49.97 MiB and retained WAL stayed within 128 MiB. The three passing 20-minute windows remain valid evidence for that shorter duration. The long run occurred on a shared developer machine. Physical power-loss proof, dedicated-platform runs and explicit approval remain open. [Two-hour result and resource accounting](../PHASE8_6.md) · [Offline migration and transport](../benchmarks/phase8-6-native/operations/report.md)

In the two matched 20-minute comparisons, native write p99 was 67.11 and 88.08 ms. Production SQLite reached 13.11 and 12.58 ms, and stronger-barrier SQLite reached 385.88 and 335.54 ms. Native refused requests in both runs. The fixed-rate captures do not establish either a sustainable-throughput advantage or an accepted latency advantage over production SQLite. [Matched workloads and actual sync dispatch](../PHASE8_6.md)

With the graph feature enabled, the corrected native mixed workload verified all 9,983,968 acknowledged events and its graph indexes after reopening. Its 58.72 ms write p99, 3.28 ms read p99 and 2,125 read overloads missed the combined gate. [Sustained mixed workload](../benchmarks/phase8-6-native/SEMANTIC_CONTROLS.md) · [Regression and recovery verification](../benchmarks/phase9-graph/verification/README.md)

## Phase 10 targeted diagnostics

The new 60-second matched graph controls attributed all 277 native and 806 SQLite read overloads to the two shared search permits. Both verified 499,200 acknowledged events. An alternating small-domain test also identified the cold member pinning the oldest segment. One bounded proactive checkpoint notification per run avoided retention refusals in both proactive trials, and all 601 records survived reopen in every arm. These experiments qualify individual mechanisms. The earlier native two-hour latency and admission failure, dedicated-platform testing, physical power-loss qualification and explicit promotion approval remain production gates. SQLite is the production default. [Graph and WAL attribution](../benchmarks/phase10-vector-fulltext/hardening/README.md)

The Phase 10 paced mixed run combined graph, vector and document writes with fenced context, background index builds, checkpoints and event replay. Both backends completed every operation and recovered 12,000 events. Native reached 4.91 ms context p95 at two foreground arrivals per second. The earlier high-load Phase 8.6 result remains the basis for the native production admission and latency gates. [Mixed workload and profiles](../benchmarks/phase10-vector-fulltext/mixed/README.md)

## Phase 10.1 and Phase 11

Search and knowledge tests exercise the same authenticated APIs on SQLite and experimental native storage. The quantized indexes are rebuildable derived files and retain the existing native durability contracts. The new telemetry separates graph, retrieval, context, legacy memory and index-maintenance permit refusals without changing the underlying foreground permit count. Dedicated-host sustained loads, matched barriers, physical power-loss validation, cross-platform qualification, migration and rollback review, and explicit promotion approval remain open. [Scalable retrieval](../PHASE10_1_SCALABLE_RETRIEVAL.md) · [GraphRAG](../PHASE11_GRAPHRAG.md)

The four-tenant GraphRAG fixture passed a three-minute 60-workflow/s native run with 8.26 ms context p95, 27.84 MiB sampled peak RSS and 8.57% coordinator occupancy. The 180-workflow/s run reached 6.64 ms context p95 and missed the gate with 68 driver scheduling misses and 98 bounded admission refusals. These measured local workloads use 80 source records per tenant. SQLite remains the production default. [Matched captures and attribution](../graphrag/BENCHMARKS.md)

## Phase 10.2 and Phase 12

The independent frozen V3 runs passed 60 workflows/s on both backends with all 10,800 arrivals completed. Native's three-minute 180-workflow/s run completed 32,378 of 32,400 arrivals with 22 refusals and no scheduler misses. It passed the Phase 11 harness gate, which allows bounded refusals. SQLite recorded eight driver misses. The same V3 executable recovered a GraphRAG ingestion stage after a process kill on both backends. Phase 12 uses the existing native transaction and durability contracts. Physical power loss, dedicated-platform qualification, matched durability, operational validation and explicit promotion approval remain open. [V3 verification](../PHASE10_2_RETRIEVAL_PERFORMANCE.md) · [Persistent memory](../PHASE12_INTELLIGENT_MEMORY.md)

The final Phase 12 native run completed 10,796 of 10,800 arrivals at 60 workflows/s with zero scheduling misses, four bounded refusals and 33.41 MiB peak sampled RSS. The paired SQLite arm completed 10,797 arrivals at 25.89 MiB peak sampled RSS. Both backends verified the latest acknowledged memory revisions after reopen and separately after a forced process exit. The three-minute shared-host sample leaves long-duration memory and production durability qualification open. [Final mixed measurements](../memory/BENCHMARKS.md#final-release-repeat) · [Process recovery evidence](../benchmarks/phase12-memory/README.md#interoperability-and-recovery)

## Phase 15 native gates

The paired Phase 15 upgrade used a disposable shared-WAL native root made by the frozen Phase 12 binary. The new release indexed 72 records, found a late authorized fact and denied a scoped reader's reindex. The earlier binary rejected catalog schema 7 and read the original revision after restoring the pre-upgrade archive. The native page and WAL formats stay in place. [Native upgrade and rollback capture](../benchmarks/phase15-stabilization/verification/upgrade-paired-native.log)

These gates apply independently of the SQLite product release. The experimental runtime has durable voice and memory, bounded Native reservations, declared secondary indexes, shared WAL retention and catalog backup. Phase 15.1 adds bounded structured document query parity and resumable Native tenant purge. General SQL, arbitrary field-index selection and Native equivalents for SQLite-specific maintenance operations remain open. Empty branch reclamation, in-page compaction, snapshot-safe reuse and covered WAL reclamation are implemented. Evaluate online file compaction and underfull-page merging after measuring sustained space pressure. [Query evidence](../benchmarks/phase15-1-stabilization/query/README.md) · [Purge evidence](../benchmarks/phase15-1-stabilization/purge/README.md) · [SQLite release readiness](../PRODUCTION_READINESS.md)

Phase 15 adds bounded indexed persistent-memory recall and changes the shared RelayDB catalog to schema 7. Use preserved pre-upgrade backups for rollback and exercise the intended native layout before production qualification. SQLite's explicit balanced profile applies only to SQLite shard writers. [SQLite and native upgrade evidence](../benchmarks/phase15-stabilization/README.md#checks-and-reproduction) · [Memory integration tests](../../crates/relay-core/tests/phase12_persistent_memory.rs)

Phase 15.1 advances the live-root catalog guard to schema 8 for resumable Native purge and cursor fencing. The local fixtures verify old cursor rejection after same-tenant reprovisioning and preserve pre-purge archives under restore authority. Keep schema 7 upgrade results scoped to the earlier binaries. [Purge and archive contract](../memory/PRIVACY.md) · [Focused fixture](../benchmarks/phase15-1-stabilization/purge/README.md)

| Gate | Prior evidence and remaining qualification |
| --- | --- |
| Sustained admission and latency | The three local 20-minute Phase 8.5 windows passed the four-shard 1,300 offered requests/s fixture with zero refusals. Phase 8.6 refused 30,315 in the two-hour run and reached 671.09 ms write p99. On dedicated macOS and Linux hardware, measure the same workload with at least 20-minute steady-state windows and a two-hour soak. Reconcile latency, admission, bounded queue, retained WAL, recovery and late-window memory. Record supported Windows behavior separately. |
| Matched durability | Demonstrate 1.5× sustainable throughput or 30% lower p99 versus optimized SQLite at comparable acceptance, resource use, workload and durability. Preserve both production SQLite and stronger device-barrier controls. Previous controls missed this gate. |
| Storage fault and power loss | Qualify the intended platform, filesystem and storage device with controlled interruption on isolated hardware. Recover acknowledged commits, reject torn or corrupt state according to the contract, and verify large-database replay and interrupted checkpoint recovery. Preserve process-crash, VFS and device-level results as separate evidence. |
| Migration and rollback | Local macOS and ARM64 Linux VM conversion tests exercised supported layouts, interruption and rollback. Repeat backup integrity, conversion, write/replay and rollback on the deployment layout and production-scale data. Reject native-only index declarations without a verified SQLite mapping. |
| Operational decision | Review unresolved maintenance, query parity, deployment-specific encryption requirements, and the previous failed captures. Require verified rollback and explicit maintainer approval before promoting native. |

### Phase 15.1 independence and dedicated-host status

The standalone Native storage kernel passed a SQLite-free locked release and shared-WAL reopen. The Phase 15.1 integrated Native runtime needed the statically linked SQLite catalog for startup, routing, authorization, subscription checkpoints, maintenance intent and catalog archive and restore. Rust unicode61 removed the temporary SQLite analyzer from Native lexical, GraphRAG and memory analysis while retaining tested token and ranking parity. Phase 15.1 passed kernel and analyzer independence and failed the full application gate. [Dependency and Native-root evidence](NATIVE_INDEPENDENCE.md)

Dedicated Linux Native qualification, matched durability comparisons on deployment hardware and device power-loss validation are externally blocked. No verified and authorized dedicated target was identified in the configured environment. The shared-host three-minute memory controls use the separate bounded-refusal service profile. The prior strict Native zero-refusal performance profile and its historical failures remain independent. [Host availability](../PRODUCTION_READINESS.md#phase-151-host-availability) · [Phase 15.1 status](../../IMPLEMENTATION_STATUS.md#phase-151--parity-and-qualification-follow-up)

The Phase 15.1 Native candidate completed all 10,800 workflows in its three-minute mixed window with zero scheduling misses or refusals. Context p95 was 7.96 ms, sampled server RSS peaked at 31.91 MiB, and retained WAL peaked at 113.98 MiB. All acknowledged documents and retained replay were verified after reopening. The different workload and short duration keep this result scoped to the local mixed service profile. [Matched control and accounting](../benchmarks/phase15-1-stabilization/local-controls/report.md)

### Phase 15.2 Native-only release

**Short workload acceptance failed.** The isolated release passed SQLite independence, but the matched 60-workflow/s Native window recorded 16 scheduling misses before HTTP submission and 13 permit refusals. It completed 10,771 of 10,800 workflows, reached 8.69 ms context p95 and verified acknowledged records on reopen. The catalog worker recorded zero calls in the warm-cache window. Native's independent performance and durability gates remain open. [Local workload results](../benchmarks/phase15-2-stabilization/local-controls/report.md) · [Catalog operation measurements](../benchmarks/phase15-2-stabilization/embedded-catalog/report.md)

The follow-up instrumented Native mixed run passed the local bounded-refusal profile with zero scheduling misses or admission refusals and one context resynchronization. Its deliberate burst identified both permit holders at every refusal. The historical client stall cause is unresolved. The independent strict Native gates still require dedicated evidence. [Permit attribution and local repeat](../benchmarks/phase15-2-stabilization/permit-diagnostics/report.md)

**Implemented and verified on Apple Silicon.** The isolated Native application build and extracted local ZIP passed SQLite-free linkage, clean-root startup, authenticated operations, format 4 backup and restore and lost-acknowledgement recovery. Legacy catalog conversion and rollback retain their SQLite-enabled offline qualification path. Dedicated-host performance, power-loss validation, platform coverage, deployment-layout migration and explicit approval remain production promotion gates. [Current release proof](../benchmarks/phase15-2-stabilization/README.md#native-only-application-release)

[Phase 8.5 sustained captures](../benchmarks/phase8-5-native/report.md) · [Phase 8.6 failure and conversion evidence](../PHASE8_6.md) · [Fault model](FAULT_MODEL.md) · [Durability contracts](DURABILITY_CONTRACTS.md)

### Phase 15.3 release boundary and independent gates

The new Native-only application passed the local SQLite independence, crash recovery, archive restoration and pinned legacy conversion checks. Kernel and catalog source hashes matched the Phase 15.2 diagnostic release. The phase records local retrieval and maintenance evidence separately. Dedicated Linux, durable headroom under the strict workload, physical power-loss, and deployment-specific migration and rollback remain open. [Application verification](../benchmarks/phase15-3-stabilization/native-independence/README.md) · [Protected source comparison](../benchmarks/phase15-3-stabilization/verification/storage-source-integrity.json) · [Phase 15.3 gates](../PHASE15_3_FEATURE_STABILIZATION.md)

The Phase 15.3 continuation leaves all 41 protected kernel, catalog and lockfile paths byte-identical to the archived Phase 15.3 release. The same eight-group Native-only regression selection passed 87 tests, compared with 84 in the archived run. The final Native-only package passed the dependency, symbol, file, backup, restore and process-recovery audit. The local retrieval and maintenance fixtures use the existing admission limits. An updated configuration inventory found no authorized dedicated host. [Source comparison](../benchmarks/phase15-3-stabilization/continuation/verification/storage-source-integrity.json) · [Native-only selection](../benchmarks/phase15-3-stabilization/continuation/verification/native-only-complete.log) · [Final package audit](../benchmarks/phase15-3-stabilization/continuation/native-independence/summary.json) · [Host availability](../benchmarks/phase15-3-stabilization/continuation/hosts/availability.json)

The retrieval availability iteration again verified all 41 protected paths and the final SQLite-free Native package. The frozen 100,000-record memory repeat measured 2.98 ms Native p95 with zero new host swap-outs. The archived 102.14 ms tail did not reproduce, and its cause remains unresolved. Embedded and private-HTTP retrieval results stay separate from the dedicated Native promotion gates. [Protected source comparison](../benchmarks/phase15-3-stabilization/retrieval-availability/verification/storage-source-integrity.json) · [Package and runtime audit](../benchmarks/phase15-3-stabilization/retrieval-availability/native-independence/summary.json) · [Frozen repeat](../benchmarks/phase15-3-stabilization/retrieval-availability/baseline/summary-100k.json)

The memory Linear Int8 iteration uses the existing Native authority and derived-file storage. The 41 protected kernel, catalog and lockfile paths match the prior source. Both the memory qualification and typed primary-key query evidence apply to bounded local fixtures. The separate transport candidate also passed extracted Native-only runtime and legacy conversion checks. The dedicated sustained comparisons, power-loss recovery, cross-platform coverage and approval retain separate promotion gates. [Memory integration evidence](../benchmarks/phase15-3-stabilization/memory-vector-integration/README.md) · [Transport package audit](../benchmarks/phase15-3-stabilization/memory-vector-integration/transport/README.md)

Parallel iteration 2 passed the integrated Native-only package and binary audit, format 4 recovery, and conversion of both pinned legacy Native archives through the compatibility build. The 41 protected paths again match the preceding release. The established eight-group Native-only selection passed 101 tests, up from 93, and the wider selection with memory, jobs and disk-headroom cases passed 119. The local result leaves the independent strict workload, representative concurrent maintenance, dedicated Linux and physical power-loss gates open. [Native-only tests](../benchmarks/phase16-parallel-iteration2/verification/native-only-summary.json) · [Package audit](../benchmarks/phase16-parallel-iteration2/verification/native-independence/summary.json) · [Source comparison](../benchmarks/phase16-parallel-iteration2/verification/storage-source-integrity.json)

## Iteration 4 independent diagnostics

The experimental release passed the macOS SQLite-free dependency, symbol, extracted package and recovery audits. The local four-CPU Linux capacity arm failed its dispatch, refusal and tail objectives, while the separate Linux multi-volume fault test reached and recovered from real `ENOSPC` on isolated tmpfs. Dedicated Linux, sustained performance, physical durability and maintainer approval retain their own gates. [Iteration evidence](../benchmarks/phase16-parallel-iteration4/README.md)

## Iteration 5 independence and workflow measurements

The extracted Native package passed the SQLite-free dependency, linkage, clean-root runtime, archive and recovery checks. All 41 protected kernel, catalog and lockfile paths match Iteration 4. A bounded automatic workflow screen verified terminal state after reopen on both engines. Native four-shard synchronization remained the main occupied interval, and automatic advancement and its manual control used the same number of logical durable transactions. The short control supports further attribution and leaves sustained capacity, deployment quotas, retention, durability equivalence and promotion open. [Integrated verification](../benchmarks/phase16-parallel-iteration5/verification/README.md) · [Workflow and barrier captures](../benchmarks/phase16-iteration5-workflows/README.md)

## Iteration 6 application and runtime screening

The Native-only package passed inspection and clean-root recovery. The Voice Duplex fixture ran the real local cascade through the same Native-only executable, including scoped memory, interruption, signed reconnect and post-call replay. On the short four-shard workflow control, opt-in batching reduced durable transactions from 384 to 288 and barriers from 380 to 285. Single-shard p95 worsened in that matrix. All 41 protected kernel, catalog and lockfile paths match Iteration 5. Independent sustained performance and durability gates remain open. [Release verification](../benchmarks/phase16-parallel-iteration6/verification/README.md) · [Voice outcomes](../benchmarks/phase16-parallel-iteration6/voice/README.md) · [Workflow measurements](../benchmarks/phase16-iteration6-workflows/README.md)

## Iteration 7 package regression

The extracted Apple Silicon Native-only executable passed dependency, defined-symbol, runtime-file, backup, restore and lost-acknowledgement checks. All 41 protected kernel, catalog and lockfile paths match Iteration 6. The application and workflow diagnostics are local. Dedicated sustained performance, Linux, physical power-loss validation and explicit Native promotion remain open. SQLite WAL/FULL remains the production default. [Release verification](../benchmarks/phase16-parallel-iteration7/verification/interoperability/README.md) · [Protected paths](../benchmarks/phase16-parallel-iteration7/source/protected-boundary.json)

## Iteration 10 durability and application beta

The short application capacity diagnostic separated writer and coordinator
counters and verified acknowledged sample transactions after reopen. It
retained the original arrival contract and captured failures under load.
Native synchronization dominated the measured coordinator interval. The
benchmark-only 1 ms grouping and compact framing arms remain separate
experiments. All 41 protected kernel, catalog and lockfile paths match
Iteration 9. [Durable-write capture](../benchmarks/phase16-parallel-iteration10/native/README.md) · [Protected paths](../benchmarks/phase16-parallel-iteration10/source-verified/protected-boundary.json)

The loopback beta verified Native backup and restoration of a completed
Voice Duplex session on a disposable root. The separate five-minute Native
four-session speech screen failed one session. Dedicated workload and
device-durability acceptance remain open. [Controlled application beta](../VOICE_NATIVE_BETA.md) · [Speech screen](../benchmarks/phase16-parallel-iteration10/voice/README.md)

## Iteration 11 compact write diagnostics

The local authenticated factorial toggled compact framing and producer-side
checksum preparation independently. Compact variants reduced logical WAL by
about 89% per acknowledged 32-record transaction. Write p99 and acceptance
varied across repeats. Synchronization still occupied about 94–98% of
coordinator busy time. The bounded encoder keeps the existing compact
format, checksum coverage and synchronization contract. Compact framing and
prepared envelopes remain opt-in. Dedicated and physical durability
qualification, strict sustained acceptance and explicit promotion remain
open. [Matched captures and reopen checks](../benchmarks/phase16-parallel-iteration11/wal/README.md)
