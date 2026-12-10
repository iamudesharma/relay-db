# RelayDB production readiness

Iteration 11 keeps the experimental Native beta, opt-in retrieval policies
and voice transport diagnostics separate from release promotion. Local
voice and WAL experiments preserve per-arm acceptance and historical
failures. [Iteration 11 evidence](benchmarks/phase16-parallel-iteration11/README.md)

Iteration 12 verifies the writer selection contract and checks unified task
and tool attachment with local speech fixtures. Native WAL experiments and
the unified context feature keep their independent production gates.
[Iteration 12 evidence](benchmarks/phase16-parallel-iteration12/README.md)

Iteration 13 adds local compact-WAL repeats, process-level commit
interruption tests, bounded mechanical verification and opt-in agent
execution. The duration, backend, feature and failure model of each
verification are recorded with its captures.
[Iteration 13 evidence](benchmarks/phase16-parallel-iteration13/README.md)

Iteration 14 extends local Native WAL and recovery measurements, adds
opt-in declarative agent execution, and records writer queue wait by lane.
The evidence identifies the applicable backend, workload and deployment
gates for each result.
[Iteration 14 evidence](benchmarks/phase16-parallel-iteration14/README.md)

SQLite with WAL/FULL is the production default and the primary release candidate. Native remains experimental. Public distribution and Native promotion each require an explicit maintainer decision. [Native criteria](native/PRODUCTION_READINESS.md#phase-15-native-gates) · [Distribution criteria](DISTRIBUTION.md#phase-15-release-evidence)

## Foundational correctness

- Verify tenant-scoped authorization, idempotent durable writes, bounded admission, queued expiry, and safe recovery from a lost reply. Check that every acknowledged write has corresponding durable records, receipts and events. `WRITE_OUTCOME_UNKNOWN` identifies an in-flight timeout. Retry the identical write with its original idempotency key. The focused Phase 15 tests exercised retained input accounting, queued expiry and reopen after an in-flight timeout. [Retry contract](TRANSACTIONS.md) · [Foundation audit](../IMPLEMENTATION_STATUS.md#foundational-correctness-audit)
- Use strict SQLite WAL/FULL for the primary release qualification. The explicit balanced profile selects WAL/NORMAL for shard writers and can lose recent acknowledgements after a system crash or power loss. Catalog, backup, and maintenance writers remain strict. [Profile verification](benchmarks/phase15-stabilization/foundation/README.md)
- Test SQLite exhaustion at the transaction boundary and on a disposable deployment-equivalent filesystem. Record admission, rollback, recovered capacity, and keyed retry results. Prior SQLite tmpfs testing and native injected failures cover their stated scenarios. [Phase 6 fault evidence](PHASE6.md)
- The opt-in `disk_headroom_bytes` floor admits estimated write, WAL, build, backup and maintenance growth against live free bytes. Durable receipt lookup precedes admission for client writes. Retain actual filesystem-full handling and qualify the estimates and emergency capacity under multi-volume exhaustion. [Iteration 2 controls](benchmarks/phase16-parallel-iteration2/stabilization/)
- Verify tenant-wide deletion across live records, credentials, active sessions, events, memory and graph data, and derived artifacts. Focused SQLite and Native tests exercise a cleanup failure with pending intent and recovery. The Native fixtures cover independent and global WAL, a process exit, cursor invalidation and tenant isolation. Qualify the supported deployment layouts and retain the distinct audit, archive and physical-storage policies. [SQLite purge tests](benchmarks/phase15-stabilization/verification/phase5-focused.log) · [Native purge tests](benchmarks/phase15-1-stabilization/purge/README.md) · [Memory privacy](memory/PRIVACY.md)
- Test incompatible layouts, interrupted migrations, backup integrity, rollback to a verified pre-upgrade backup, and operator diagnostics on the release artifact. The frozen SQLite verifier confirmed an old writer rejects catalog schema 7, and confirmed restart with the old writer after restoring a pre-upgrade archive. Existing converted-root tests cover their recorded layouts. [Frozen upgrade](benchmarks/phase15-stabilization/verification/upgrade.log) · [Operational verification](PHASE8_6.md)
- Qualify typed structured queries by authorization, execution cost, index plan and resource bounds. The latest planner extends both engines with compatible declared single-field access and one-snapshot, non-grouped full aggregates. Grouping, richer predicates and broader index coverage remain open. [Query engine](PHASE16_QUERY_ENGINE.md) · [Previous overlay](benchmarks/phase15-1-stabilization/query/README.md)

## Retrieval and memory

- Validate indexed memory recall and authorization at 1,000, 10,000 and 100,000 records, with known relevant facts beyond the legacy 64-record prefix. Focused tests verify later matching records and bounded reindex, including re-open while reindexing. Record diversity, contradictory evidence, freshness, deletion, and resource-limit completeness across private and shared scopes. Retain the Phase 12 fixture as a correctness and latency comparison. [Memory benchmarks](memory/BENCHMARKS.md) · [Scoped memory tests](../crates/relay-core/tests/phase12_persistent_memory.rs)
- The Phase 15.3 continuation keeps the 64-record authoritative recall budget and reports incomplete approximate discovery. For graph-assisted recall, use the exact memory IDs and revisions authorized by the graph request. Reindex existing memory collections in bounded pages before qualifying the new projection on stored data. [Context assembly contract](memory/CONTEXT_ASSEMBLY.md) · [Memory continuation](benchmarks/phase15-3-stabilization/continuation/memory/README.md)
- For eligible pure semantic requests with an explicit budget of at least 1,250 ms, the existing maintenance allocation can run compact scoring before bounded authoritative reranking. Evaluate quality across independent exact neighbors and human relevance labels, and keep both the ordinary short-budget plan and the maintenance plan in tail-latency qualification. [Implementation and controls](benchmarks/phase15-3-stabilization/retrieval-availability/memory/implementation.md) · [Benchmarks](memory/BENCHMARKS.md)
- Evaluate opt-in persistent-memory Linear Int8 preparation and bounded current-memory recall with first-request and warm timings, generation invalidation and authorized exact reranking. Evaluate default-budget recall separately from longer isolated requests. Foreground production qualification remains open. [Context contract](memory/CONTEXT_ASSEMBLY.md) · [Reproduction and measurements](benchmarks/phase15-3-stabilization/memory-vector-integration/README.md)
- The experimental durable-job contract uses existing authenticated transactions and bounded local handlers. Keep it opt-in until retention, interference and deployed recovery are qualified. The graph-to-memory composition uses separate graph and memory snapshots and returns a resynchronization outcome if its bounded graph witness changes. [Durable jobs](DURABLE_JOBS.md) · [Composition evidence](benchmarks/phase16-parallel-iteration2/graph-memory/)
- Iteration 9 verifies local spoken prompt attachment, correction and forgetting on both storage backends. Automatic voice expiry and agent checkpoints remain opt-in and have focused local recovery evidence. Dedicated sustained traffic, real-user extraction quality, acoustic playback and model capacity use separate acceptance gates. [Iteration 9 evidence](benchmarks/phase16-parallel-iteration9/README.md)
- Compare disk vector indexes on representative real, clustered, uniform, near-duplicate and selective-filter datasets. Include wider embeddings and concurrent mutation, rebuild and recovery when feasible. Investigate Recall@10 of at least 0.95 and sub-100 ms p95 at one million vectors on a documented representative distribution. Keep IVF opt-in during qualification. [Disk ANN designs and evidence](vector/DISK_BACKED_ANN.md) · [Vector benchmarks](vector/BENCHMARKS.md)
- IVF queries may use a bounded snapshot-local overlay while the matching sidecar is being published. Require the current authoritative watermark, absence of stale or unauthorized records, and explicit incompleteness. Qualify separate fallback behavior at journal exhaustion and when the base is released. [Publication contract](vector/DISK_BACKED_ANN.md) · [Phase 15.3 evidence](benchmarks/phase15-3-stabilization/retrieval-availability/README.md)
- Compare bounded lexical and GraphRAG workloads on larger, multilingual and multi-document corpora, including corrected and deleted source evidence and concurrent ingestion. Track retrieval relevance separately from generated answer quality. Consider disk lexical segments when a representative corpus exceeds the compact resident budget. [GraphRAG benchmarks](graphrag/BENCHMARKS.md)
- Exercise scheduled maintenance with concurrent foreground traffic. Verify bounded work, resumable progress, cancellation, retry and isolation across tenants. The local expiry scheduler test verified configured scope, cleanup metrics and clean shutdown. Account for expiry, derived index rebuilds, checkpoints and backup verification in the deployed configuration. [Memory consolidation](memory/CONSOLIDATION.md) · [Scheduler test output](benchmarks/phase15-stabilization/workspace/tests-default.log) · [Existing maintenance operations](PHASE5.md)
- Opt-in exact-source consolidation review preserves memory identities and retains a resumable audit checkpoint. Cross-record rewrites and sustained maintenance with capture, backup and voice remain open. [Consolidation policy](memory/CONSOLIDATION.md#opt-in-durable-exact-source-review)

## SQLite workloads

Use the shipped SQLite configuration and a fingerprinted executable. Record workload, endpoint, hardware, platform, fixture, storage and background contention. Run deployment-equivalent dedicated-host controls before separately introducing CPU, memory, and storage contention. Use 20-minute steady-state windows and a two-hour soak for latency, memory and growth evidence. Extend the soak when the measured footprint or retention state has yet to stabilize.

| Acceptance profile | Evidence required |
| --- | --- |
| Strict zero-refusal | Account for every scheduled request, including generator misses, queue refusals, expiries, drain completions and errors. Pass only with zero misses, refusals, expiries and failures and the stated in-window throughput and latency. |
| Bounded-refusal service | Require at least 99% in-window completion, zero scheduling misses and context p95 below 50 ms. Report admission refusals independently and verify acknowledged durable records and retained events after reopen. Keep drain completions separate. |
| Recovery and resource accounting | Record p50/p95/p99, peak and late-window RSS and footprint, queue and permit occupancy, durable-state growth, physical I/O, WAL retention, and resumed work. Reopen before checking recovered commits, replay, evidence, credentials and backup restoration. |

Include document traffic, graph, vector and lexical retrieval, GraphRAG ingestion, persistent memory, multiple tenants, MCP, voice and audio transport, concurrent maintenance, credential rotation and tenant deletion. Record database and transport results independently. Cover all admission outcomes and correlate foreground latency with background work. The historical SQLite mixed, Phase 12 and agent audio controls remain local evidence. [Mixed load](benchmarks/phase10-vector-fulltext/mixed/README.md) · [Memory workload](memory/BENCHMARKS.md#final-release-repeat) · [Audio and agent workload](benchmarks/agent-ecosystem/README.md#dedicated-host-repeat)

The Phase 15 local controls missed the scheduling requirement of the bounded-refusal profile. The lower-overlap SQLite candidate sample sustained 7.97 ms context p95 and 28.64 MiB peak sampled RSS, with three scheduling misses and seven returned admission refusals in three minutes. The separate 20-minute frozen reference logged 118 scheduling misses. The captures preserve admission causes, timing intervals and post-reopen checks for dedicated-host follow-up. [Phase 15 workload evidence](PHASE15_STABILIZATION.md#phase-15-candidate-windows)

### Phase 15.1 host availability

**Externally blocked.** The workspace is on a shared Apple Silicon developer host. A read-only check of repository benchmark configuration, benchmark-related environment key names and matching SSH aliases found no configured and authorized dedicated target. The repeated 20-minute SQLite windows and two-hour soak require that target. The separate dedicated Linux Native and device power-loss gates also remain open. [Phase 15.1 status](../IMPLEMENTATION_STATUS.md#phase-151--parity-and-qualification-follow-up) · [Independent Native gates](native/PRODUCTION_READINESS.md#phase-15-native-gates)

Two one-minute generator controls and six three-minute matched HTTP windows recorded zero scheduling misses. Both frozen executables and the current candidate met the short bounded-refusal gate. Phase 15.1 SQLite completed 10,799 of 10,800 workflows with 8.91 ms context p95 and one retrieval permit refusal. It verified all acknowledged documents and retained events after reopening. The underlying cause of the historical late wakeups remains open. [Matched captures and limits](benchmarks/phase15-1-stabilization/local-controls/report.md)

### Phase 15.2 application build verification

SQLite remains the default with WAL/FULL. The local Apple Silicon release proof verified the exact Native-only ZIP and the SQLite-default control, including linkage, authenticated operations and process-crash recovery. The dedicated SQLite 20-minute qualification and two-hour soak remain externally blocked by dedicated host availability. [Phase 15.2 evidence and reproduction](benchmarks/phase15-2-stabilization/README.md) · [Native production gates](native/PRODUCTION_READINESS.md#phase-15-native-gates)

The follow-up local mixed workload completed 10,799 of 10,800 workflows on each backend with zero scheduling misses. The runs used the existing bounded-refusal service profile and verified recovery after reopen. The dedicated-host acceptance status is unchanged. [Matched local diagnostics](benchmarks/phase15-2-stabilization/permit-diagnostics/report.md)

The final SQLite three-minute control completed 10,800 of 10,800 workflows with zero scheduling misses and 7.28 ms context p95. It verified 1,200 acknowledged documents and 2,376 retained events after reopen. The final Native arm separately missed the zero-scheduling-miss requirement. The dedicated sustained acceptance remains open. [Final local controls](benchmarks/phase15-2-stabilization/local-controls/report.md) · [Current host check](benchmarks/phase15-2-stabilization/host-preflight.json)

Use local three-minute controls only for attribution. Compare held executables at the same absolute offered rate, fixture, tenant count and shard count. Reconcile scheduled arrivals with generator lateness, returned refusals, expiries, ambiguous writes, transport errors and drain. Continue to use the independent strict zero-refusal Native storage gate for the previous high-rate workload. [Stabilization report](PHASE15_STABILIZATION.md)

## Release and deployment

The Phase 15.3 candidate repeated Native-only application independence and archive recovery on Apple Silicon. The new local retrieval and maintenance evidence applies to the recorded distributions and workload settings. The authorized dedicated host check found no configured target. SQLite remains the production WAL/FULL backend, with separate native promotion and distribution decisions. [Phase 15.3 verification and open requirements](PHASE15_3_FEATURE_STABILIZATION.md)

The release workflow stages platform-specific archives, verifies an extracted executable and pins the stdio and HTTPS MCP reports to the matching binary. Local macOS and containerized Linux archives passed the documented checks. The Windows cross-check covered the installer, Studio stub and native storage crate. The full Windows CLI build requires a Windows runner. [Packaging and platform scopes](DISTRIBUTION.md)

Outstanding external prerequisites include a hosted release run with native Windows execution, signed provenance authorized by a maintainer, a public-CA MCP endpoint and deployed issuer, qualified deployment hardware and separate approval for any publication. Keep installed skills and Studio smoke checks tied to the selected release when those paths change. Archive the exact binary hashes and raw results. [Release evidence](DISTRIBUTION.md#phase-15-release-evidence)
