# RelayDB implementation roadmap

The follow-up architecture review governs any conflicting earlier proposal. The
[correctness contracts](CORRECTNESS_CONTRACTS.md) record the decisions.
[TODO.md](../TODO.md) is the implementation checklist. Each phase must ship
executable code and tests, update its guarantees and verification evidence, and
leave unfinished items open. Release promotion depends on the applicable
correctness, operational and performance gates.

The Iteration 14 report tracks the current Native WAL experiment, resumable
retrieval corpus, declarative agent execution and Voice Duplex qualification.
[Iteration 14 evidence](benchmarks/phase16-parallel-iteration14/README.md)

| Phase | Deliverable | Exit criteria |
| --- | --- | --- |
| 0 | Correctness contracts | Routing, transaction, durability, resource, cursor, fencing, lifecycle and security contracts are recorded. |
| 1 | Database kernel | Verify physical write overlap, legacy migration, partition isolation, versioned mutations, atomic idempotency, bounded admission and backup/restore. |
| 2 | Real-time runtime | Serve HTTP/WebSocket with authenticated replay, crash recovery, flow control and a bounded RAM-only event path. |
| 3 | Voice coordination | Verify interrupt-versus-commit ordering, stale-frame rejection, restart fencing, TTL and playback/context behavior. |
| 4 | WebRTC and SDKs | Verify optional DataChannels and Rust, Python, JavaScript and Flutter reconnection and interoperability. |
| 5 | AI memory and administration | Benchmark retrieval; validate lifecycle, coordinated backups and controlled tenant migration. |
| 6 | Production hardening | Publish reproducible fault, security, cross-platform, sustained load and release evidence. |
| 7 | Native Rust storage research | Compare engines against the SQLite correctness and performance baseline before adopting one. |

## Native storage and multi-model roadmap

| Phase | Deliverable | Status |
| --- | --- | --- |
| 8.0 | Native kernel with persistent B+tree, WAL, snapshots and group commit | Experimental implementation available |
| 8.1 | Indexed reads, reduced footprint and overflow storage | Substantial progress. Acceptance remains open |
| 8.2 | Native runtime acceleration, shared durability and secondary indexes | Integrated experimentally. The [Phase 8.2 report](PHASE8_2.md) preserves its results. |
| 9 | Property graphs, temporal relationships and graph traversal | Implemented. Broader [graph qualification](graph/BENCHMARKS.md) remains open. |
| 10 | Exact retrieval, HNSW, SIMD and BM25 | Exact, HNSW, BM25 and opt-in disk IVF paths are available. See [retrieval results](vector/BENCHMARKS.md). |
| 11 | Unified GraphRAG with graph, vector and structured retrieval | Implemented with source-checked evidence. [Workload qualification](graphrag/BENCHMARKS.md) continues. |
| 12 | Voice-agent memory with preferences, evidence, temporal facts and extraction | Persistent memory is available. [Corpus and relevance tests](memory/BENCHMARKS.md) set the current scope. |
| 13 | Expand Python, Flutter, Rust and TypeScript interfaces and native bindings | Existing SDKs and clients have local compatibility coverage. [Release gates](DISTRIBUTION.md) remain open. |

SQLite remains the production default. Native backend promotion requires
matched correctness, operational, durability and performance evidence.

The current Cargo workspace has functional core and CLI crates. As interfaces
stabilize, extract storage, runtime, protocol, server and client crates where
the implementation warrants them. Keep optional voice, vector and WebRTC
modules out of the core storage dependency graph.

## Parallel development and release qualification

Stabilization and isolated feature development proceed in parallel. Freeze
verified source archives, executable fingerprints and compatibility contracts.
Integrate small changes after focused tests and recheck the shared contracts
when interfaces change. Schedule performance measurements serially on each host.

| Track | First integration milestone | Subsequent work and dependencies |
| --- | --- | --- |
| A · Stabilization and qualification | Add opt-in filesystem headroom admission, recover interrupted Linear Int8 purge and profile short-budget memory recall on both engines. [Phase 15.3](PHASE15_3_FEATURE_STABILIZATION.md#parallel-development-iteration-2) | Qualify actual exhaustion and emergency space on deployment layouts. Keep independent IVF and E5 acceptance, consolidation and operator lifecycle requirements open. |
| B · Common execution infrastructure | Add declared single-field selection, bounded full-collection aggregates and shared ordered batch hydration. Exercise true 100-dimensional execution and portable Int8 scoring. [Phase 16](PHASE16_QUERY_ENGINE.md) | Collect safe cardinality and selectivity estimates. Widen planner coverage and batching as equivalent semantics and measured costs allow. Broader P1-12c scope stays open. |
| C · Intelligent retrieval | Compose bounded graph and memory retrieval in one authenticated request using existing traversal, recall and proof checks. [Graph and memory evidence](benchmarks/phase16-parallel-iteration2/graph-memory/) | Measure independent relevance, resource costs and concurrent publication. Reuse the composition boundary for wider candidate planning while retaining evidence and conflicts. |
| D · Application runtime | Offer an opt-in durable job lifecycle with fenced leases, retry, cancellation and bounded local handlers over existing transactions. [Runtime progress](APPLICATION_RUNTIME_DEVELOPMENT.md) | Qualify retention and foreground isolation, then use the typed planner and durable replay for authorized document subscriptions with explicit reconnect and resynchronization. |

SQLite WAL/FULL is the production default. Native and new runtime capabilities
remain experimental. IVF and persistent-memory Linear Int8 remain opt-in. Dedicated sustained testing,
dedicated Linux, physical power-loss validation, hosted Windows, signed
provenance and public-CA MCP remain independent release requirements.
Promotion and publication require explicit approval. [Stabilization backlog](../TODO.md#phase-15--consolidated-stabilization) · [Production gates](PRODUCTION_READINESS.md) · [Native gates](native/PRODUCTION_READINESS.md)

The Native plan for Iterations 15–18 covers shared WAL allocation work,
write-tail attribution, a bounded checkpoint or preparation experiment,
and qualification of a stable candidate. [Native plan](native/NEXT_ITERATIONS.md)

Iteration 3 advances the local job runtime, bounded reactive document watches,
explicit memory source composition, and typed query planning in parallel.
Filesystem controls, vector integrity profiling and the capacity investigation
keep independent qualification evidence. The next runtime milestones are
terminal-job retention and longer foreground interference tests. Vector routing
and representative passage recall retain their own acceptance requirements.
[Iteration 3 scope, measurements and open items](benchmarks/phase16-parallel-iteration3/README.md)

Iteration 4 advances gated workflow dependencies, bounded predicate deltas,
composite document plans, grouped aggregates, on-demand snapshot statistics,
and adaptive context execution. Linux headroom admission and generator versus
transport attribution continue independently. Persistent optimizer statistics,
workflow scheduling and notifications, wider passage retrieval, and dedicated
sustained qualification retain separate acceptance requirements.
[Iteration 4 verification and remaining gates](benchmarks/phase16-parallel-iteration4/README.md)

Iteration 5 advances the opt-in workflow scheduler and status feed, bounded
shared reactive reads, persistent optimizer hints, covering projection, an
initial same-shard join and the RelayQL adapter. It keeps storage performance,
ANN routing, context tails and the local PostgreSQL fixture separately scoped.
[Iteration 5 verification and remaining gates](benchmarks/phase16-parallel-iteration5/README.md)

Iteration 6 extends the optional Voice Duplex adapter with bounded authenticated
socket reuse, finalized recording and observed post-call workflow replay. It
adds opt-in batched workflow transitions and network RelayQL while retaining
the database's existing storage and query execution paths. Independent ANN
navigation and capacity attribution continue under their own acceptance gates.
[Iteration 6 scope and evidence](benchmarks/phase16-parallel-iteration6/README.md)

Iteration 7 advances opt-in playback evidence, durable workflow triggers,
prepared RelayQL, bounded materialized aggregates and scheduler continuation.
Haru remains a separate local model qualification and ANN and transport
experiments retain their own controls. [Iteration 7 evidence](benchmarks/phase16-parallel-iteration7/README.md)

Iteration 8 advances opt-in voice setup and browser recovery, reviewed
grounded memory, durable voice lifecycle events, incremental counts and
write-pressure-aware scheduling. Actual Haru and representative passage
workloads have separate evidence from the short local survival and timing
fixtures. [Iteration 8 evidence](benchmarks/phase16-parallel-iteration8/README.md)

Iteration 9 links finalized spoken evidence to authenticated approval and the
actual model context. It advances scoped automatic voice expiry, versioned agent
task checkpoints and exact incremental arithmetic within the existing
materialized query engine. Voice admission, real inference concurrency,
representative passage retrieval and dedicated qualification keep independent
acceptance gates. [Iteration 9 evidence](benchmarks/phase16-parallel-iteration9/README.md)

Iteration 10 advances the gated durable agent inbox, opt-in adaptive
materialization and reviewable conversation-summary checkpoints. Voice Duplex
and the controlled Native beta continue using the existing voice, memory and
workflow contracts. Native write experiments, actual speech workloads and
representative relevance have separate acceptance evidence. [Iteration 10
workstreams](benchmarks/phase16-parallel-iteration10/README.md) · [Native beta
profile](VOICE_NATIVE_BETA.md)

Iteration 11 advances compact WAL preparation, generation-fenced voice
backpressure, opt-in evidence-balanced context and summary-aware prompts.
The inbox gains bounded notification reads and scheduled expiry. Native
synchronization, representative passages and deployment qualification
remain independent workstreams. [Iteration 11 evidence](benchmarks/phase16-parallel-iteration11/README.md)

Iteration 12 adds a request-count fairness bound at shard-writer selection,
specialized two-term phrase matching and an experimental unified agent-context
command. Voice Duplex includes selected durable task and tool references in
its real LFM requests and retains the ownership of inference and media. The
regression registry and Native WAL experiment continue alongside retrieval
and runtime development. [Iteration 12 evidence](benchmarks/phase16-parallel-iteration12/README.md)

Iteration 13 exercises compact WAL and producer-side document encoding,
checks the actual deadline transition logic under bounded schedules and
consolidates shared replay policy. The experimental tool ledger and
reference-based context checkpoints extend the existing durable agent APIs.
Retrieval and application qualification retain independent evidence.
[Iteration 13 evidence](benchmarks/phase16-parallel-iteration13/README.md)
