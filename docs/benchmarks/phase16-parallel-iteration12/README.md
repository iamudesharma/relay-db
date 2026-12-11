# Parallel development iteration 12

This iteration starts from the working Iteration 11 tree and its follow-through benchmarks. SQLite WAL/FULL remains the production default. Native WAL preparation and unified agent context retain separate experimental or opt-in gates. The previous [mixed database and phrase data](../relaydb-followthrough/README.md) and [Iteration 11 archive](../phase16-parallel-iteration11/README.md) are retained.

| Workstream | Implementation and evidence |
| --- | --- |
| A · Writer fairness | A continuously eligible bulk lane sees at most four further real-time selections before the next bulk-lane selection, subject to voice priority and completion of already selected groups. The production selector passes the previous 19-request witness, 7,665 bounded configurations, continuous foreground arrival, a concurrent voice/bulk arrival, and actual database expiry and cancellation integration. [Contract, assumptions and tests](../../REGRESSION_INVARIANTS.md#shard-writer-request-level-fairness) |
| B · Regression coverage | The machine-readable ledger grew from 26 to 41 cases, including 19 reproduced or recorded outcomes and 22 contracts. Every item identifies its evidence, backend or feature assumptions and status. [Registry](../../REGRESSION_REGISTRY.json) |
| C · Verification | The structured registry has 19 invariants. The independent finite models checked 5,461 deadline histories and 19,531 retention histories. Real-thread deadline tests added 64 races. SQLite retention coverage includes reopen and a neighboring tenant. The audit distinguishes bounded model checking, property tests, fault injection and mathematical arguments. [Invariant registry](../../INVARIANT_REGISTRY.json) · [Audit](../../REGRESSION_INVARIANTS.md) |
| D · Simplification | Shared SQLite retention statements consolidated two copies of the state lookup and count write. The scoped source dropped from 638 to 632 lines. [Caller audit](../../REGRESSION_INVARIANTS.md#sqlite-retention-consolidation) · [Component inventory](../../SOURCE_INVENTORY.json) |
| E · Phrase matching | Two distinct terms use one adjacency test from the shorter position list. Repeated two-term queries inspect consecutive positions without binary search, improving embedded p50 from 17.2 to 9.9 µs. The 43,680-case phrase oracle and all 3,200 authenticated HTTP checks passed, including the independent HotpotQA control. HTTP timings were mixed. [Performance and accuracy](PERFORMANCE.md#phrase-specialization) |
| F · Native writes | Both 30-second Native arms completed 39,000 authenticated offers including drain and replayed all sampled receipts. Compact WAL reached 46.5 ms write p99 and default reached 63.1 ms. The one-record, checksum-only, and combined controls have separate results. The dedicated promotion gates remain open. [Native performance](PERFORMANCE.md#native-coordinator-and-mixed-scheduler-screens) · [Protected paths](protected-paths.json) |
| G · Unified context | A feature-gated read-only command and typed Rust client compose existing retrieval, confirmed turns, a version-pinned application summary, checkpoint, recipient inbox, pinned tool outcomes and workflow status. The API verifies each scope and separates the read boundaries and revalidation contracts. Embedded authorization and response tests passed on both engines, and the HTTP test exercises same-collection success and wrong-collection denial. [API contract](../../UNIFIED_AGENT_CONTEXT.md) |
| H · Actual task prompt | Eight actual local speech calls across the two engines verified the task start, restart-resume with the committed peer result, omission of the corrected outcome, and cancellation. Voice Duplex assembled the real LFM request and retained inference and media ownership. [First fixture failure](../phase16-iteration12-voice/task-first/) · [Passing retry](../phase16-iteration12-voice/task-transcript-dir/) |
| I · Freshness reuse | In separate actual-LFM positive controls over 97 transcript revisions, the second unchanged lookup took 12.9 → 6.8 ms on SQLite and 16.9 → 10.5 ms on Native. Each comparison has one measured reuse sample. An injected transcript revision change suppressed the next attachment on both engines. Consent, job binding and private memory still get independent fresh checks. Changed or unusable event intervals fall back to the full transcript verifier. [Summary cache evidence](../phase16-iteration12-voice/summary-cache/) |
| J · Retrieval qualification | Both engines completed 64 authenticated searches over 10,000 disjoint HotpotQA passages and returned identical ordered top tens. HNSW matched 318 of 320 exact neighbors across 32 queries. Exact and HNSW each retrieved 55 of 64 labeled sources. [Corpus, engine timings and parity](PASSAGE.md) |

## Source accounting

These are scoped physical-line deltas from the working baseline. Runtime and test lines are counted separately.

| Component | Runtime added / removed | Tests added / removed |
| --- | ---: | ---: |
| Writer selection and deadline integration | 9 / 2 | 264 / 0 |
| Two-token position executor | 23 / 2 | Existing exhaustive oracle, no new Rust fixture |
| SQLite retention | 26 / 32 | 24-step retention model |
| Atomic deadline gate | 0 / 0 | 58 / 0 |
| Unified context core, protocol, server and client | 908 / 10 | 412 / 0 |
| Voice Duplex session task, prompt and transcript proof | 421 / 25 | 109 / 2 |

The inventory covers 303 Rust files, 86,741 workspace-source lines and 135,588 total Rust lines, including tests and research. Build flags, tooling and prose are accounted outside the runtime column. The prior 50% source-reduction investigation remains open. Of the 41 protected Iteration 11 paths, 39 matched the archived checkpoint. The two differences are the Native model and recovery test extensions inherited from the prior audit. Native kernel, catalog and WAL source contents match that checkpoint. [Inventory](../../SOURCE_INVENTORY.json) · [SHA-256 comparison](protected-paths.json)

[Frozen executable and source archive digests](frozen.sha256) · [Raw timing captures](timing/) · [Capture digests](timing-captures.sha256) · [Focused verification and preserved failures](focused/)

## Local verification

RelayDB formatting and strict all-feature Clippy passed on retry; the initial formatting and boolean-lint findings are retained. Strict default Clippy, default, all-feature and Native-only tests, standalone research formatting, Clippy and tests, and locked workspace releases passed. Both locked packages passed all 14 local checks covering archive extraction, SQLite-free Native independence, legacy conversion, lost-ack recovery, graph and memory SDKs, Studio and stdio and HTTPS MCP. Voice Duplex passed package formatting, strict all-feature Clippy, 121 default tests and 127 all-feature tests. [Workspace results](verification/workspace-status.txt) · [Package results](verification/package-status.txt) · [Native audit](verification/native-independence.json) · [Voice evidence](../phase16-iteration12-voice/README.md)

Dedicated sustained work, dedicated Linux, physical power-loss recovery, hosted Windows, signed provenance, public-CA deployment and explicit promotion and publication approval remain independent requirements. [Production readiness](../../PRODUCTION_READINESS.md)
