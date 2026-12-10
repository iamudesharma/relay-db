# Parallel development iteration 13

This work starts from the verified Iteration 12 worktree. SQLite WAL/FULL remains the production default. Native WAL and preparation, bounded writer background progress, the durable tool ledger and the unified context checkpoint are opt-in. Previous workload captures, model identities and package fingerprints remain with their original iterations. [Iteration 12 evidence](../phase16-parallel-iteration12/README.md)

## Native WAL qualification

The fixed-arrival workload sends 80% point reads and 20% durable overwrites to 32 tenants on four shards. Pairs reverse the order of default and compact, use one frozen executable for each matched matrix, and verify up to one acknowledged transaction per tenant after reopening the data directory. Generator misses, database refusals and after-window successes are counted separately. [WAL runner](../../../scripts/phase16/run_wal_iteration13.sh)

All 30 current-executable database arms at 400, 1,300 and 1,920 requests/s reconciled 1,086,000 offers and replayed all 960 sampled receipts. At 1,300/s with 32 records per write, compact WAL decreased encoded bytes per transaction by about 87% and brought write p99 from 66.6–72.9 ms to 51.4–53.3 ms. The five-minute pair measured 76.487 ms default and 57.526 ms compact write p99. All these compact arms exceeded the 50 ms objective. Shared-host trials and process interruption tests leave the dedicated 20-minute and two-hour gates, controller-level write behavior and physical power-loss recovery open. [Full WAL evidence](WAL.md) · [Native acceptance contract](../../native/PRODUCTION_READINESS.md)

The first sandbox attempt could not bind a local listener. A loopback retry with the previous frozen executable supplied a separate 400/s control. [Original preflight](wal/restricted-loopback-first/) · [Previous-executable control](wal/rate-400/) · [Control summary](wal/rate-400-summary.json)

## Native commit pipeline and scheduling

The Native producer experiment moves immutable JSON encoding ahead of ordered staging while preserving the tentative predecessor, durable barrier and publication path. The finite model checked 585 histories and 13,709 states. The compact global-WAL test reopened five separate process-exit cuts and checked atomic visibility of a two-record write and recovery of an earlier acknowledged write. The adapter checked concurrent compare-and-swap and receipt replay after toggling producer encoding, on independent and global Native WAL.

The opt-in scheduling policy limits consecutive voice selections when background work is queued. It preserves the original real-time-to-bulk bound and all existing admission limits. [State model, failure assumptions and selection guarantees](STORAGE_AND_SCHEDULING.md)

## Mechanical verification, regression history and simplification

The dependency-free Rust checker exercises the production-linked deadline logic at controllable atomic steps and the pure production cursor gate. It verified 13,270 deadline schedules and 1,700 cursor cases. The negative control rejected an unchecked cancellation-store implementation. The historical audit validates evidence references and records the targeted generalized replay, allocation and related runtime properties. SQLite and Native now use one cursor position and scope rule, one stream identity digest and one event filter predicate. [Mechanics and archived history](../../REGRESSION_INVARIANTS.md) · [Regression registry](../../REGRESSION_REGISTRY.json) · [Invariant registry](../../INVARIANT_REGISTRY.json) · [Source accounting](source-inventory/README.md)

## Transaction fingerprinting

The v1 receipt fingerprint streams borrowed values into the original SHA-256 digest. It preserves recursive key ordering, array ordering, mutation tags and all durable receipt bytes. A reference check compared 980 digests with the previous materializing implementation, covering all five operations, nested shapes, insertion orders, escaped Unicode, signed zeros, wide objects and the positive version boundary. The compatibility runner seeds receipts with the old executable, alternates old and new servers on that root, checks that replay leaves the event cursor unchanged and verifies that changed arguments fail with the expected receipt conflict. [HTTP runner](../../../scripts/phase16/fingerprint_http_i13.py)

For JSON scalars both paths use the same serde formatter. For an array, both serialize each child recursively in array order. For an object, both serialize the same children in ascending key order. Induction on the JSON tree therefore yields the same serialized body. The transaction wrapper writes the same sorted mutation and document fields, in the original transaction order, under the same digest domain prefix.

The optimized Rust executable alternated the two fingerprint functions in 16 pairs of 101 calls. Median per-call times were 3.744 → 1.811 µs for the small control, 191.518 → 98.316 µs for nested objects, and 267.904 → 265.519 µs for the escaped-string payload. Authenticated replay from previously written receipts matched all compatibility checks. Full-executable HTTP latency rose on SQLite and was mixed on Native. [Raw function timing](focused/fingerprint-timing.log) · [Authenticated replay, gains and regressions](FINGERPRINT.md)

## Retrieval scale and relevance

The pinned HotpotQA training shard and retained validation data produced a plan for 100,000 distinct passages. Two encoding checkpoints committed 11,636 passage vectors and all 64 query vectors with the original E5 weights and tokenizer. At 10,000 passages, the final packages returned matching results in all 800 disk and hybrid profile/query pairs. Linear Int8 matched all exact neighbors, and 64-probe IVF matched 95.0%. Both packages passed all 24 disk reopen checks. Exact-vector RRF found 55/64 supporting sources on the independent holdout versus 54/64 for exact-vector search. Full wide-corpus encoding and serving remain open. [Passage results and memory bounds](PASSAGE.md) · [Plan and encoder evidence](passage/) · [HotpotQA dataset and license](https://huggingface.co/datasets/hotpotqa/hotpot_qa)

## Durable agent execution and application testing

The experimental ledger adds operation policy, approval, attempt ownership, bounded results, terminal handling and explicit reconciliation of unknown outcomes. Unified context checkpoints keep bounded authoritative references, then recheck each selected domain under current authorization. SQLite and Native embedded tests exercised restart, cancellation, correction, forgetting, disabled policy and revocation. Both final packages attached exact ledger revision 4 with result 361 after process restart and omitted the checkpoint on actual speech after correction, forgetting, cancellation and a different agent. The revoked credential was denied after reopen. Voice Duplex owns inference, transport and media. Its evidence distinguishes context in the transmitted prompt from WebSocket audio timing and generated-answer quality. [Agent ledger and checkpoints](../phase16-iteration13-agent/README.md) · [Voice Duplex evidence](../phase16-iteration13-voice/README.md)

## Qualification scope

The default, all-feature, Native-only and standalone research test suites, strict Clippy, formatting, locked releases and all 14 final package checks passed. The verification record preserves initial build and default-stack failures and their passing reruns. Dedicated sustained and Linux runs, physical recovery, hosted Windows, signed provenance, public-CA deployment, production promotion and publication remain independent gates. [Local verification](verification/README.md) · [Production readiness](../../PRODUCTION_READINESS.md)

[Source archive and executable fingerprints](executables.sha256) · [399 verified benchmark capture digests](captures.sha256)
