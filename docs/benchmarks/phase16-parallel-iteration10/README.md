# Parallel development iteration 10

SQLite WAL/FULL is the production default. Native, the experimental inbox,
adaptive materialization and generated summary checkpoints have independent
qualification boundaries. The previous source, executable and failure
captures remain under their iteration directories.

| Workstream | Implementation and evidence | Remaining acceptance |
| --- | --- | --- |
| Native durability | The locked current-source HTTP example exercised group formation, compact prepared writes, small and multi-record transactions, device-sync configuration and post-reopen receipt replay. [Raw results and workload](native/README.md) | The compact arm missed arrivals. A 1 ms grouping window saved no barriers in the high-rate arm and added p99 latency in the four-shard small transaction arm. Keep default scheduling and independent strict Native acceptance. |
| Adaptive extraction | One bounded external follow-up improved eligible-source recall from 44.7% to 75.9% on 52 held-out conversations. Proposals retained exact quotations and source revisions. [Extraction evidence](../phase16-iteration10-extraction/) | The 80% target remains open. Precision moved from 95.5% to 93.0% and p95 from 90.59 to 180.76 ms. Continue human review before revision-fenced publication. |
| Conversation summaries | The opt-in post-call summary worker records a generated artifact, model revision, session revision, exact transcript versions, expiry and completed job digest. Inspection revalidates inputs and refuses concurrent partition changes. [Summary evidence](summary/) | Prompt composition and downstream invalidation from independent persistent-memory corrections or forgetting remain open. |
| Real voice | SQLite completed 4/4 five-minute sessions and 170 turns. Native completed 3/4 and 129 reported turns after a websocket output-path failure. Both document workloads completed. [Stage attribution and raw captures](voice/) | Native four-session acceptance failed in this window. A follow-up separates queue-full and writer-closed diagnostics. Full mixed maintenance, independently sustained inference and acoustic measurements remain open. |
| Agent inbox | Opt-in ordered task messages use the existing durable transactions, current task fences, registered agents and bounded expiry sweeps. [Contract](../../AGENT_INBOX.md) · [Verification](../phase16-iteration10-inbox/README.md) | Scheduled sweeps, resource contention, broader retention and event delivery remain open. |
| Adaptive materialization | The explicit Rust strategy uses bounded replay or full rebuild while preserving exact arithmetic and existing publication checks. All 384 sampled materializations matched live results. [Measured results](../phase16-iteration10-materialization/README.md) | The SQLite dense crossover failed to reproduce. The adaptive strategy remains opt-in and Rust-only. |
| Context relevance | Fixed and adaptive produced identical ordered results on eight new conversational cases per backend. Logical reads fell from 22 to 10. Recall@3 was 0.333, exposing displacement by eligible distractors. [Measured results](../phase16-iteration10-context-quality/README.md) | The offline ranking variant improved nDCG@3 but left Recall@3 unchanged. Production ranking uses the existing defaults. |
| Representative passages | Audited the local 638-passage benchmark and pinned encoder, and documented larger corpus options. [Corpus provenance and requirements](../phase16-iteration10-passage/README.md) | The representative million-passage requirement remains open. |
| Lifecycle and retention | The inbox adds bounded idempotent cleanup. The audit records dependencies among receipts, replay, voice state, candidate approval, evidence and immutable archives. [Retention audit](../../AGENT_INBOX.md#retention-dependencies-across-the-runtime) | Terminal identity reclamation, transcript sweep bounds and backup retention remain separate lifecycle work. |
| Controlled beta | Added a loopback Native bootstrap with pinned inputs, authenticated readiness and a successful real application session through WebSocket termination. The beta restored the ended session and document into a fresh root. [Operator profile](../../VOICE_NATIVE_BETA.md) · [Smoke evidence](beta/) | This profile targets local application testing with a single cascade slot. Dedicated performance and release gates remain external. |

No dedicated benchmark target was configured. Dedicated 20-minute windows, the
two-hour soak, dedicated Linux, physical power-loss recovery, hosted Windows,
signed provenance, public-CA deployment and explicit promotion and publication
approval remain separate gates. [Production readiness](../../PRODUCTION_READINESS.md)

The earlier unattributed SQLite store error during concurrent verification
retains its original open status. It has separate evidence from the current
capacity scheduling misses and the Native voice output-path failure.
[Iteration 9 evidence](../phase16-parallel-iteration9/README.md)

[Verification ledger](verification/README.md) · [Capture fingerprints](captures.sha256)
