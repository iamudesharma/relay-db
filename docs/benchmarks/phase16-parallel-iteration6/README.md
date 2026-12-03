# Iteration 6 voice and runtime development

SQLite WAL/FULL remains the production default. Native and the new runtime, query and retrieval experiments retain their existing opt-in boundaries. Voice Duplex supplies inference, VAD, media transport and provider cancellation. RelayDB supplies durable state, retrieval, event replay and workflow coordination.

| Workstream | Implementation | Qualification boundary |
| --- | --- | --- |
| Voice Duplex | The optional adapter now supports bounded authenticated connection reuse, finalized RelayDB transcript rows and opt-in observed post-call workflows. The local cascade emits an internal finalized assistant transcript without repeating presentation deltas. | The playback cursor is a confirmed audio offset. Provider-aligned heard-text truncation needs alignment data. [Application workload](voice/README.md) |
| Native workflow execution | Opt-in reconciliation batching can commit a built-in job completion with its newly ready dependencies or terminal state. Optional status-triggered wakes supplement bounded 250 ms recovery polling. | External jobs retain their lease and reconciliation contracts. Sustained foreground isolation and retention remain separate. [Workflow evidence](../phase16-iteration6-workflows/README.md) |
| Reactive execution | Scoped subscriptions with a specific record, conversation or topic can share replay at identical boundaries. Each consumer keeps its own grants and cursor. | Media frames and live cancellation continue on their fenced ephemeral path. General filtered fan-out and reconnect storms remain open. [Network regressions](../phase16-iteration6-reactive/README.md) |
| Network RelayQL | The explicit `remote-relayql` CLI build feature gates authenticated HTTP and reliable WebSocket commands. Named scalar parameters compile to the existing typed planner. | Prepared server handles and wider query syntax remain separate. [Transport tests](../phase16-iteration6-query/README.md) |
| ANN navigation | Independent bounded routing screens compare alternatives on previously archived uniform embeddings and new holdouts. | Representative passage quality and million-passage latency remain independent gates. [ANN evidence](../phase16-iteration6-ann/README.md) |
| Capacity | Reconciled all 288,000 archived generator, PostgreSQL and SQLite offers from the previous 4,800/s screen. | Dedicated sustained throughput and durability equivalence remain open. [Capacity attribution](../phase16-iteration6-capacity/README.md) |

## Voice consistency

Voice Duplex response generations are local to a media attachment. The same durable session can reopen on a new attachment. Its RelayDB turn epoch fences queued coordination updates. The adapter verifies the credential's actual tenant and partition before the first operation, and the external worker does so before claiming work. The adapter surfaces exhausted connection slots, a failed exchange or an unknown acknowledgement as an error. It only retries an explicit rate-limit refusal automatically. Durable transcript writes retain exact redelivery deduplication and the existing consent and retention rules.

Observed post-call workflows retain one conditional transaction for both session finalization and workflow creation. External worker leases fence completions. Only an explicitly validated memory operation can promote candidate evidence. Post-call generated text remains unverified. Existing archives and event retention retain their separate lifetime.

## Local results

- The real one-session speech probes on both frozen engines reached first delivered audio in 126–361 ms from observed speech end. Two sessions per backend retrieved the explicit preference and the post-forget session omitted it. Both mixed probes finished 15 background cycles. Ten-sample mock controls showed lower median session readiness with opt-in socket reuse on both engines. Approximate one-second readiness tails remained. [Voice measurements](voice/README.md)
- In the Native four-scope embedded control, reconciliation batching cut transactions from 384 to 288 and durability barriers from 380 to 285. Jobs/s rose from 67.30 to 84.16. Native single-scope workflow p95 rose from 70.90 to 103.49 ms in the same screen. The Native four-scope server status-wake arm cut the maximum enqueue acknowledgement to first progress from 1,992.84 to 109.65 ms across eight workflows per arm.
- The offline ANN experiment recovered 0.4146 Recall@10 with bounded posting overlap, up from 0.3979 fixed routing on 96 independent uniform holdouts. Overlap added 8.8% artifact bytes under the same query work ceilings. The existing runtime routing stays in place.
- Offline capacity accounting found all 8,257 driver queue drops occurred with all 64 workers active at issue. No measured scheduling miss could have seen a full driver queue at its issue timestamp. The archived measurements leave individual scheduling stall causes and sustained capacity unresolved.

## Production gates

Dedicated sustained workloads, dedicated Linux, physical power-loss, hosted Windows, signed provenance, public-CA deployment and explicit promotion and publication approval remain separate. Prior failed capacity and ANN screens retain their original captures.

[Build and regression evidence](verification/README.md) · [Release and interoperability results](verification/interoperability/README.md) · [RelayDB source](source/relaydb.json) · [Voice Duplex source](source/voice-duplex.json) · [Verification-only source overlay](source/verification-overlay.json) · [Capture checksums](captures.sha256)
