# Parallel development iteration 11

SQLite WAL/FULL remains the production default. Native, opt-in retrieval
policies, and the controlled Native application beta keep independent
qualification gates.

| Workstream | Current implementation and evidence |
| --- | --- |
| Native writes | Bounded compact encoding and independent producer-side checksum preparation reduced logical WAL from about 94.6 to 10.8 KB per acknowledged 32-record transaction in the compact arms. Write p99 and workload acceptance varied across repeats. Synchronization remained about 94–98% of coordinator busy time. [WAL ledger](wal/README.md) |
| Voice transport | The existing FIFO reserves control headroom. The writer distinguishes stalls, failures and closed output, drops obsolete queued generations, and bounds playback acknowledgements by written audio. [Fault and WebSocket regressions](voice-transport-faults/README.md) |
| Sustained voice | Both final releases completed and durably ended four of four real five-minute sessions. Native completed 168 turns at 609 ms first-PCM p95. SQLite completed 170 at 508 ms. All 2,446 background document operations completed. The historical output-path failure did not recur and its cause remains unresolved. [Final stage results](voice-candidate/README.md) · [Frozen Native reference](voice-reference/native/summary.json) |
| Short voice controls | The mixed graph, memory, vector and document screen completed all 288 background requests and ended all eight sessions. The separate two-session controls durably ended both sessions and finished ten real turns per backend. Haru produced overlapping PCM on both final releases, and both terminal sessions survived reopen. Haru first PCM from the start of input was 183 ms on SQLite and 190 ms on Native. [Mixed screen](voice-mixed/README.md) · [Two-session controls](voice-two-session/summarized.json) · [Haru SQLite](haru/sqlite/summary.json) · [Haru Native](haru/native/summary.json) |
| Context relevance | Opt-in evidence-balanced ranking raised Recall@3 from 0.078 to 0.656 on 16 newly authored holdouts per backend, with zero observed stale or unauthorized results. Both arms recovered every labeled revision at ten. [Evaluation and limits](../phase16-iteration11-context-relevance/README.md) |
| Context summaries | In 16 actual local speech turns across both engines, the LFM request included the exact 97-revision summary in all four positive cases and omitted it in all twelve invalidation cases. The opt-in path uses exact source revisions, a bounded event fence and private-memory revalidation. [Isolated prompt results](summary-prompt-isolated/) · [Failed first probe](summary-prompt/) |
| Grounded memory | On 20 independently authored local LFM holdouts, the opt-in screen recovered 36/41 eligible revisions, compared with 31/41. Unsupported proposals fell from nine to zero. The screen missed one of four labeled conflict cases. [Independent evaluation](extraction/README.md) |
| Agent inbox | Recipients can wait for a bounded notification page, inspect unread items and acknowledge a specific revision. On both engines, two independent agent clients recovered a deterministic tool result and advanced the original task after process restart without creating a duplicate. The scheduled expiry test reclaimed an expired receipt after reopen. [Process fixture](inbox-processes/) · [Inbox contract](../../AGENT_INBOX.md) |
| Adaptive materialization | The dense SQLite decision already defers membership decoding until after replay preflight. The previous crossover failed to reproduce, so the existing opt-in policy stays in place. [Iteration 10 evidence](../phase16-iteration10-materialization/README.md) |
| Passage corpus | On 1,120 disjoint HotpotQA passages and 32 held-out queries, both final releases completed all 320 authenticated offers with identical ordered top tens across engines. Exact, HNSW, Linear Int8 and IVF64 recovered 61/64 gold sources. IVF4 recovered 54/64. The representative million-passage target remains open. [Corpus and timing evidence](passage/) |
| Native beta | The loopback smoke restored an authenticated terminal session and an acknowledged document. Both live and restored shutdowns reported one healthy Native WAL domain. No SQLite-format files appeared in the live root, archive or restore. [Smoke result](beta/smoke.log) · [Operator guide](../../VOICE_NATIVE_BETA.md) |

Dedicated sustained runs, dedicated Linux, physical power-loss recovery,
hosted Windows, public-CA deployment, signed provenance, and explicit
promotion and publication approval remain independent requirements. [Production readiness](../../PRODUCTION_READINESS.md)

The Iteration 10 manifest recheck matched all 463 captured artifacts.
[Historical evidence recheck](verification-prerequisites/i10-captures.log)

Both locked RelayDB builds passed all 14 local package checks. The audit
covered Native dependency and executable symbols, the extracted runtime,
legacy conversion, crash recovery, graph and memory SDK calls, scoped
stdio and HTTPS MCP, and macOS Studio. The source comparison verified 41
protected paths. The two intentional changes are confined to compact
encoding and producer-side checksum preparation.
[Verification commands and results](verification.md) ·
[Native independence](package/native-independence/summary.json) · [Protected paths](source/protected-boundary.json)

Remaining local work includes repeatable Native write-tail improvements,
acoustic latency, voice isolation under live publication and background
maintenance, task and tool context attachment, broader memory relevance
and representative million-passage qualification. The historical Native
output failure and the earlier adaptive materialization crossover remain
unresolved. Runtime retention beyond bounded inbox expiry and the existing
cleanup policies remains open.
