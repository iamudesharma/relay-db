# Iteration 9 · Spoken memory and stateful execution

The application scope is Voice Duplex's local cascade backed by RelayDB. Synthetic speech is played through the actual PCM, Zipformer, prompt and Pocket response paths. Inference and media processing remain in Voice Duplex. Evidence-fenced memory publication, automatic session expiry, task checkpoints and materialized analytics use the existing RelayDB runtime. SQLite WAL/FULL is the production default. Native and the experimental capabilities retain their existing qualification gates.

## Spoken source diagnosis

The tests route audio through an authenticated ephemeral Voice Duplex WebSocket, acknowledge generated PCM under the existing playback contract and explicitly finalize the session. The affirmative statement must originate in its durably stored final user transcript. Initial fixtures using system speech and local Pocket TTS reached the real cascade but recognized fragments such as `URED REPLIES` or `T REPLIES`. Neither was eligible for grounded extraction. The decoder-only diagnostic reproduced the missing prefix across 320-sample frames, 1,600-sample frames and complete input buffers. The same Pocket waveform recovered `I PREFER SHORT REPLIES` with one second of leading silence. The legacy Zipformer configuration now primes each recognizer with decoder-only silence. An empty recognized input leaves the session available for the next utterance and can no longer start an ungrounded response. The test fixture uses 650 ms endpoint silence and sends a bounded trailing pause. Live VAD defaults are unchanged. [Initial Pocket attempt](spoken-origin-pocket/sqlite.jsonl) · [Decoder controls](spoken-stt-probe.log) · [Leading silence control](spoken-stt-leading-silence.log) · [Spoken source preflight](spoken-origin-primed/sqlite.jsonl)

The prompt observer forwards streamed inference to the pinned LFM service and collects the record identity, revision, source verification and content digest from the actual synthetic request. Acceptance requires that the expected record appears in that request. The app reviewer requires explicit confirmation and supports a version-checked correction. The archived synthesis artifacts and traces contain only these authored statements and synthetic scope identifiers.

Both SQLite WAL/FULL and the SQLite-free Native candidate passed all six sessions using the same frozen PCM stimuli. Each origin produced an eligible grounded proposal. The reviewer committed it once despite repeated approval. A later model request contained the exact approved memory and version 1. A consented correction changed it to version 2 under the same identity. Forgetting removed the record from subsequent prompts and it remained absent after reopening the database. Each session acknowledged actual PCM and verified a durable confirmed-playback prefix. The last verification is at the application acknowledgement boundary. Acoustic output and generated answer quality were outside the measurement. [SQLite trace](spoken-qualification/sqlite.jsonl) · [Native trace](spoken-qualification/native.jsonl) · [Exit ledger](spoken-qualification/status.txt)

The packaged SQLite and Native binaries also passed separate compiler-idle repeats with the final private outcome tracer. An earlier relinked SQLite check during concurrent software verification reported a store error on the correction turn. The earlier diagnostic grouped store errors, so the specific cause remains unresolved. The isolated packaged repeats used the same stimuli and retained the exact prompt assertion. [Packaged SQLite](spoken-packaged-sqlite-quiet/status.txt) · [Packaged Native](spoken-packaged-native-quiet/status.txt) · [Earlier failed control](spoken-packaged-sqlite-correctness/sqlite.stderr)

On the shared M1 Pro host, six successful SQLite sessions recorded 1.16–2.58 ms of context assembly and 72–766 ms from the server endpoint to first delivered PCM. Native recorded 1.13–1.77 ms and 75–597 ms respectively. Swap-outs increased during the run. These individual probes separate context from total response time and leave sustained latency qualification open. [Before](spoken-qualification/host-before.log) · [After](spoken-qualification/host-after.log)

The independent authored extraction holdout contains 12 scenarios and 25 labeled source revisions. LFM selected 13 with exact quotations, valid sources and zero unsupported selections. Ten eligible revisions were omitted and the deterministic policy excluded two implicit preferences. All 11 model calls returned valid structure. The observed precision was 1.000 and source recall was 0.520. This fixture retains the conservative authorization and human-review boundary. [Holdout responses](spoken-qualification/extraction-holdout.jsonl) · [Miss attribution](spoken-qualification/extraction-attribution.json) · [Labeled fixture](../../../scripts/phase16/postcall_holdout_i9.json)

## Voice admission

On pre-execution tenant-rate refusal the authenticated server now reports the time until the rate window is eligible again. Voice Duplex retries once using the bounded hint. Older releases omit the hint and take the previous one-second retry. A durable outcome reported as unknown does not enter this retry branch. The default rate remains 100 commands per tenant per second and scheduling, admission and lane limits retain the existing policy.

| Backend and offered rate | Prior / hinted readiness | Prior / hinted p95 among ready sessions |
| --- | ---: | ---: |
| SQLite, 8/s on one tenant | 14/16 · 16/16 | 1,015.88 · 302.73 ms |
| Native, 8/s on one tenant | 14/16 · 16/16 | 1,046.36 · 373.42 ms |
| SQLite, 8/s each across two tenants | 28/32 · 32/32 | 1,016.93–1,017.45 · 427.97–430.39 ms per tenant |
| Native, 8/s each across two tenants | 28/32 · 32/32 | 1,056.91–1,062.24 · 389.04–419.27 ms per tenant |

Both rate paths reached readiness for all sessions at 2/s and 4/s on either engine. Median steady setup was 11 commands. The 8/s hinted arms issued a median of 12 including retries. In the 8/s prior arms each tenant had one creation service-unavailable outcome and one ready-phase transport outcome. These short mock-provider arms isolate readiness from inference. Repeatability under longer runs and interference still need verification. [Per-tenant and stage records](voice-controls/readiness/)

## Matched real-model concurrency

Each actual Cascade session submitted two PCM turns. The controls bind one, two or four application slots to the same number of LFM parallel sequences, keep 4,096 context positions per sequence and reuse the fixed Zipformer waveform and Pocket provider settings. Each arm checked the WebSocket session identity, its recognizable user transcript, first PCM following the server speech endpoint and durable terminal state. The workload uses no background indexing and measures delivered PCM. [Outer and arm exits](voice-controls/status.txt)

| Backend / slots | Completed sessions and turns | Server endpoint to first PCM | Peak sampled aggregate process RSS |
| --- | ---: | ---: | ---: |
| SQLite / 1 | 1 session, 2 turns | 152–168 ms | 613.5 MiB |
| Native / 1 | 1 session, 2 turns | 120–131 ms | 553.3 MiB |
| SQLite / 2 | 2 sessions, 4 turns | 119–231 ms | 639.6 MiB |
| Native / 2 | 2 sessions, 4 turns | 62–493 ms | 599.2 MiB |
| SQLite / 4 | 4 sessions, 8 turns | 141–301 ms | 751.7 MiB |
| Native / 4 | 4 sessions, 8 turns | 188–606 ms | 744.7 MiB |

The RSS sum covers the application, RelayDB and local model processes. It excludes separate device and GPU accounting. Every tested Cascade session persisted a terminal state. The four-session Native arm crossed 500 ms on at least one turn. The tested configurations are explicit local controls. Sustained inference, acoustic playback and foreground contention at four real sessions still require independent evidence. [Cascade observations and resources](voice-controls/)

The pinned Haru Q4_K and Metal library passed an overlapping input/output fixture against both backends. Native recorded 24 audible output frames during input clips and SQLite recorded 67. First delivered PCM was 179 and 187 ms from start of input respectively. Both sessions used one continuous output generation and their ended state survived database reopen. Haru’s qualified path is continuous audio and durable RelayDB session state. Host swap activity increased during the combined voice controls. [Native Haru](voice-controls/haru-native/summary.json) · [SQLite Haru](voice-controls/haru-sqlite/summary.json) · [Host activity](voice-controls/host-after.log)

## Related verification

- The reviewed transcript source checks consent, finalized-user evidence, artifact integrity and the committed workflow result before atomic shard-local memory publication. Source deletion or changed consent suppresses affected memory on recall. [Evidence and lifecycle tests](../phase16-iteration9-reviewed-memory/README.md)
- The optional session expiry scanner runs through the existing maintenance loop. The scheduler authenticates its configured credential and checks a small page and bounded set of fenced transitions per pass. [Expiry correctness and recovery](../phase16-iteration9-voice-expiry/README.md)
- Application checkpoints use version checks, scope authorization, retry identities, explicit cancellation and two-step transfer. They store explicit application state and tool outcome references. [Checkpoint contract](../../AGENT_TASK_CHECKPOINTS.md)

## Passage retrieval and application capacity

Both backends completed all 320 authenticated passage queries on the 638-passage multilingual E5 fixture. Exact, HNSW, Linear Int8 and 64-probe IVF each recovered all exact neighbors in this small corpus and 125 of 128 judged sources. Four-probe IVF reached 0.850 exact-neighbor Recall@10 and 0.914 gold-source Recall@10. Approximate responses disclosed incompleteness. The fixture provides distinct exact and relevance judgments. The million-passage requirement stays open. [Passage captures](../phase16-iteration9-passage/)

The independent keep-alive capacity control used the frozen Iteration 4 binary at 1,200 offers/s for five seconds, 32 tenants, four shards and a benchmark-only rate policy. Each arm accounted for all 6,000 offers. SQLite completed all 6,000 in window and Native completed 5,994 in window plus six during drain. Write p99 was 7.46 ms on SQLite and 49.12 ms on Native for this fixture. The short control preserves the outstanding dedicated capacity and matched device-durability requirements. [Capacity captures](../phase16-iteration9-capacity/)

The Native capacity arm performed 1,200 transactions and 791 durability barriers, writing 113,655,436 WAL bytes. Synchronization occupied 4.593 of the coordinator’s 4.913 busy seconds. The earlier workflow pressure captures also measured synchronization as their largest coordinator component. These observations support further targeted durability measurement. Joint foreground contention, bounded terminal identity and receipt retention, and larger representative passage indexing are still open. [Capacity resource accounting](../phase16-iteration9-capacity/README.md) · [Prior workflow timing and recovery](../phase16-parallel-iteration8/workflow/README.md)

## Exact incremental materialization and checkpoints

The numeric materialization path preserves exact integer contributions and uses
the existing fallback for values or intermediate additions outside that path.
All 288 result comparisons in the embedded fixture matched live evaluation.
At 1,024 rows and one change, full versus incremental refresh p95 was 4.679 versus
1.493 ms on SQLite and 17.512 versus 8.639 ms on Native. At 16 changes over a
bounded 1,024-ID interval within a 10,000-document collection, SQLite increased
from 1.461 to 2.235 ms and Native decreased from 17.540 to 8.321 ms. The
whole-collection source-row limit is 4,096. [Numeric cases](../phase16-iteration9-checkpoints-numeric/README.md)

The checkpoint fixture reopened the database, ran the linked job and resumed
versioned agent progress. It verified duplicate mutation handling, permitted
handoff, denied credentials, cancellation, archive restore and tenant purge.
The experimental CLI smoke verified discovery, start and a second process
reading the exact checkpoint on both packaged engines.
[Checkpoint API](../../AGENT_TASK_CHECKPOINTS.md) · [CLI outcomes](../phase16-iteration9-checkpoints-numeric/cli-smoke-initialized.jsonl)

## Reproduction

Use the frozen binaries, pinned models and separately retained synthetic PCM. The launchers record arm and child outcomes under new output directories. Run the two launchers in sequence on a quiet host.

```sh
voice=target/phase16-iteration9-voice
evidence=docs/benchmarks/phase16-parallel-iteration9
export RELAYDB_SPOKEN_WAV_FIXTURE="$PWD/$evidence/spoken-native-long-replies/native"
# Set SHERPA_ONNX_LIB_DIR to the local Sherpa shared-library directory.
bash scripts/phase16/run_spoken_memory_i9.sh "$PWD/target/i9-repro-spoken" \
  "$PWD/$voice/relaydb-sqlite-qualification" "$PWD/$voice/relaydb-native-qualification" \
  "$PWD/$voice/local_models_benchmark-final"
bash scripts/phase16/run_voice_controls_i9.sh "$PWD/target/i9-repro-controls" \
  "$PWD/$voice/relaydb-sqlite-qualification" "$PWD/$voice/relaydb-native-qualification" \
  "$PWD/$voice/voice-duplex-release" "$PWD/$voice/duplex_e2e-final"
```

[Release and test ledger](verification/) · [Repository source archives](source/)
