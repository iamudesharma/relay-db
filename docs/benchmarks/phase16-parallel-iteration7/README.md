# Iteration 7 voice, runtime and query execution

SQLite WAL/FULL remains the production default. Native, prepared query handles, workflow triggers, materialized query declarations and the new voice alignment and workflow continuation settings remain experimental. Voice Duplex owns the model and media paths. RelayDB owns authoritative playback evidence, state and durable coordination.

| Track | Change | Qualification boundary |
| --- | --- | --- |
| A · Haru | The existing provider uses continuous local audio and exposes assistant transcript fragments. Existing capability negotiation disables dynamic context, tools, recording and provider resume. | The configured Haru-4B Q4_K weights and speech.cpp library were absent, so real overlapping Haru audio remains unqualified. [Local preflight](haru/preflight.json) · [Provider contract](https://github.com/iamudesharma/voice-duplex/blob/main/docs/HARU.md) |
| B · Playback | The local cascade binds TTS text to complete emitted PCM segments, validates response and generation, and seals confirmed prefixes through existing fenced RelayDB voice actions. | Both backends recovered the confirmed prefix after restart. Acoustic playback and sub-segment word alignment retain separate requirements. [Voice results](voice/README.md) |
| C · Readiness | Classified the explicit retry tail at RelayDB's pre-execution tenant admission boundary. The adapter now records the refused operation or scope-discovery stage without request data. The launcher records its real exit in its own trap. | The configured real-model slot remains one. Wider model concurrency and the device-level target stay open. |
| D · Post-call | User transcript proposals require bounded fields and an exact quotation tied to a current source revision. Duplicate and conflicting proposals can be reported without changing authoritative facts. | Explicit approval and revalidation still govern publication. Local model extraction can yield no accepted proposal. |
| E · Workflow | Optional continuation repeats one handler after committed batched progress, with one allowance for an empty cursor wrap. | The existing periodic recovery remains active. Adaptive policy or cross-shard batching needs stronger evidence. |
| F · Triggers | A bounded scoped registry uses the existing workflow tick and reads actual committed document, workflow-terminal and voice-finalization events. | Application-level session-ended and expired events and webhook effects remain separate. [Trigger evidence](../phase16-iteration7-triggers/README.md) |
| G · Prepared RelayQL | Authenticated scoped prepared handles bind declared scalars to existing typed execution and invalidate on index/schema change. | Existing network RelayQL retains its separate feature. [Query evidence](../phase16-iteration7-prepared-query/README.md) |
| H · Materialized queries | Explicit bounded aggregate definitions rebuild under a durable lease and check source freshness before returning results. | Full refresh is the initial maintenance path. [Materialization evidence](../phase16-iteration7-materialized/README.md) |
| I · ANN | A persisted proximity-graph diagnostic compares navigation against fixed IVF and exact truth under work limits. | Runtime routing and representative passage gates remain independent. [ANN evidence](../phase16-iteration7-ann/README.md) |
| J · Capacity | The fixed arrival driver separates generator-only, fresh-connection and keep-alive transport controls. | Dedicated matched application and durable storage qualification remain open. [Capacity evidence](../phase16-iteration7-capacity/README.md) |

## Playback and review contracts

Alignment applies to new consented local cascade calls when `VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT=1`. Each TTS call supplies its own spoken text and emitted PCM byte count. The session validates cumulative delivery. Acknowledgements advance only the matching response. The engine stores complete confirmed segments as an authoritative prefix and preserves generated text separately. An interrupted segment or fractional millisecond at the boundary can conservatively remain unconfirmed. A crash before sealing can leave the heard history incomplete.

The aligned conversation coordinate includes the authenticated tenant and principal. The prompt reader requires an aligned proof per retained turn, so legacy unaligned context cannot be mistaken for heard text. On opt-in calls the local provider omits speculative assistant content from its rolling model history. The external review worker extracts from consented finalized user text and keeps every model proposal unverified. Existing application transcript exports retain their previous file lifecycle.

## Readiness-tail attribution

The archived one-second warnings occurred in the concurrent mock fixtures. They follow an explicit `RATE_LIMITED` admission response and the adapter waits exactly 1,000 ms before its one retry. The RelayDB default admits 100 commands per tenant in each one-second window before executing admitted commands. The revised trace reproduced this refusal and identified `transact`, `voice_advance`, `get` and `list`. These are command-level observations across the mock fixture. Their timing does not assign every warning to an individual session's readiness. [Historical voice outcomes](../phase16-parallel-iteration6/voice/README.md) · [Final diagnostic](voice/README.md) · [Admission source](../../../crates/relay-server/src/lib.rs)

## Reproduction

Build the profiles and verify executable hashes before timing. The voice suite uses cached Zipformer Streaming English 20M, LFM2.5 350M Q5_K_M, Pocket TTS English 18M and all-MiniLM-L6-v2 Q8_0 assets. It measures the interval from client-observed server speech end to delivered PCM. Its local WebSocket client acknowledges consumed PCM and has no device playback timer. [Release commands](verification/README.md) · [Voice test executable hashes](voice/test-executables.sha256)

```sh
export SHERPA_ONNX_LIB_DIR=/path/to/cached/sherpa-onnx/lib
export VOICE_DUPLEX_RELAYDB_PLAYBACK_ALIGNMENT=1
bash scripts/phase16/run_voice_duplex_local.sh /tmp/relaydb-i7-voice \
  target/phase16-iteration7-release/release/relaydb \
  target/phase16-iteration7-native/release/relaydb \
  target/phase16-iteration7-voice/store_contract \
  target/phase16-iteration7-voice/duplex_e2e \
  target/phase16-iteration7-voice/local_models_benchmark \
  target/phase16-iteration7-voice/local_models_smoke

mkdir /tmp/relaydb-i7-workflow
for variant in off-1 on-1 on-2 off-2; do
  enabled=0
  if [[ $variant == on-* ]]; then enabled=1; fi
  RELAYDB_I7_CONTINUE=$enabled PYTHONPATH="$PWD/scripts/phase16" \
    sdks/python/.venv/bin/python \
    docs/benchmarks/phase16-parallel-iteration7/workflow/timing-driver.py \
    target/phase16-iteration7-release/release/relaydb native wake 4 \
    "/tmp/relaydb-i7-workflow/$variant" --rounds 1
done
```

## Measured database diagnostics

- Native workflow continuation completed and recovered all 64 jobs and 64 status events across four matched runs. The median observed terminal time fell from 3.285–3.291 s to 0.295–0.540 s. Median first progress moved from 23–25 ms to 30 ms. The first continuation arm's foreground GET p95 was 13.21 ms, versus 1.37 and 2.50 ms in the two controls. Each arm used four physical scopes and just one observed diamond per scope, so continuation stays opt-in. [Four-run accounting](workflow/README.md)
- Prepared RelayQL returned the same result and plan in all 80 pairs per statement shape and backend. Median request bodies fell from 252 to 186 bytes for the compact query and from 529 to 301 bytes for the eight-predicate query. End-to-end p95 improved in three arms and worsened in the eight-predicate SQLite arm. [Paired query timings](../phase16-iteration7-prepared-query/README.md)
- Materialized grouped counts matched live results in all 30 measured pairs per engine over 1,024 rows. SQLite live and stored p95 were 4.578 and 0.425 ms. Native live and stored p95 were 5.798 and 0.257 ms. Full refresh cost 6.101 and 17.403 ms respectively. [Raw materialization results](../phase16-iteration7-materialized/README.md)
- Across 96 independent uniform 10,000 × 768 holdouts, the experimental persisted proximity graph scored 0.3542 Recall@10 with 16.338 ms p95. Fixed IVF scored 0.3948 with 3.020 ms p95. The existing IVF policy remains opt-in and the experiment has no runtime routing integration. [ANN comparisons, bounds and recovery](../phase16-iteration7-ann/README.md)
- Each five-second capacity arm offered 24,000 requests with an identical schedule. Generator-only had 149 pre-dispatch misses. Keep-alive had zero misses and one drain completion. A fresh TCP connection per request produced 5,845 scheduling misses and 2,264 failed connection opens. Every arm had zero driver queue drops. These shared-host diagnostics cannot by themselves attribute the fresh-open errors to a specific socket limit. [Capacity accounting](../phase16-iteration7-capacity/README.md)

## Production gates

Dedicated sustained workloads, Linux, physical power-loss, hosted Windows, signed provenance, public-CA deployment and approval-gated production promotion retain their separate requirements. Earlier benchmark failures and source captures are preserved.

[Integrated verification](verification/README.md)
