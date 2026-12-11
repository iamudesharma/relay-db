# Iteration 14 Voice Duplex

The fixtures use actual local Zipformer speech recognition, LFM2.5 inference and Pocket synthesis. Recorded PCM goes through the application's WebSocket transport. Transport timings end at the application/client boundary. Device acoustic latency and generated-answer quality remain unmeasured.

## Short-WAV investigation on the Iteration 13 packages

The frozen baseline repeated the original 2.420 s request WAV byte for byte. The input crossed the production VAD start threshold in its 420 ms frame. The historical 6.625 s control first crossed it around 400 ms. Both are 16 kHz mono PCM. An overlap control retained the short WAV and delayed the first real LFM stream by 1.2 s so the second speech onset could occur while the first response was live. A separate memory-store cell used the same short input and no RelayDB session. [App probe and raw timings](barge-diagnostic-i13/)

| Application store | Original short WAV | Short WAV with first LFM stream held | Long WAV | Short WAV with in-memory store |
| --- | --- | --- | --- | --- |
| RelayDB SQLite | Generation 1 cleared, then durable fence rejected | Passed | Passed | Passed |
| RelayDB Native | Passed | Passed | Passed | Passed |

In the SQLite failure the application received generation 1 creation at 3,093.973 ms, then emitted generation 1 audio-clear at 3,559.889 ms. The second input start reached the client at 3,559.960 ms. RelayDB rejected the durable fence with `STALE_FENCE`. The app closed before sending the replacement response. This trace establishes that VAD and client audio-clear succeeded in this occurrence. The [original Iteration 13 short-WAV failure](../phase16-iteration13-voice/application-baseline-retry/sqlite-application/speech-barge.log) timed out at the audio-clear wait and did not capture the same sequence, so its cause remains open. The app's opt-in diagnostics now capture the failed fence operation, supplied epoch and authoritative epoch when available.

The final frozen Iteration 14 SQLite package passed three consecutive unchanged short-WAV attempts and all three held-overlap, long and memory controls. The three original attempts emitted generation 1 audio-clear 465.4–466.7 ms after the first response was created, and each replacement generation completed. The earlier stale fence did not recur. Independent Native barge coverage above used the Iteration 13 frozen package. [Final SQLite run](barge-diagnostic-final-sqlite/)

## Declarative speech confirmation controls

The Voice Duplex integration gates a declarative task start on the signed session's explicit confirmation phrase and the final recognized text. Both final packages completed real local speech for unrelated input without creating a task. The fixed synthetic inputs were then isolated at the boundary before the model request. Both packages decoded the longer confirmation as `T THE VERY VACATION TASK`, `Now start my task` as `NOW STARRED MY TASK`, and `Run my task now` as `NOW`. The application suppressed task submission for those mismatches. These captures have no successful spoken start or terminal declarative replay. [Initial run](declared-final/) · [First input trace](declared-asr-trace/) · [Second input trace](declared-clear-fixture/) · [Third input trace](declared-imperative-fixture/)

The production Zipformer and VAD repeated the missing leading phonemes without any RelayDB or LFM process. Six fixed imperatives and six short, non-speech onset variants still lost or mistranscribed their openings. A later fixed spoken lead-in preserved the complete imperative. That recording independently decoded as `AH DO THE TASK NOW`, and the real application used the exact normalized phrase `Ah, do the task now.`. Other audio still refused the start. [Original ASR preflight](asr-preflight.log) · [Nonspeech onset controls](asr-onset-preflight.log) · [Spoken lead-in controls](asr-spoken-lead-in-preflight.log) · [Recorded fixtures](asr-inputs/)

## Completed declarative task on both packages

The real spoken request created an authorized durable task at revision 1. An external LFM call received bounded task context and returned the schema-checked plan `{"number": 19}`. The registered owner could not approve its own declared step. A separate provisioning credential approved the step. A registered peer received the authorized inbox delivery, accepted ownership, and requested the separately approved `verify` tool. Its fenced execution receipt committed the deterministic result `361`. [Final speech, policy and ledger traces](declared-bounded-final/)

The original 2,048 conservative-token context budget rejected the post-tool checkpoint with `OVERLOADED (context_tokens)`. The app still uses 2,048 for legacy tasks. Declared tasks respect their server definition, with app caps of 3,072 conservative tokens, 8,192 bytes and 40 ms. The final fixture measured the stitched source view before minting. [Exact upstream refusal](declared-budget-reason/)

| Package | Estimated conservative tokens | App task/checkpoint stage | Resume request bytes | WebSocket first audio | WebSocket response done |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 2,439 | 5.555 ms | 2,180 bytes | 220 ms | 462 ms |
| Native | 2,427 | 7.714 ms | 2,180 bytes | 205 ms | 943 ms |

These are individual resume turns. After the app process and database restarted, the actual LFM requests carried task revision 5, the authorized result at ledger revision 4, and the private memory reference at revision 1. Memory correction removed the task checkpoint from subsequent speech prompts. The peer then consumed the exact ledger evidence, and authoritative inspection verified completed task revision 6 with a model receipt, approval receipt and tool receipt. A later speech turn omitted the terminal task and still returned audio.

## Actual speech under mixed application pressure

The initial matched run reused a warmed provider pair. Each final frozen SQLite and Native configuration completed ten actual turns with memory attached. A serial background worker paced offers at 12/s while speech ran. It recorded 1,403 offers and 1,148 successes. All 255 failed offers were fixture inbox operations. The writer was correctly denied 128 times because the fixture had not offered the task to the recipient, and the paired reader found no delivery to acknowledge 127 times. The fixture also submitted 128 workflows before the corresponding local runtime was enabled, so it observed zero workflow completions. These partial application results preserve request refusals and give no evidence of successful inbox or workflow completion. [Initial mixed traces](mixed-live-final/)

| Package | Bounded progress | WebSocket first audio, ten turns | Background offers | Successful | Whole-server max voice/realtime/bulk queue wait |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite | Off | 121–195 ms | 329 | 269 | 0.545 / 0.387 / 0.035 ms |
| SQLite | On | 110–533 ms | 362 | 296 | 1.118 / 0.333 / 0.025 ms |
| Native | Off | 118–207 ms | 340 | 278 | 6.562 / 10.993 / 0.017 ms |
| Native | On | 111–259 ms | 372 | 305 | 6.070 / 6.220 / 1.370 ms |

The shutdown histograms include setup, the quiet controls, and the overlapping window. They time queue waits at the shard rather than voice transport or model inference. At this low offer rate, the cells do not establish a wall-clock progress guarantee or a tail-latency result. The fixture now offers the inbox task to the authorized recipient and configures a narrow, trusted workflow runtime before starting measurement. Materialized aggregate refresh remains embedded and was outside this tenant HTTP workload.

The corrected three-turn retry passed all four cells. The app attached memory on all 12 actual turns and completed all 436 paced background operations. Each inbox-consume operation comprises a watch and a revision-fenced acknowledgement. The fixture advanced the opaque cursor after each acknowledgement. It acknowledged 38 inbox messages and observed 38 of 39 workflow submissions complete by cutoff. The Native-off cell ended with one pending message and one pending workflow. [Corrected mixed traces](mixed-live-cursor-control/)

| Package | Bounded progress | Duration | WebSocket first audio, three turns | Successful offers | Whole-server max voice/realtime/bulk queue wait |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite | Off | 8.39 s | 121–152 ms | 101 | 0.452 / 0.538 / 0.034 ms |
| SQLite | On | 8.70 s | 113–152 ms | 105 | 0.606 / 0.312 / 0.029 ms |
| Native | Off | 9.88 s | 115–172 ms | 119 | 5.934 / 5.927 / 0.033 ms |
| Native | On | 9.19 s | 112–167 ms | 111 | 5.738 / 4.096 / 1.879 ms |

The intermediate startup retry used TOML where this CLI requires JSON. The next retry enabled workflow execution and verified the first fenced inbox ack, then observed retained acknowledged rows because the fixture had not supplied a cursor. The final run used the supported configuration and inbox pagination contract. [Configuration rejection](mixed-live-corrected/) · [Pre-pagination retry](mixed-live-corrected-json/)

## Voice Duplex verification

The final declared-budget app passed formatting, strict all-target all-feature Clippy, and both locked test suites. The all-feature suite passed 130 tests with 18 ignored. The default suite was freshly rebuilt and passed 122 tests with 4 ignored. A prior cached default attempt passed the runnable tests but listed the ignored scratch detector because the shared Cargo target reused its unit executable. That raw run and diagnostic executable fingerprint are retained. The initial integrated build found a missing fence trace type annotation, which was corrected before the passing gates. Both checkout copies checked each live file against its preserved preceding version. [Build, test and binary evidence](application-verification/)
