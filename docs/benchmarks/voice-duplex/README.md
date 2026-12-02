# Voice Duplex local qualification

This development run exercised Voice Duplex (upstream base 5ea6f491), the authenticated Rust SDK, and disposable RelayDB servers on one macOS host. The application and server used local development builds. SQLite WAL/FULL remains the production default. Native remains experimental. No paid inference service participated.

## Real speech

Each row represents one three-turn call. The client streamed a recorded speech fixture through Zipformer streaming 20M INT8, a local llama.cpp server, and Pocket TTS 18M. Times measure server-detected end of speech to first received PCM. Cold start, end-user acoustic latency and perceived speech quality require separate measurements.

| LLM | RelayDB | Memory | Three observations (ms) | Median (ms) |
|---|---|---|---|---:|
| LFM2.5 350M Q5_K_M | SQLite | off | 134, 66, 78 | 78 |
| LFM2.5 | SQLite | empty scope | 448, 146, 72 | 146 |
| LFM2.5 | Native | empty scope | 147, 70, 74 | 74 |
| Qwen2.5 0.5B Q4_K_M | SQLite | off | 106, 78, 136 | 106 |
| Qwen2.5 | SQLite | empty scope | 153, 93, 161 | 153 |
| LFM2.5 | SQLite | validated preference, local 384-D MiniLM | 384, 178, 191 | 191 |
| LFM2.5 | SQLite | enabled, concurrent database work | 120, 68, 67 | 68 |

The seeded preference reached the local LLM on all three turns. Empty-scope context calls averaged 4.25 ms on SQLite and 4.80 ms on Native with LFM. The seeded context call, including local encoding, averaged 27.37 ms. The seeded call's STT interval averaged 6.56 seconds including speech acquisition. LLM time to first fragment averaged 160.5 ms across three turns. TTS time to first audio averaged 37.5 ms across 11 synthesis requests. These are different measurement boundaries and cannot be added. Consent also enables transcript persistence, and the runs were sequential development checkpoints. They do not isolate the causal cost of memory. Three turns cannot establish p95 or p99.

The seeded call generated 24 kHz mono signed 16-bit PCM. Response duration divided by generated audio duration was 0.068, 0.041 and 0.047 for its three turns. The final queue gauge was zero. Input drops, input coalescing and output drops were zero. Peak queue depth was not sampled. Process samples during the call gave the following observed maxima. Sampling can miss short peaks and omits encoder, GPU and shared model allocations.

| Process | Peak sampled CPU (%) | Peak sampled RSS (KiB) |
|---|---:|---:|
| Voice Duplex | 25.8 | 157840 |
| RelayDB | 13.7 | 30976 |
| llama.cpp | 13.3 | 45680 |
| Pocket TTS | 82.5 | 113024 |

One real session ran. With its configured model slot occupied, targets of two and four produced one and three explicit capacity refusals respectively. The mixed call completed alongside 44 background cycles covering document writes, acknowledged subscription events, graph reads, tiny vector-index publication, external workflow jobs and bounded expiry sweeps. The results characterize that fixture size only. Haru-4B was not run. Its adapter advertises no dynamic memory injection.

## Store comparison

The same deterministic mock barge-in workload completed 25 of 25 measured samples on each backend. Each sample started a fresh client test process. Ready time includes session creation. Clear time ends when the client receives the clear event. It does not measure speaker output or provider cancellation completion. Values are nearest-rank p50 / p95 in milliseconds. At n=25, nearest-rank p99 is the maximum and is omitted. Six concurrent mock sessions also passed isolation on RelayDB.

| Backend | Create | Ready | Barge-in to clear |
|---|---:|---:|---:|
| In-memory | 1.504 / 2.263 | 3.173 / 4.110 | 0.169 / 0.189 |
| Voice Duplex SQLite | 5.347 / 6.453 | 7.783 / 9.703 | 0.155 / 0.190 |
| PostgreSQL | 12.427 / 15.814 | 16.014 / 19.325 | 0.155 / 0.220 |
| RelayDB SQLite | 14.425 / 1025.023 | 29.110 / 1042.928 | 0.163 / 0.253 |
| RelayDB Native | 21.938 / 25.956 | 61.523 / 1070.670 | 0.171 / 0.413 |

RelayDB's explicit admission refusal permits one delayed retry. The one-second tail is visible in session setup. Playback clearing stays local. Across 12 additional direct adapter operations per backend, median finalized transcript write and tool claim-plus-complete times were 1.476 and 3.710 ms on RelayDB SQLite and 6.063 and 12.803 ms on Native.

## Recovery, acceptance and limits

The disposable-service tests covered signed reconnect, stale attachment rejection, durable playback cursor, database restart, independent tenants, revoked credentials, atomic ticket consumption, tool retry and transcript expiry. The memory fixture covered explicit correction and forgetting. An external post-call worker completed six steps, a repeat completed zero, and a partition reader received HTTP 403. Summary and candidate artifacts require separate validation before memory publication.

Development attempts included a rejected ticket representation, PostgreSQL aggregate decode failure, startup admission failures, a timed-out real barge-in fixture, 25 Native test processes that exited before inference because the Sherpa library path was missing, a stale attachment after reconnect, a workflow ID collision on reopened sessions and an encoder publication deadline miss. Corrections and reruns preceded the successful figures above. The acceptance extracts preserve failed test results and failed benchmark exits separately from the final sample cohorts. A Native shared-WAL workspace test failed once and passed on isolated and full-suite reruns.

Consented transcript documents and native voice fences use separate writes. Exact transcript redelivery deduplicates when the timestamp and other fields match. Provider-aligned native finalization, word-level heard-text recovery, full application event replay, isolated time-to-recover distributions, physical playback clearing and browser/device timing remain unqualified. Graph context is scoped and bounded, but conversational graph relevance and historical conflict handling have no end-to-end audio quality grade. Post-call candidates remain unverified. These tests do not establish large-scale inference capacity or change Native promotion status.

## Reproduction and evidence

Use adjacent RelayDB and Voice Duplex checkouts with these local changes. Follow the Voice Duplex checkout's docs/RELAYDB.md for environment variables, launcher, PostgreSQL fixture and workflow worker. Build RelayDB with graph, reactive-subscriptions and remote-durable-workflows for the mixed workload, adding native-shared-wal for Native. From Voice Duplex, set RELAYDB_BIN to the absolute path to the resulting relaydb binary. Real runs also need the local model endpoints and sample WAV configured as described there.

```sh
cargo test --locked --all-features
python3 scripts/benchmark-mock-store.py --backend memory --runs 25
python3 scripts/benchmark-mock-store.py --backend sqlite --runs 25
python3 scripts/benchmark-mock-store.py --backend postgres --runs 25
VOICE_DUPLEX_STORE_TIMINGS=1 VOICE_DUPLEX_MOCK_RUNS=25 python3 scripts/test-relaydb-store.py
RELAYDB_TEST_NATIVE=1 VOICE_DUPLEX_STORE_TIMINGS=1 VOICE_DUPLEX_MOCK_RUNS=25 python3 scripts/test-relaydb-store.py
VOICE_DUPLEX_TEST_REAL_AUDIO=1 VOICE_DUPLEX_SAMPLE_PROCESSES=1 python3 scripts/test-relaydb-store.py
VOICE_DUPLEX_TEST_REAL_AUDIO=1 VOICE_DUPLEX_MIXED_LOAD=1 python3 scripts/test-relaydb-store.py
VOICE_DUPLEX_RELAYDB_POSTCALL=1 python3 scripts/test-relaydb-store.py
```

Per-sample evidence is in [mock.jsonl](mock.jsonl), [durable.jsonl](durable.jsonl), [audio.jsonl](audio.jsonl), [seeded and mixed calls](audio-additional.jsonl), [process samples](resources.jsonl) and [test outcomes](acceptance.jsonl). The extracts omit credentials and raw conversation text.
