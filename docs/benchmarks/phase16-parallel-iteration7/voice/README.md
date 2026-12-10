# Local speech, confirmed playback and readiness

The final frozen SQLite WAL/FULL and Native-only release executables each passed 40 application child checks. The Bash launcher and its caller independently recorded exit zero. Both engines passed the authenticated store contract, misbound and revoked credential tests, aligned-prefix recovery, signed reconnect, real cascade interruption and generated-frame fencing. [Launcher exit](isolated/run-status.json) · [Caller exit](outer-status.txt) · [SQLite accounting](isolated/sqlite.jsonl) · [Native accounting](isolated/native.jsonl) · [Executable and model hashes](isolated/executables-and-models.sha256)

| Engine | Speech probe 1 | Speech probe 2 | With background load | After forgetting | Mixed cycles | Peak speech test process RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 250 ms | 174 ms | 153 ms | 64 ms | 16 | 162.11 MiB |
| Native-only | 148 ms | 139 ms | 184 ms | 107 ms | 14 | 166.73 MiB |

First audio measures client-observed server speech end to first delivered PCM. These are four probes per engine with one real model session at a time. CPU and RSS in the summary describe the speech test process, including embedded STT. The LLM, embedding and TTS sidecars have separate logs and processes. The mixed fixture includes document writes, bounded graph reads, reactive update acknowledgement, vector build/publication, durable jobs and expiry requests. It is a short concurrent regression. A stand-alone GraphRAG load comparison and device playback timing remain open. [Per-case metrics](summary.json) · [Host before](isolated/host-before.log) · [Host after](isolated/host-after.log)

Both engines recorded an aligned turn in all four speech latency probes. The explicit preference reached both initial sessions and was absent after forgetting. Each backend retained four final user rows and four generated assistant rows, with zero partial transcript rows. The separate interrupted-turn test reopens the database and checks that confirmed context includes the played prefix and excludes unheard text. Generated transcript exports remain separate. [SQLite recovery](isolated/sqlite/aligned-reopened.log) · [Native recovery](isolated/native/aligned-reopened.log)

The runtime completed three post-call jobs per engine. A second worker pass completed zero and the scoped reader could replay status while being denied worker writes. The local model emitted zero accepted grounded candidates in this fixture. The summary and candidate-review artifacts both remained unverified. Separate deterministic tests validate exact quotation, source revision, duplicates, conflict handling and bounds. [Post-call accounting](summary.json) · [Candidate tests](../verification/voice-candidate-review.log)

## Admission boundaries

Real-model targets of two and four ran one session and received one and three explicit capacity refusals respectively on each engine. The pinned provider stays at a single local inference slot. [SQLite real-model control](isolated/sqlite/speech-barge.log) · [Native real-model control](isolated/native/speech-barge.log)

The mock fixture measured ten fresh and ten reused-socket sessions per backend. Fresh/reused readiness medians were 19.70/14.08 ms on SQLite and 50.64/546.89 ms on Native. Reused maxima were 1,019.62 and 1,062.85 ms. The separate concurrent mock isolation trace recorded nine SQLite and seven Native pre-execution tenant refusals across `get`, `list`, `transact` and `voice_advance`. Each refusal carried a 1,000 ms retry. Command-level logs establish the refusal path. Per-session tracing would be needed to account for every readiness tail. Connection reuse, rate policies, queue limits and model permits keep their existing defaults. [SQLite mock trace](isolated/sqlite/concurrent_mock_sessions_are_isolated.log) · [Native mock trace](isolated/native/concurrent_mock_sessions_are_isolated.log)

Haru's pinned model and Metal library were unavailable. Its full-duplex runtime, device playback and resource results remain separate from the cascade above. [Asset preflight](../haru/preflight.json) · [Reproduction](../README.md#reproduction)
