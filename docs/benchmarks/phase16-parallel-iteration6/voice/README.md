# Voice Duplex application integration

This local control reuses the optional Voice Duplex store in the separate application checkout. The authenticated store binds its service credential to the configured tenant and partition before writes. Both adapter arms validate the same identity. The mock comparison alternates fresh WebSocket connections and an opt-in pool of up to eight connections. Cases reuse the same application executable, barge-in fixture, backend, admission policy and application commands. The short diagnostic sample supports medians and ranges.

The real pipeline uses Zipformer streaming 20M INT8, LFM2.5 350M Q5_K_M, Pocket TTS 18M and a pinned 384-dimensional all-MiniLM-L6-v2 Q8_0 model. The applications connect only to local endpoints. The source WAV is the installed Zipformer fixture. Each cross-session probe starts a separate Voice Duplex application test on the same database. An explicitly supplied preference is present in two sessions. The forgotten-preference control uses the same authenticated scope and audio input. Generated candidates from the post-call fixture remain unverified.

The speech timer starts at the client-observed server speech-end event and ends on the first delivered PCM. STT captures the speech acquisition interval where present. Scoped context can include local embedding time. LLM and TTS stages have their own boundaries and may overlap. The captured CPU and peak RSS account for the Voice Duplex test process, including embedded STT. LLM, TTS and embedding sidecars have separate processes. The browser, device audio, acoustic latency and provider-aligned heard text are separate. The provider records playback offsets and preserves the reconnect cursor.

RelayDB's finalized rows drive the post-call worker. The app's existing consented transcript export can retain its own local file. Real-audio grading here uses a single preference and leaves graph traversal relevance and conflicting evidence across calls open. The current Haru adapter exposes continuous local audio with no dynamic context injection, tool calls or provider resume. Its model was outside this run.

## Reproduction

Build the two RelayDB releases from the recorded features. In the sibling Voice Duplex checkout, build the existing test executables while reusing installed Sherpa libraries.

```sh
export SHERPA_ONNX_LIB_DIR=/absolute/path/to/sherpa/lib
export CARGO_INCREMENTAL=0
cargo test --locked --offline --all-features --no-run
```

From RelayDB, pass those four exact executable paths to the driver. This uses the existing local model assets and cached Pocket model files and starts only disposable loopback services.

```sh
bash scripts/phase16/run_voice_duplex_local.sh /tmp/relaydb-i6-voice \
  target/phase16-iteration6-release/release/relaydb \
  target/phase16-iteration6-native/release/relaydb \
  /absolute/path/to/store_contract-executable /absolute/path/to/duplex_e2e-executable \
  /absolute/path/to/local_models_benchmark-executable /absolute/path/to/local_models_smoke-executable
```

The earlier five-backend comparison has its own software, host and sample scope. This follow-up compares the two RelayDB backends and the pool setting. The first speech rehearsal failed to find the active Sherpa library because macOS stripped the loader environment at the shell boundary. Setting the path within the launcher corrected it. The successful rehearsal overlapped other build activity. [Five-backend baseline](../../voice-duplex/README.md) · [Loader failure](speech-rehearsal/sqlite/relaydb_store_satisfies_the_contract.log) · [Corrected rehearsal](speech-rehearsal-loader-fixed/sqlite.jsonl)

## Isolated local results

Both frozen executables completed all 38 recorded tests in their arms. The isolated speech run started with zero Cargo or rustc processes and its host swap-out counter stayed unchanged. One real model slot remained configured. The attempts to occupy two and four slots received one and three deliberate capacity refusals. The concurrent mock control verified six independent sessions on each backend. [SQLite raw outcomes](isolated/sqlite.jsonl) · [Native-only raw outcomes](isolated/native.jsonl) · [Model and executable fingerprints](isolated/executables-and-models.sha256)

| Backend | First two sessions (ms) | Mixed speech (ms) | After forgetting (ms) | Context stage range (ms) | Peak application RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 212, 361 | 260 | 126 | 19.01–51.65 | 159.17 |
| Native global WAL | 293, 193 | 224 | 179 | 47.75–50.11 | 164.41 |

First audio measures server-detected end of speech to delivery of PCM to the application test. Across the one-turn probes, STT including speech acquisition took 6.46–6.52 s. LLM first fragment took 52.85–271.81 ms on SQLite and 81.25–172.69 ms on Native. Per-case mean TTS time to first audio ranged from 33.00 to 42.43 ms across both engines. Application test user CPU ranged from 1.22 to 1.33 s per probe. Neither engine recorded input or output frame drops in these probes. Sample size leaves tail percentiles and the physical voice-to-voice target open.

Each backend completed 15 tiny background cycles while one real speech session ran. The cycles exercised document writes, acknowledged reactive events, graph reads, vector index publication, external job transitions and expiry. Across four speech test sessions per backend, RelayDB retained four final user rows and four final generated assistant rows, with zero partial rows. The explicit preference reached both initial sessions and was absent in the fresh session after forgetting. Both backends passed the real barge-in fixture, wrong-tenant and wrong-partition denial, signed reconnect after restart, playback cursor recovery and credential revocation. The post-call fixture completed three jobs, did no duplicate work on retry and retained two unverified artifacts and three ordered status events. A reader could replay status and received HTTP 403 on a worker write.

| Backend | Session creation median fresh / pooled (ms) | Readiness median fresh / pooled (ms) | Barge-in to clear median fresh / pooled (ms) | Readiness max fresh / pooled (ms) |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 12.329 / 8.095 | 23.567 / 13.694 | 0.170 / 0.185 | 1,028.720 / 1,018.616 |
| Native global WAL | 21.417 / 15.783 | 52.556 / 44.312 | 0.272 / 0.231 | 1,057.698 / 1,050.163 |

Each mock arm uses ten samples. The approximately one-second delayed admission-retry tail remains present. Across 12 direct pooled operations per backend, median final transcript persistence was 0.538 ms SQLite and 4.969 ms Native. Median tool claim and completion was 1.209 and 10.220 ms respectively. Direct transcript persistence had one delayed retry tail on each engine. Haru-4B, device playback, provider-aligned heard text, and sustained inference concurrency remain outside the measured scope.

The outer zsh bookkeeping step hit a read-only variable after the workload returned. Both backend captures reached their final case, every recorded test exited zero and neither backend emitted driver stderr. The reconciled report preserves that distinction. [Metrics and accounting](summary.json) · [Outer shell status](wrapper-exit.txt)
