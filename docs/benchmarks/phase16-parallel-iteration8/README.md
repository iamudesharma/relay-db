# Iteration 8 voice reliability and incremental execution

SQLite WAL/FULL remains the production default. Native and the new optional application and execution paths retain their qualification gates. Voice Duplex provides speech processing. RelayDB provides persistence and durable coordination.

| Workstream | Implementation and evidence |
| --- | --- |
| Session readiness | Opt-in atomic session and ticket creation plus one live-state CAS. The median setup command count fell from 15 to 11. Private tracing correlated every successful readiness sample of 500 ms or longer to an explicit rate refusal in the 8/s screen. [Readiness evidence](readiness/README.md) |
| Grounded memory | External bounded extraction and exact recorded-source validation. The local LFM recovered six of eight held-out sources with six of six precision. Both engines passed explicit approval, later-session context retrieval, correction and forgetting. [Extraction and approval evidence](../phase16-iteration8-postcall/README.md) |
| Haru and model concurrency | Verified pinned Haru, measured real overlapping PCM on both engines and reopened both ended sessions. A separately configured cascade completed one, two and four actual sessions. [Haru evidence](haru/README.md) · [Cascade evidence](voice/README.md) |
| Browser playback | Bounded local diagnostics for delivered PCM, scheduled audio, consumed cursor, clear and reconnect. The signed reconnect recipe makes at most one attempt and rejects late callbacks from the prior socket. |
| Lifecycle triggers | Fenced database voice end, observed expiry and cleanup publish reserved outbox events in the same transaction. The existing application post-call workflow remains the sole owner of its atomic enqueue. [Lifecycle contract and checks](../phase16-iteration8-lifecycle/README.md) |
| Materialized counts | Opt-in refresh updates bounded COUNT state after verified replay. SUM and unavailable or incomplete membership use full rebuild. In the 1,024-row control, Native p95 refresh moved from 18.184 to 13.471 ms, and SQLite moved from 6.872 to 7.139 ms. Every result matched live execution. [Materialization evidence](../phase16-iteration8-materialized/README.md) |
| Workflow continuation | The optional guard checks held voice and non-bulk write reservations and a 25 ms elapsed-cycle cutoff. It did not improve foreground GET p95 in either repeat and remains opt-in. [Workflow and Native write evidence](workflow/README.md) |
| Representative retrieval | Offline exact and gold-source accounting of both archived IVF passage captures. All 768 orders verified against Float32. Million-passage evidence remains open. [Passage analysis](retrieval/README.md) |

Browser diagnostics record Web Audio scheduling. The Node controller test uses simulated audio buffers and interruption. Physical speech and acoustic playback require an instrumented device or loopback capture.

The core voice lifecycle observes expiry through a fenced operation. A deployment must invoke this operation for a known session. App-owned session expiry and consent-aware workflow finalization keep their existing lifecycle. No new background scan is introduced.

## Local reproduction

Build the RelayDB profiles with the same cargo feature set used for Iteration 7, using the Iteration 8 target directories below. The Native profile also disables default features.

```sh
features=graph,native-shared-wal,studio,workflow-event-triggers,remote-durable-workflows,reactive-shared-evaluation,optimizer-statistics,remote-prepared-relayql,derived-vector-hw-sha
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration8-release -p relay-cli --features "$features"
CARGO_INCREMENTAL=0 cargo build --locked --offline --jobs 1 --release \
  --target-dir target/phase16-iteration8-native -p relay-cli --no-default-features --features "$features"
```

For the setup comparison, pass the frozen Voice Duplex `duplex_e2e` executable and the dual and Native-only RelayDB binaries to `scripts/phase16/voice_readiness_i8.py`. The script starts a fresh authenticated loopback server per arm. It keeps the same rate policy, alternates the arm order, offers 16 sessions per arm at 2 or 8 sessions per second, and correlates setup command counts to a private tag. It retains failed arrivals in the result. The session write is one transaction over the existing collections, and the live transition uses a version-checked write. Retry remains limited to explicit pre-execution `RATE_LIMITED` responses.

```sh
export DYLD_LIBRARY_PATH=/path/to/cached/sherpa-onnx/lib
python3 scripts/phase16/voice_readiness_i8.py \
  --dual target/phase16-iteration8-release/release/relaydb \
  --native target/phase16-iteration8-native/release/relaydb \
  --app ../voice-duplex --duplex target/phase16-iteration8-voice/duplex_e2e_pacing \
  --output /tmp/relaydb-i8-readiness
node scripts/phase16/voice_playback_browser_test.mjs ../voice-duplex/web/call/client.js
```

Configure `VOICE_DUPLEX_RELAYDB_COMPOUND_SETUP=1` to opt in to transient-session setup changes. `VOICE_DUPLEX_SETUP_TRACE=1` enables private setup observations at INFO level. The trace includes per-command and stage timing, connection reuse versus a fresh authenticated handshake, and the scoped initial capability request. The handshake duration includes network and server authentication together. The browser opts into local playback observations with `?diagnostics=1` and bounded signed recovery with `?resume=1`. The browser timeline keeps at most 128 records and contains neither transcript content nor authorization material.

Dedicated sustained capacity, dedicated Linux, hardware power-loss, hosted Windows, signed provenance, public-CA deployment and explicit promotion and publication retain independent acceptance gates.

[Integrated verification](verification/README.md)
