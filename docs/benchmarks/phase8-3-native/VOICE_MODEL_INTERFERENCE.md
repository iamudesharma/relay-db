# Voice and model interference

The standalone example runs on four physical native shards. Each shard has one tenant, one voice session, and, in the mixed profile, one concurrent model worker. The tenant credentials pass through the normal embedded catalog authentication and authorization paths. The grouped arm uses two durability domains of two shards. The global arm uses one domain for four shards. Both use a 100 µs grouping window, 8 MiB segment targets and a 128 MiB retained log limit per domain. The independent arm uses the native local WAL. All arms use the foreground-aware checkpoint scheduler and a 16-transaction soft threshold.

Each voice workflow checks session metadata, durably finalizes a transcript, reads the original turn, assembles conversation history and user preference context, reads the agent configuration, replays the durable event and advances the turn fence. The context request budgets 8 KiB for the bounded history and preference. A failed workflow stops that session and records the first error and failed stage. Stage samples reflect completed embedded operations and include the final drain.

The mixed profile runs the voice workflows alongside bounded bulk transactions containing an edge update, two Float32 vector replacements, and an indexed 8 KiB document replacement. Each model workflow checks temporal graph traversal, filtered exact cosine top-five and an indexed overflow read. It records overloads and errors while continuing with the next idempotent update. The capture counts the typed `Overloaded` variant at both stage and workflow boundaries. Each mixed voice turn also looks up its tenant's graph neighborhood and exact cosine top-three, timed as `voice_graph_context` and `voice_exact_context`. An overloaded model reader contributes a stage failure and an `optional_context_misses` count. The turn can still complete with the stored voice context. Other errors stop the session. Voice-only arms omit model data and the two supplemental lookups. Compare the individual shared voice stages when evaluating interference because the overall workflows contain different work.

Stored voice context uses the regular shard reader. Graph and exact-vector scans, including the voice supplement, use the separate bounded memory reader. The workloads share the pager, physical durability domain and configured memory budget.

Run from the repository root when the main benchmark matrix has finished. Each arm starts from a new seeded database. The Python capture records stage histograms, checksums of the measured source and executable, process CPU and peak RSS, host load, in-window and drained work, and checkpoint and physical synchronization differences from warm-up.

```sh
cargo build --locked --offline --release --manifest-path experiments/native-storage/Cargo.toml --example phase83_mixed_models
python3 scripts/benchmark_phase83_mixed.py \
  experiments/native-storage/target/release/examples/phase83_mixed_models \
  /tmp/relay83-voice-models.jsonl --seconds 60
```

The producer is closed-loop. Its measured turn rate represents this embedded fixture. It excludes inference, audio processing and network/media transport. [Benchmark source](../../../experiments/native-storage/examples/phase83_mixed_models.rs) · [Capture script](../../../scripts/benchmark_phase83_mixed.py)

The one-second grouped smoke run completed 37 voice and 75 model workflows within the window. Four of each completed during drain. It recorded 13 checkpoints, zero workflow errors, and 39 successful samples and two overloads for each supplemental voice lookup. Build and short dwell screening activity overlapped the smoke run. [Smoke capture](voice-models-smoke.jsonl)

The initial six 60-second cases used a 2 KiB text budget. The context builder includes recent turn text before memories. Twenty-nine turns at 70 bytes each left 18 bytes, so the 20-byte preference dropped from the response. The fixture assertion stopped every session after 28 completed turns while the model workers kept running. This capture records the fixture error and the early stop. It cannot measure sustained voice and model interference. The corrected capture starts from the same source inputs with an updated example. Apply the runtime patch and then the voice patch to the base commit recorded in the JSONL header for exact input reconstruction. [Initial context-budget screen](voice-models-context-budget-screen.jsonl) · [Frozen runtime patch](runtime-source.patch.gz) · [Voice fixture patch](voice-models-after-runtime.patch.gz)

With the corrected 8 KiB fixture, each grouped voice-only session completed 90–94 turns in four seconds. Each mixed session completed 43 turns while model workers completed 346 workflows and the engine completed 52 checkpoints. Both arms recorded zero workflow errors. [Corrected smoke](voice-models-context-budget-smoke.jsonl) · [Fixture Clippy log](verification/voice-models-context-clippy.txt)

## Corrected 60-second results

Each arm had four voice workers. The recorded voice workflow counts exclude the four additional turns completed during drain in every arm. Latency p99 values come from merged per-worker histograms and include completed drain operations. All six arms finished with zero voice workflow errors. The end-of-arm one-minute host load ranged from 2.92 to 3.81. [Qualified raw cases](voice-models-qualified.jsonl)

| Native WAL | Voice-only turns | Mixed turns | Voice-only finalize p99 | Mixed finalize p99 | Mixed stored context p99 | Voice turns missing optional context |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent | 4,979 | 2,322 | 79.69 ms | 125.83 ms | 1.84 ms | 33 |
| Two-shard groups | 5,302 | 2,496 | 71.30 ms | 134.22 ms | 1.70 ms | 4 |
| Global shared | 5,057 | 2,924 | 67.11 ms | 100.66 ms | 2.10 ms | 35 |

| Native WAL | Model workflows in window | Typed model overloads | Graph p99 | Exact vector p99 | Indexed overflow p99 | Completed checkpoints |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent | 4,601 | 46 | 2.23 ms | 1.77 ms | 0.85 ms | 647 |
| Two-shard groups | 4,975 | 20 | 1.70 ms | 1.57 ms | 0.66 ms | 719 |
| Global shared | 5,371 | 481 | 3.15 ms | 2.10 ms | 1.11 ms | 787 |

Every model workflow failure was a typed `Overloaded` at a read stage. Graph traversal accounted for 29, 16, and 476 overloads in the three mixed arms. The durable bulk commit stage recorded zero errors. Successful supplemental voice graph and vector lookups each had p99 below 1.7 ms in all three mixed arms. The global domain finished more model workflows and recorded more read overloads under this offered closed-loop workload. [Qualified raw cases](voice-models-qualified.jsonl)
