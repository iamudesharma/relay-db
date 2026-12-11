# Real local cascade and session isolation

The compound adapter passed all 40 application checks per engine. They include authenticated contracts, signed reconnect, stale-frame fencing, actual audio interruption, durable playback-prefix recovery and rejected credentials. The launcher and caller both exited zero. The following measurements are one real inference session at a time using application-observed server speech end to delivered PCM.

| Backend | Baseline probes | Concurrent database load | After forgetting | Peak speech test process RSS |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 199, 140 ms | 137 ms | 101 ms | 162.36 MiB |
| Native-only | 192, 160 ms | 142 ms | 119 ms | 162.80 MiB |

The measured speech process includes embedded Zipformer. LLM, TTS and embedding services are separate. SQLite completed 16 mixed background cycles and Native completed 15. Each engine kept four final user and four final assistant rows with no partial transcript rows. Both initial real sessions received the seeded preference and the post-forgetting session had no attached preference. These are short fixtures on one shared host. [SQLite capture](cascade-recovery/sqlite.jsonl) · [Native capture](cascade-recovery/native.jsonl) · [Launcher result](cascade-recovery/run-status.json)

## Explicit one, two and four-slot experiment

The unchanged default is one local-model WebSocket slot. Its two- and four-session probes admitted one session and refused the rest. Source inspection shows one shared STT worker with per-stream recognizer state. The normal LFM launcher is also configured for one parallel sequence. The separate SQLite-backed experiment varied the application session limit and LFM sequence slots together, supplying 4,096 nominal context per configured slot and leaving Pocket as a shared local service. Each socket verified its own server session identity. The isolated application credentials and media callbacks stayed scoped to that socket.

| Configured slots | Real audio completed | Durable session ends | First audible PCM relative to fixture input end |
| --- | ---: | ---: | ---: |
| [One](slots-1/summary.json) | 1/1 | 1/1 | −250 ms |
| [Two](slots-2/summary.json) | 2/2 | 2/2 | 63–98 ms |
| [Four](slots-4/summary.json) | 4/4 | 4/4 | −32 to 65 ms |

The concurrency fixture's input clip includes silence, so the last column is a different boundary from server-detected speech end. This is a short local workload using shared inference and the SQLite WAL/FULL application. The measured four-session run establishes functional concurrency for the explicit fixture configuration. Sustained inference concurrency and acoustic output qualification remain open, and no defaults changed. [Runner](../../../../scripts/phase16/voice_cascade_slots_i8.py) · [All timed exits](../timed-status.txt)

## Reviewed proposal in a spoken follow-up

The independent grounded-memory fixture passed actual LFM extraction, approval, subsequent app-store session retrieval via the IntelligentContext API, correction and forgetting on both backends. The added audio fixture reached approval and its later direct context check. The spoken variant produced real audio but reported zero context attachments on both backends for the synthetic query. Longer speech did not change that result. In the SQLite traces the context stage took 9 and 15 microseconds, consistent with an early return. The fixture has insufficient transcript and context-stage attribution to identify the exact reason. The spoken after-forgetting phase consequently did not run in this fixture. The independent real-audio test with a seeded preference passed its own recall and forgetting checks.

The first extra launcher had a Bash 3 empty-array expansion failure before either service child ran. Its exit trap returned zero, so the caller's first zero entry does not establish success. The corrected follow-ups recorded each child and nonzero wrapper result. The first executed variant also timed out waiting for a confirmed heard prefix. The subsequent attempts checked memory attachment with playback alignment disabled for that fixture only. [Grounded workflow](../../phase16-iteration8-postcall/README.md) · [First launcher error](postcall-speech.stderr) · [Playback-prefix attempt](postcall-speech-final/status.txt) · [Short follow-up](postcall-speech-reviewed/status.txt) · [Longer follow-up](postcall-speech-longer/status.txt)
