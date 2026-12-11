# Five-minute real local cascade screen

Each backend offered four actual Zipformer, LFM and Pocket sessions with
separate model slots, using the retained Iteration 9 database executable and
the same Iteration 10 Voice Duplex stage-trace binary. The synthetic fixture
replayed a validated spoken utterance for five minutes per session. A
separate tenant offered four authenticated document operations per second
with four point reads for each single-document durable write. The arms ran
serially. Recording, retrieved conversation context and acoustic playback
measurement were outside this screen. [Pinned inputs](inputs.sha256) ·
[Raw traces and status](status.txt)

| Measure | SQLite WAL/FULL | Experimental Native |
| --- | ---: | ---: |
| Sessions that completed the window and durably ended | 4/4 | 3/4 |
| Reported completed speech turns | 170 | 129 from completed sessions |
| Readiness median and maximum of completed sessions | 249 / 278 ms | 342 / 368 ms |
| Detected speech end to delivered PCM p50/p95/p99 | 256 / 493 / 894 ms | 257 / 604 / 709 ms |
| Longest detected-end to delivered PCM | 1,116 ms | 822 ms |
| Background document operations completed | 1,227/1,227 | 1,230/1,230 |
| Background document write p95 | 11.38 ms | 12.11 ms |
| Aggregate sampled peak RSS | 816.53 MiB | 808.16 MiB |

The Native client reported a protocol error in the fourth offered session
near its sixth recognized turn. The legacy output error message covered
both a full queue and a closed writer. The partial session has server traces
and is excluded from the completed-turn percentiles. Its missing completion
still fails four-session acceptance. The follow-up diagnostic distinguishes
the two refusal paths with the existing bounds and error code. That code
change has separate verification.

The slowest Native turn in this screen spent 684.57 ms from LLM request to
first token and 136.79 ms from response creation to server PCM. The slowest
SQLite turn spent 334.33 ms and 777.69 ms in those intervals. These measured
tails include provider and local scheduling time. They do not establish the
cause of the archived 606 ms Native sample or the current writer failure.
STT stage time includes input collection. First synthesized sentence timing
continues after its first PCM. No acoustic-latency measurement was made.
[Joined stage timings](stage-attribution.json) · [Native raw output](native/) ·
[SQLite raw output](sqlite/) · [Host observations](host-before.log)

Run the existing short reconnect, fencing and spoken-memory fixtures
separately for those contracts. Repeat the five-minute candidate after
isolating the output backpressure path. Mixed index, graph, durable
workflow, reactive and expiry traffic, dedicated inference qualification and
device playback remain open.

A short final regression passed two real turns and durable session
termination on each frozen Iteration 10 backend with the final Voice Duplex
executable. [SQLite result](../voice-final-sanity/sqlite/summary.json) ·
[Native result](../voice-final-sanity/native/summary.json)

```sh
bash scripts/phase16/run_voice_iteration10.sh NEW_EVIDENCE FROZEN_VOICE FROZEN_DUAL FROZEN_NATIVE 300
python3 scripts/phase16/summarize_voice_iteration10.py NEW_EVIDENCE/native NEW_EVIDENCE/sqlite
```
