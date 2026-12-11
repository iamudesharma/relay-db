# Final Voice Duplex sustained screen

The pinned Voice Duplex release ran the existing real Zipformer, LFM and
Pocket cascade with four simultaneous sessions at four LLM sequences.
Native-only and SQLite WAL/FULL each used a separate five-minute loopback
screen. A separate authenticated tenant offered four document operations
per second, with one transaction per five offers. Both server and client
records use synthetic audio and an opaque trace tag.
[Inputs](inputs.sha256) · [Process status](status.txt)

First PCM is measured at the client from its receipt of the server-detected
speech endpoint. The server traces separately measure first LLM token, PCM
enqueue and the first PCM write. The first-sentence TTS duration includes
work beyond the first audio. The STT stage includes streaming input time.
The paired first-PCM enqueue and write trace isolates the writer interval.
Device scheduling and acoustic output remain separate measurements.

| Measure | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Sessions completed and durably ended | 4/4 | 4/4 |
| Completed real turns | 168 | 170 |
| Background operations completed / offered | 1,227 / 1,227 | 1,219 / 1,219 |
| Client first PCM p50 / p95 / p99 (ms) | 317 / 609 / 654 | 249 / 508 / 661 |
| First PCM enqueue-to-write p50 / p95 / p99 (ms) | 0.100 / 0.170 / 0.326 | 0.099 / 0.172 / 0.306 |
| First LLM token p50 / p95 / p99 (ms) | 242 / 382 / 558 | 208 / 402 / 510 |
| Queue pressure entries / clearances | 44 / 44 | 39 / 39 |
| Peak sampled aggregate RSS (MiB) | 966.91 | 1,212.28 |

The longest Native client turn took 665 ms. It spent 254 ms
through the first LLM token and another 410 ms from response creation
through PCM readiness, with 0.33 ms between the first PCM enqueue and
socket write. The second-longest spent 567 ms through the first LLM
token. This attributes the observed candidate tails ahead of the socket
writer. This local candidate passes the four-session completion gate.
The historical Native session failure remains unresolved, and the measured
client first-PCM p95 is above the 500 ms objective in both windows.
[Joined stage results](summarized.json) · [Native capture](native/summary.json) ·
[SQLite capture](sqlite/summary.json) · [Frozen reference](../voice-reference/native/summary.json)
