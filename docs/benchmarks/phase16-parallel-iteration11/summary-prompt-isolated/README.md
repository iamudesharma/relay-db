# Guarded summaries in actual voice prompts

SQLite WAL/FULL and SQLite-free Native each passed five independently provisioned scenario roots. Each engine executed eight actual local cascade turns using frozen all-feature Voice Duplex test executables, pinned Zipformer, LFM2.5 350M and Pocket 18M, and the final RelayDB release executable for its backend. Separate synthetic post-call workers generated the summary artifacts using the same local LFM. Fixture commands were paced at up to 60/s under the existing rate policy. [Process status](status.txt) · [Executable, model and fixture hashes](inputs.sha256) · [Source fingerprints](source-fingerprints.txt) · [Host before](host-before.txt) · [Host after](host-after.txt)

| Spoken probe | SQLite summary stage | Native summary stage | Verified LFM request |
| --- | ---: | ---: | --- |
| Before correction | 15.332 ms | 21.815 ms | Exact 97-revision artifact, 28 summary bytes, 1,661 request bytes |
| Source expiry | 6.586 ms | 10.556 ms | Summary omitted; 1,275 request bytes |
| After memory correction | 3.455 ms | 4.273 ms | Summary omitted; 1,275 request bytes |
| Before forgetting | 14.452 ms | 19.323 ms | Exact 97-revision artifact, 27 summary bytes, 1,659 request bytes |
| After forgetting | 3.498 ms | 4.272 ms | Summary omitted; 214 request bytes |
| After consent withdrawal | 2.932 ms | 3.350 ms | Summary omitted; 214 request bytes |
| After source revision edit | 3.266 ms | 10.723 ms | Summary omitted; 214 request bytes |
| After source deletion | 5.191 ms | 8.642 ms | Summary omitted; 214 request bytes |

Both successful attachments per backend matched the artifact ID, text SHA-256, model revision and source count. The application validated the exact 97 transcript IDs and revisions before attachment, and each accepted path logged a completed replay with disjoint source events. The absence checks count each actual streaming request even when the entire context envelope is absent. The measured stage covers application validation and assembly of the summary. Model inference, audio delivery, acoustic latency and generated-answer quality have their own qualification. [SQLite correction and expiry](sqlite/correction.jsonl) · [SQLite forgetting](sqlite/forget.jsonl) · [Native correction and expiry](native/correction.jsonl) · [Native forgetting](native/forget.jsonl)

These cases verify the opt-in summary path. The unpaced multi-history setup still has a separately reproduced rate-limit failure. The private-state, transcript-scan, replay and time caps can suppress an otherwise valid summary. Task checkpoints and tool outcomes still use their independent interfaces. [Earlier failed probes and contract](../summary-prompt/README.md)
