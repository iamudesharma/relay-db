# Iteration 13 Voice Duplex

These are local single-machine application checks using recorded PCM, real Zipformer streaming STT, LFM2.5-350M and Pocket TTS. Voice Duplex receives and emits audio over WebSocket. RelayDB serves authoritative state and context over loopback. Each timed foreground case is one turn. First audio is the first nonempty WebSocket audio frame and does not measure acoustic playback. Prompt attachment checks inspect the application context and its revisions. Generated answer quality was not scored.

## Frozen Iteration 12 packages

The [initial attempt](application-baseline/) stopped before either database arm because macOS Bash 3 treated an empty optional array as unbound under `set -u`. The [retry](application-baseline-retry/) used fixed argument expansion. Its [wrapper log](application-baseline-retry-wrapper.log) records a file-read syntax error after both arm statuses were written while the runner was being edited. Use the per-arm test logs and status records for the retry. The aggregate outer status is unreliable for that run.

In the retry, both backends attached memory in two quiet turns and one turn with 4 background offers per second. The paced mix exercised transaction, get, graph neighbors, structured memory recall, exact vector search, index publication and index verification. Every validation checked the expected seed state and both index operations required a ready index with matching indexed and source watermarks.

| Package | Background offers | Successful | Refused | Successful HTTP range | WebSocket first audio | WebSocket response done | App memory lookup | App LLM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite production configuration | 13 | 13 | 0 | 0.729–3.676 ms | 152 ms | 407 ms | 1.074 ms | 115.291 ms |
| Native WAL experimental configuration | 12 | 12 | 0 | 0.795–18.427 ms | 155 ms | 254 ms | 1.540 ms | 123.170 ms |

The successful HTTP range is isolated background request/response time, including loopback transport. The app memory lookup is an instrumented foreground stage and does not isolate database service time. App STT measured 1,926.642/1,920.358 ms on SQLite/Native. App TTS request durations summed to 256.449/105.052 ms, with potentially overlapping activity. The small cells use observed values and ranges. They provide no useful tail percentiles or backend ranking.

The Native run finished the complete application fixture. The actual barge probe observed a new response generation and correctly refused 1 of 2 and 3 of 4 real model-session admission attempts. The later actual turn omitted the forgotten preference, and all eight persisted transcript records were final. The worker performed three durable jobs, completed none on replay, emitted ordered workflow status, and produced two unverified artifacts with zero grounded proposals. The recorded signed reconnect and session-expiry boundary checks used mock transport and the store contract respectively. The incorrect tenant/partition and revoked credential checks used separate throwaway credentials.

The SQLite run reached the actual barge probe and timed out waiting for the audio-clear response when the same short retrieval WAV was sent as the interrupt. Its earlier store, durable timings, memory correction/forgetting, credential boundaries, mock barge and actual quiet/background attachment checks passed. The timed-out arm did not reach the actual forgetting or post-call worker checks. A separate SQLite control used the original longer Zipformer WAV for the barge probe and the identical frozen Iteration 12 executables. It observed the new generation, rejected the same extra real-model admissions as Native, omitted the forgotten preference from subsequent speech, and completed three workflow jobs with zero replay completions. The short-stimulus timeout remains in the raw capture. [SQLite barge control](application-sqlite-barge-control/)

The Iteration 12 [task, tool and inbox speech runs](../phase16-iteration12-voice/task-transcript-dir/) and [summary freshness evidence](../phase16-iteration12-voice/) remain the historical measurements. Earlier unexplained output and context-store failures remain open.

## Actual speech with the durable checkpoint

The final frozen packages passed six actual speech turns each. A registered peer received the durable inbox request and computed `19 × 19`. The registered task owner requested an allowed `verify` operation. A separate provisioning credential approved it. The resulting ledger revision was bound to the active task revision and saved with a private memory reference. An unlisted operation was refused. After RelayDB reopened, the service denied the previously valid but revoked credential. The still-authorized owner resumed with task revision 3, ledger revision 4 carrying `361`, and private memory revision 1. The receipt and exact references were observed inside the request sent to the local model. [Frozen inputs and raw retry](context-checkpoint-retry/) · [Independently parsed speech observations](context-checkpoint-retry/verified-speech.jsonl)

| Package | Serialized model request | App task lookup and validation | App LLM | WebSocket first audio | WebSocket response done |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite | 2,181 bytes | 3.205 ms | 177.701 ms | 225 ms | 624 ms |
| Native | 2,181 bytes | 5.094 ms | 166.526 ms | 210 ms | 669 ms |

Both packages omitted the task checkpoint from actual prompts after a different agent attempted to use it, and after separate memory correction, memory forgetting and task cancellation. Audio continued through the application path in every case. Other current-turn context may still be present. The first attempt on both packages attached the positive checkpoint and denied the revoked credential. It stopped at the different-agent check because the fixture initially omitted `RESYNC_REQUIRED` from its expected denial responses. The retry checks this refusal independently and verifies absence from the actual prompt. [First attempt](context-checkpoint/)

## Bounded background progress with the final packages

Each configuration ran two quiet turns and one overlapping turn using the same recorded WAV, frozen Voice Duplex binary and warmed model processes. SQLite ran off then on. Native ran on then off. The seven-operation loop offered 4 requests/s per overlapping turn. All 51 requests succeeded, every operation class ran in each configuration, and each actual turn attached its current memory. [Raw request and speech observations](pressure-pair/)

| Package | Background progress | Offers | Successful HTTP range | App memory lookup | App LLM | WebSocket first audio | WebSocket response done |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | Off | 13 | 0.842–4.010 ms | 1.223 ms | 97.877 ms | 121 ms | 447 ms |
| SQLite | On | 12 | 0.800–2.488 ms | 1.186 ms | 93.329 ms | 116 ms | 317 ms |
| Native | Off | 14 | 0.750–7.600 ms | 1.599 ms | 102.618 ms | 127 ms | 740 ms |
| Native | On | 12 | 0.701–7.123 ms | 1.867 ms | 101.816 ms | 133 ms | 263 ms |

The background request range is a separate HTTP measurement. The first WebSocket audio observations differed by 5 ms on SQLite and 6 ms on Native. The four short cells do not establish an effect on saturated fairness, latency tails or generated speech quality.

## Summary freshness with the final packages

Both packages sent the same unverified summary identity, model revision, text digest and 97-source dependency count in five actual model requests each. Each engine ran a two-turn full revalidation, a two-turn cached case that reused the unchanged summary on the second turn, and a two-turn edit case that omitted the stale summary on the second turn. The playback transport returned audio on every turn. On the matched second turns, the app summary stage changed from 11.855 to 5.389 ms on SQLite and 18.345 to 10.867 ms on Native. These are individual app-stage observations, including the database checks. The after-edit omissions took 6.724 and 13.513 ms respectively. [Raw prompt and stage traces](summary-cache/)

## Voice Duplex verification

The final staged source passed formatting, strict all-target all-feature Clippy, and both locked test suites. The default result was 121 passed and 4 opt-in ignored. The all-feature result was 128 passed and 18 opt-in ignored. The initial sandboxed run denied six mock transport listener binds. The managed loopback rerun passed those fixtures. The initial Clippy run found a Boolean simplification, which was applied before both final gates. The checkout copy verified each intended file against its preserved original to protect existing local edits. [Validation logs](application-verification/)
