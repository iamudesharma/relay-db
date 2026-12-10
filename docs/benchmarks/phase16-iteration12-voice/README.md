# Iteration 12 local voice task context

## Actual speech and durable tool context

The measured fixture sent an archived synthetic 16 kHz speech clip through
the Voice Duplex websocket and the local Zipformer, LFM2.5 and Pocket TTS
path. The app automatically started a checkpoint with a registered tenant
owner when preparing the first local inference request. A separate peer
process with a collection-scoped writer credential consumed the inbox
request, evaluated the deterministic square operation and returned its
result through the durable inbox. The owner persisted the output and
recorded its document revision in a task checkpoint. The RelayDB server was
stopped and reopened with the same data root. The subsequent call used a
new Voice Duplex process. The prompt probe verified the transmitted request
independently of generated answers.

| Engine | Start revision | Resumed revision and result | After output changed | After task cancellation |
| --- | ---: | --- | --- | --- |
| SQLite WAL/FULL | 1 | 3, square of 19 = 361 | Task attached, stale outcome omitted | Task omitted |
| Native global WAL | 1 | 3, square of 19 = 361 | Task attached, stale outcome omitted | Task omitted |

Both engines completed all four actual speech calls. The task lookup in
the single restarted resume call measured 2.289 ms on SQLite and 3.112 ms
on Native. First application audio arrived in 125 ms and 137 ms
respectively, measured from input-audio stop. Response completion was 659
ms and 436 ms. The authenticated task adds a structured user-message
envelope with a pinned revision. The observed HTTP request sizes were
722 bytes for task start, 1,004 bytes for resume, 765 bytes after a changed
outcome and 214 bytes after task cancellation on both engines. These are
single-session functional observations. The actual audio outputs differed
in length, so the audio timings do not establish backend capacity or model
answer correctness. [SQLite capture](task-transcript-dir/sqlite.jsonl) ·
[Native capture](task-transcript-dir/native.jsonl) ·
[Build, model and fixture source hashes](task-transcript-dir/inputs.sha256) ·
[Exit accounting](task-transcript-dir/status.txt)

The first attempt lacked the disposable transcript directory required by
the benchmark fixture. Both providers started, but each application test
exited before inference. The successful rerun changed only that fixture
input. [First exit accounting](task-first/status.txt) ·
[First SQLite log](task-first/sqlite/task-start.log) ·
[First Native log](task-first/native/task-start.log)

The offline verification built the opted-in Voice Duplex unit and speech
binaries against the retained Sherpa ONNX runtime, after the first build
attempt could not resolve the upstream library host. The six focused tests
passed, covering task scope, stale or mismatched tool identities, transcript
proof identity and sequence bounds, source replay and the final private
memory dependency check.

## Summary transcript freshness invariant

At the cached cursor, the full path has observed all pinned transcript
revisions and established their shared expiry bound. A reusable cursor must
precede the new request's authority reads in the same shard, stream and
generation. Every transcript mutation within that stream emits an event.
If a bounded replay covers every sequence through the new checked cursor
and contains no mutation of the pinned source rows, the transcript
revisions remain valid through that cursor. An unresolved gap, domain
change or expired proof requires the full validation path. No cached
transcript text enters the application.

This implication depends on the enumerated replay interval being complete
and the mutation-to-event contract. It establishes only the transcript
portion of the proof. The app independently revalidates both sessions,
consent, the job's artifact binding and the two private-memory digests
before attachment. The expiry, scope and replay checks have focused tests.

## Cache-freshness results on actual voice

The same frozen speech binary ran three serial two-turn scenarios per
engine against a summary covering 97 exact transcript revisions. The
full-check control disabled reuse. The unchanged-history arm enabled reuse
on the second turn of the same application process. In the third arm, the
prompt proxy edited one source transcript after it observed the first
attachment and before the second voice request.

| Engine | Second turn with full validation | Second turn reusing transcript proof | Second turn after transcript edit |
| --- | ---: | ---: | --- |
| SQLite WAL/FULL | 12.904 ms | 6.817 ms (1.89×) | Summary omitted in 7.844 ms |
| Native global WAL | 16.903 ms | 10.547 ms (1.60×) | Summary omitted in 10.893 ms |

All twelve actual speech turns completed. The probe checked the exact
artifact, model revision, text digest and 97-source count on all ten
positive prompts. Both edited-source prompts omitted the summary. Times
measure the app's summary acquisition and verification stage in one
second-turn sample per listed condition and backend. Voice streaming,
inference and synthesis retain separate readiness and latency traces.
[SQLite raw evidence](summary-cache/sqlite-cache.jsonl) ·
[Native raw evidence](summary-cache/native-cache.jsonl) ·
[Frozen inputs](summary-cache/inputs.sha256) ·
[Exit accounting](summary-cache/status.txt)

## Full Voice Duplex verification

Voice Duplex package formatting, scoped formatting and strict all-feature
Clippy passed. The locked default suite passed 121 tests. The locked
all-feature suite passed 127 tests. The default and all-feature suites
retained 4 and 18 environment-dependent ignored tests respectively.
The actual local H and I voice probes ran separately with the pinned
models. The initial all-packages formatting command traversed local path
dependencies and reported one RelayDB server wrap. The Voice Duplex
package and scoped checks passed. [Package formatting](verification/app-fmt.status) ·
[Verification exits](verification/status.txt) ·
[All-feature suite](verification/all-features.log) ·
[Default suite](verification/default.log)

## Reproduce

Use a fresh evidence directory with a frozen dual-backend RelayDB CLI built
with the experimental unified context and remote workflow features, and a
frozen Voice Duplex speech test built with `relaydb-task-context`. The
fixture starts and stops its own loopback providers and databases. Run it
serially with competing benchmarks.

```sh
export SHERPA_ONNX_LIB_DIR=/path/to/retained/sherpa/lib
bash scripts/phase16/run_task_prompt_i12.sh /path/to/new-task-evidence \
  /path/to/frozen/relaydb /path/to/frozen/local-models /path/to/voice-duplex
```

Set `VOICE_FIXTURE=cache` and add the frozen Voice Duplex store-contract
executable as the fifth script argument to exercise two actual turns with
full summary validation, two with unchanged-history proof reuse, and a
transcript edit injected between the first and second LFM requests.
