# Voice session coordination

The embedded API and protocol v1 share this runtime. A session belongs to one
tenant and partition. A collection-limited credential must target `voice`.
Writers open sessions with a conversation ID and a 1-second to 1-hour TTL.
Expired sessions reject writes. Restart rotates the generation and retains
completed turns. If the current epoch was already finalized, restart moves
to the next epoch.

Operators can opt into a bounded automatic expiry sweep for selected tenant
partitions. Each terminal transition rechecks the stored fence and deadline
and emits the durable `voice_session_expired` event. [Expiry configuration](WORKFLOW_EVENT_TRIGGERS.md#optional-expiry-discovery)

A fence contains a session ID, generation and epoch. Carry it through ASR,
LLM and TTS work. The shard writer checks it in the same transaction as a
final turn. A repeated interruption request ID returns the same result
within a generation. A different epoch or changed acknowledgement under
that request ID is rejected.

A barge-in signals the in-memory coordinator before waiting for the shard
writer. A final turn that already acquired its commit permit can finish.
Uncommitted work that has lost the permit rolls back. If a durable
interruption is rejected under overload, retry its original request ID.

## Ownership, adapters and media

The [controlled Native beta](VOICE_NATIVE_BETA.md) provides a local, pinned
Voice Duplex and RelayDB profile with authenticated readiness, disposable
smoke verification, and verified Native archive restore. The integration
uses the existing media and persistence boundaries.

Open the session and call the `acquire` voice action to claim an exclusive
5–60 second provider lease, capped by the session expiry. The action returns
the new fence and secret lease token. Renew with that token and the current
fence. Release invalidates the current provider and frame stream. A new
owner receives a fresh token and epoch. Expired or replaced owners cannot
finalize turns or publish media. An authorized writer can interrupt without
the provider lease so a user control does not depend on a blocked provider.

An embedded adapter obtains `Tenant::provider_cancellation` and uses its
`run` method to race an external provider future against cancellation.
Refresh that handle when renewing its lease. Provider calls and transport
aborts happen in application code outside database transactions. The
WebSocket `voice_watch` command sends one cancellation notice per watch.

The provider-neutral frame bridge accepts `transcript`, `token` and
`audio` frames with an active lease, fence and increasing sequence. The
Rust SDK's `VoiceFrameGate` accepts frames for the current fence and rejects
duplicates, older frames and canceled fences before playback. Follow the
server-issued replacement fence after a transition. Each media frame has an
8 KiB payload limit. A live fence buffers up to 16 frames and the process
shares an 8 MiB admission budget for buffered frames. A slow subscriber
gets `VOICE_FRAME_GAP` and must restart its live watch. RelayDB does not
replay temporary audio. WebRTC and provider-specific connectors are later
phases.

## Playback and context

Send `voice_finalize` with the transcript, original generated text and a
provider-supplied alignment before delivering aligned speech. Alignment
maps strictly increasing playback offsets in milliseconds to UTF-8 byte
boundaries in the original text. The last point must cover the full text.
An aligned turn allows up to 32 KiB of text and 4,096 points. RelayDB
retains original output while deriving heard text from fully played points.

Finalization also appends one durable change event in the turn transaction.
Subscribe to collection `voice` and read events with operation `finalize_turn`.
The record ID identifies the session. The topic contains
`<generation>/<turn_epoch>`, which identifies the stored turn together with
that session ID. Repeating the same finalization returns its original outcome.

Report confirmed playback with `playback_ack`. It advances monotonically.
Send `voice_interrupt_playback` to seal the final confirmed position and
advance the turn in one transaction. Once the epoch changes, a late
acknowledgement is rejected. Accuracy depends on the application supplying
actual playback acknowledgements and valid provider alignments. Legacy
unaligned turns have no heard-text evidence and retain their previous full
text representation.

`context` returns the current fence, a partition context revision, recent
conversation turns, and optional memory matches from one read snapshot.
For aligned turns it uses heard text in place of unplayed generated text.
The caller supplies query embeddings and inserts conversation memories with
`memory_put`. RelayDB ranks up to 128 memories per conversation by exact
cosine similarity for matching dimensions, with up to 256 components.
The requested budget counts UTF-8 text bytes as an approximation for model
input size. The response reports included bytes and truncation. It includes
up to 32 turns and eight memory matches. Provider inference and embedding
generation remain outside the database.

### Generated conversation summaries in Voice Duplex

An opted-in local cascade can attach one previously generated summary by
passing its artifact ID in session metadata as `relaydb_summary_checkpoint`.
Set `VOICE_DUPLEX_RELAYDB_SUMMARY_PROMPT=1` and enable the existing post-call
summary checkpoint workflow. Both the origin and receiving session must
authorize recording, and the artifact belongs to the same tenant and
principal. The app sends it in the separate `unverified_generated_summary`
prompt field alongside current authoritative memories and confirmed turns.

A read has a 45 ms budget and can attach up to 1,024 bytes. The adapter
checks the exact completed artifact, transcript revisions and source expiry.
Matching private memory digests bracket the validated partition event
watermark. A changed head allows replay of up to 16 contiguous events.
Missing history, a relevant committed change, a changed memory digest or
an exhausted budget suppresses the summary. Live memory and confirmed turn
retrieval keep their independent bounds. Task checkpoints and tool outcomes
use their existing scoped APIs. [Actual prompt traces](benchmarks/phase16-parallel-iteration11/summary-prompt-isolated/)

## Tools, snapshots and recovery

A writer claims a tool call with `tool_begin` before invoking the provider.
The first claim returns a secret finish token and a stable external ID.
Retries with the same call ID, tool and arguments return pending or
completed status without issuing a second claim. Different arguments under
the same ID are rejected. Use the external ID as the provider idempotency
key when available. Store the outcome with `tool_finish` and the original
claim token. It can record a result after interruption without reviving the
old turn. If the claim response was lost, check the provider using the
external ID. The current leased owner can record that observed result via
`tool_reconcile`. RelayDB serializes its claim and outcome records.
Exactly-once external execution requires provider support or reconciliation.

Optional 16 KiB session snapshots are versioned and allow compare-and-swap.
They and tool-call records survive restart. Worker ownership never survives
restart. Metadata and results remain scoped to the original tenant,
partition and session.
