# Experimental agent task inbox

RelayDB stores task progress messages and tool outcomes in the existing
partition-local job store. Build with `agent-inbox` for the Rust API or local
CLI. Network execution also requires `remote-durable-workflows`. The capability
appears in `relaydb jobs-capabilities` and authenticated
`GET /v1/agent/capabilities`. Both SQLite and Native use the same inbox
contract. The feature is disabled by default.

## Send and receive

An active task owner and its currently offered handoff recipient can send to
each other. Both must be registered agents in the same tenant and partition.
Senders need a current write grant to the task collection. Receivers need a
current read grant for that collection. An inbox message confers no grant to
the checkpoint, workflow, referenced documents or external tool execution.
Previously delivered messages remain individually scoped after a handoff.

Call `Tenant::durable_job` with `JobRequest::AgentInbox`. The local CLI
accepts the same request from stdin in `relaydb jobs <collection>` and
authenticates using `RELAYDB_API_KEY`. For HTTP, pass the request in the
`request` field of a `durable_workflow` command.

```json
{
  "op": "agent_inbox",
  "request": {
    "op": "send",
    "task_id": "<task ID>",
    "recipient_agent_id": "<offered agent ID>",
    "idempotency_key": "verify-step-1",
    "expires_at_ms": 0,
    "payload": {"tool": "verify", "outcome": "completed"}
  }
}
```

Supply an absolute expiry between the current time and seven days from now.
The example uses zero as a placeholder. Persist the exact request, including
its expiry, before retrying a send whose acknowledgement was lost. The same
sender/task/key and identical request returns the retained message and current
state. Changing its recipient, payload or expiry during the receipt lifetime
conflicts. Once the deadline passes and a sweep removes the receipt, a new
message can use the key with a new expiry and receives a distinct message ID.

`list` takes `task_id`, `limit` and an optional `after` cursor. Only the
authenticated recipient sees its messages. Results are ordered by the task's
committed inbox sequence, using a single read snapshot per page. The returned
`next_after` is the last examined cursor if another page may contain
results. Continue when a page is empty and still returns a cursor. Retain the
last delivered message's `cursor` when polling for new entries. Re-reading
can redeliver messages. Use the stable message ID to deduplicate application
effects.

`watch` takes the same task, cursor and limit as `list`. It returns a
`notification` with the current delivery rows, a storage revision per row
and `unread_in_page`. Eight wait slots are reserved independently of job
execution. A watch waits up to 750 ms, then verifies durable state again.
The existing shard change channel is a wake hint. The reply is always built
from the authenticated recipient's task range. Restart and dropped wakes
are handled by polling again with the last applied cursor. No message body
or recipient identifier enters ordinary event replay.

`acknowledge_fenced` takes a message ID and its observed storage revision.
A changed revision returns `VERSION_CONFLICT`. After an uncertain reply,
inspect the durable state before deciding whether another acknowledgement
is needed. The original acknowledge operation retains its idempotent
behavior.

The recipient can `acknowledge` a pending message by ID using a writer grant.
The sender can `cancel` a pending message by ID. The first committed
transition wins. Repeating it returns the same state, while the competing
transition conflicts for the authorized actor. Acknowledged messages remain
visible with their state until expiry. Cancelled and expired messages are
filtered out of list results. Applications execute their own payload handlers
and reconcile external effects by message ID.

## Consistency and retention

The write checks the task checkpoint's storage version inside the same shard
transaction as the message, receipt, sequence, quota and expiry updates. A
concurrent ownership change requires rechecking eligibility. Recipient
identity lookup uses the independent catalog. A recipient credential must
still pass current authorization on every read or write. Rotating a credential
preserves the registered agent identity. A revoked credential cannot access
the inbox.

Payloads are limited to 2 KiB and pages to 16 processed rows with one
lookahead. Each partition and collection can retain 512 messages. The scope's existing
task-checkpoint limit bounds the number of sequence records. Expired
messages disappear from reads immediately. An unscoped tenant writer can run
`sweep_expired` with `limit` from 1 to 7 on a collection to reclaim expired
entries and receipts. Each sweep is atomic and processes the oldest eligible
rows. Repeat after interruption or when more cleanup is needed. The sweep
returns only a count. An existing workflow runtime scope with an unscoped
writer can opt into `sweep_expired_inbox`. A periodic tick may reclaim one
batch of seven when the sampled foreground write reservations are clear.
Retention behind independent consumer cursors remains open. Existing tenant purge removes the live
inbox records. Immutable backups retain their original contents under the
operator's configured policy. Live cleanup does not guarantee physical media
erasure.

Private inbox records do not enter the ordinary document event stream.
Delivery uses bounded polling through the existing authenticated command.
The message commit is shard-local.

## Retention dependencies across the runtime

| Records | Current cleanup and dependency |
| --- | --- |
| Terminal workflows and jobs | The opt-in `retain_terminal_ms` policy can retire one terminal workflow's job payloads and one standalone job per tick. It clears task payloads, results and failure details while retaining job and workflow identities, state and retry fingerprints. The retained-identity quota still applies. Active dependencies and leases remain intact. [Terminal retirement](../crates/relay-core/src/durable_jobs/workflow_runtime.rs) |
| Claims and transaction receipts | Single and batch job claims retain their receipts so an old claim key cannot acquire a different job. Document transaction receipts retain the fingerprint and acknowledgement needed to resolve an unknown outcome. Their current lifecycle ends with live tenant purge. A narrower reclamation policy needs a defined retry window or a durable key-reuse fence. [Job replay](DURABLE_JOBS.md) · [Mutation receipts](TRANSACTIONS.md) |
| Voice sessions and tool outcomes | End or expiry closes the current voice fence. Terminal cleanup deletes its snapshot and retains the finalized turns and playback evidence. Tool call records retain the external ID, original claim and outcome for idempotent finish and reconnect reconciliation. Session expiry and transcript export cleanup leave those records intact. [Voice lifecycle](WORKFLOW_EVENT_TRIGGERS.md#database-voice-lifecycle) · [Tool recovery](VOICE.md#tools-snapshots-and-recovery) |
| Transcripts and reviewed memory | Voice Duplex's retention sweep deletes expired transcript and post-call artifact documents in bounded batches, paging the collections to completion. Its file export cleanup is separate. Reviewed memory revalidates the versioned transcript and artifact and the terminal session's continuing consent on later reads. Memory forget and expiry also remove live payloads, history or postings as prescribed by their lifecycle. [Reviewed evidence](memory/PRIVACY.md#reviewed-transcript-publication) · [Memory lifecycle](memory/LIFECYCLE.md) |
| Agent checkpoints and inbox | Checkpoints retain terminal state, workflow links and tool references under the task quota. Inbox sweeps reclaim expired message payloads and their receipts. They retain the task's sequence frontier and leave linked checkpoint, tool and workflow records untouched. [Checkpoint contract](AGENT_TASK_CHECKPOINTS.md) |
| Outbox and replay | Both engines default to 4,096 retained events per partition. The explicit retention setter applies to SQLite. Advancing the event floor can invalidate signed cursors and trigger checkpoints. A consumer behind the floor needs `RESYNC_REQUIRED` recovery even when a job, receipt or underlying session still exists. [SQLite event floor](../crates/relay-core/src/events.rs) · [Native event floor](../crates/relay-core/src/native_adapter.rs) · [Trigger recovery](WORKFLOW_EVENT_TRIGGERS.md) |
| Backup and purge | Verified archives preserve the catalog and shard contents at their captured snapshot. A resumable tenant purge revokes access and removes live records, receipts, replay history and derived data. Each catalog drops tenant-scoped audit rows and records purge completion without the tenant identifier. Earlier archives can still contain the tenant's pre-purge state and follow separate operator retention. Restores rebuild derived retrieval structures from authoritative records. [Archive and restore](../crates/relay-core/src/backup.rs) · [Purge contract](memory/PRIVACY.md) · [Derived index recovery](vector/CONSISTENCY.md) |

First-time reviewed-memory approval needs the completed candidate job's
payload and artifact result, including its digest, inside the publication
transaction. Generic terminal retirement clears those fields. For projects
with pending human review, keep retirement disabled or extend its minimum
age past the approval window. Already-published memory depends on the
retained session, transcript and artifact revisions and their consent
policy. Retrying the original committed mutation can recover its
acknowledgement from the memory receipt. [Approval fence](../crates/relay-core/src/persistent_memory/reviewed_transcript.rs) · [Memory receipts](../crates/relay-core/src/persistent_memory/store.rs)

Automatic reclamation of terminal workflow and task identities, voice tool
receipts, and archive copies remains open. So does an end-to-end bound on
Voice Duplex's paged transcript sweep when the retained corpus grows.

## Reproduce the contract checks

```sh
cargo test --locked -p relay-core -p relay-server -p relay-cli \
  --features relay-cli/agent-inbox,relay-cli/remote-durable-workflows,relay-cli/native-shared-wal \
  --test agent_inbox --test durable_jobs
```

The core fixture exchanges progress and deterministic tool outcomes, races
acknowledgement and cancellation, and exercises restart, backup restore,
tenant purge, expiry, and credential revocation. The HTTP and CLI tests
exercise feature discovery and prohibited credentials.
