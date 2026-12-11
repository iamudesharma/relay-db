# Experimental workflow event triggers

The `workflow-event-triggers` feature adds authenticated registration and inspection under the existing `workflow_runtime` scheduler. SQLite WAL/FULL remains the production default. Native remains experimental.

Each trigger belongs to one tenant, partition and collection. Registration takes a snapshot of the retained change feed's head and starts after that cursor. Registration with the same key and unchanged definition returns the current trigger. Reusing the key for a different definition returns `IDEMPOTENCY_CONFLICT`. Readers with the collection grant can inspect. Configuration, registration and lifecycle changes require a writer for that collection.

| Event kind | Source | Optional selector |
| --- | --- | --- |
| `document_committed` | Committed insert, update, upsert or delete | `record_id` |
| `workflow_terminal` | System-observed workflow completed, failed or cancelled | `workflow_id` |
| `conversation_finalized` | Durable voice turn finalization in collection `voice` | `session_id` |
| `session_ended` | Explicit termination of a current database voice fence | `session_id` |
| `session_expired` | A fenced terminal commit after the database voice session passed its TTL | `session_id` |
| `session_cleanup` | Explicit removal of a terminal session's volatile snapshot | `session_id` |

The conversation-finalized source represents a finalized turn. This implementation accepts only built-in Verify steps in the same collection. Trigger-generated workflows emit no trigger-eligible mutations or observed status events, so trigger outputs cannot recursively create work. External handlers, webhooks and cross-collection actions are outside this capability.

## Enable and register

Build with `cargo build --locked -p relay-cli --features workflow-event-triggers`. Add `remote-durable-workflows` if the application also needs network inspection of the resulting workflow. Configure the existing scheduler with a current writer credential ID. Omit `event_triggers` to leave dispatch disabled in that scope.

```json
{
  "workflow_runtime": [{
    "credential_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "collection": "notes",
    "options": {
      "worker_id": "notes-runtime",
      "event_triggers": true
    }
  }]
}
```

An authorized `POST /v1/command` or reliable WebSocket accepts this registration. The embedded entry point is `Tenant::workflow_trigger`. Feature discovery is available as `workflow_event_triggers` in agent capabilities.

```json
{
  "version": 1,
  "request_id": "register-review",
  "command": {
    "op": "workflow_trigger",
    "collection": "notes",
    "request": {
      "op": "register",
      "spec": {
        "idempotency_key": "review-approved-record",
        "event": { "kind": "document_committed", "record_id": "approved" },
        "steps": [{
          "key": "verify",
          "task": { "kind": "verify", "payload": { "purpose": "review" } }
        }]
      }
    }
  }
}
```

An `inspect` request takes the returned trigger `id` and returns its cursor, state, last event and last workflow IDs, and any retry deadline. A `control` request takes `id` and `control`. Controls are `pause`, `resume` and `restart_at_head`. Pausing retains the cursor. An expired cursor enters `resync_required`; operators must explicitly use `restart_at_head` to discard the unread gap.

## Database voice lifecycle

Clients can discover `voice_lifecycle_events` through the existing authenticated capability endpoint. A writer for the `voice` collection can send this command over the existing command transport with the current session fence.

```json
{
  "op": "voice_manage",
  "request": {
    "action": "session_lifecycle",
    "transition": "end",
    "fence": {
      "session_id": "call",
      "generation": "0123456789abcdef0123456789abcdef",
      "turn_epoch": 0
    }
  }
}
```

The available transitions are `end`, `expire` and `cleanup`. End requires a current unexpired fence. Expiry requires the server clock to have reached that fence's TTL. Cleanup requires an already-terminal fence and removes its saved snapshot while retaining finalized turns, playback evidence and durable outbox retention. The scope and fence are validated in the same transaction as the state change. The durable outbox operations are `voice_session_ended`, `voice_session_expired` and `voice_session_cleaned`. A document can supply topic labels, but the document mutation's operation remains its actual insert, update, upsert or delete.

A successful transition returns `{"kind":"lifecycle","data":{"changed":true}}`. An exact replay before the session ID is reopened returns `changed:false`, with no new event. A replacement session has a new generation and rejects calls carrying the previous fence. The runtime wakes retained replay consumers on a committed change. Native stores these event kinds in the existing JSON envelope, including when compact events are enabled.

### Optional expiry discovery

On a `workflow-event-triggers` build, a local operator can schedule expiry for explicitly configured tenant partitions. Configure the ID of an existing writer authorized for `voice`. The scheduler authenticates that ID on every visit. Credential expiry and revocation apply to maintenance just as they do to interactive operations.

```json
{
  "voice_session_expiry": [{
    "credential_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "reconnect_grace_seconds": 30
  }]
}
```

The existing maintenance timer visits one configured scope every 30 seconds. The combined persistent-memory and voice schedule allows at most 32 scopes. A voice visit uses a two-second request deadline, examines up to 16 session keys through the existing scoped primary index, and attempts at most four terminal transitions through the bulk writer queue. When a pass reaches the end, the next visit starts at the beginning. Restart also starts from the beginning. Terminal receipts and their outbox events are durable; rediscovery after interrupted or ambiguous work skips sessions already transitioned. The timer does not guarantee a specific dispatch deadline after TTL, particularly for partitions with many retained session keys. The embedded operation is `Tenant::expire_voice_sessions_page`. Studio's existing operator metrics expose aggregate sweep counts without session or credential IDs.

The grace defaults to 30 seconds and accepts 0–3,600 seconds. It delays the automatic terminal commit without extending provider ownership or the session TTL. The same shard write checks the scanned generation and epoch, current TTL, grace, and provider-lease expiry immediately before committing. If a reconnect or replacement changes the fence first, expiry skips that candidate. A replacement may supersede an already timed-out generation before a sweep records an event for it. Existing explicit expiry still accepts a known fence after its TTL.

Automatic expiry clears expired ownership and emits the same reserved event as explicit expiry. It preserves finalized turns, snapshots and evidence. Voice Duplex application sessions manage their own terminal records and enqueue any consent-aware post-call workflow in their finalization transaction. Lifecycle triggers accept only Verify actions, so this sweep cannot create that application workflow twice.

## Bounds and recovery

Each collection retains up to 16 immutable trigger definitions. Each registration is limited to 16 KiB. The registration count has a separate durable record, so older job quota writers can keep their existing format. One configured workflow tick examines at most eight definition records, reads one page of up to eight events, and enqueues at most one action. A transaction with multiple selected events can produce one action per event over successive ticks. Dispatch uses the normal job quota and storage budgets. The action ID includes the trigger and source event IDs. The workflow, job rows, quota updates and source cursor have one same-shard commit. A cancelled connection or lost acknowledgement therefore leaves either the prior cursor or the committed action and cursor.

Admission and storage exhaustion apply durable backoff when the scheduler can write the retry record. Backoff begins at 250 ms and caps at eight seconds. Pending work stays on the retained change feed through recovery. The existing periodic worker reauthenticates its configured credential on each tick. Delays and application restarts do not extend outbox retention. If retention moves beyond the checkpoint, inspection shows the gap and no work is queued until explicit restart.

[Workflow runtime](DURABLE_WORKFLOWS.md) · [Trigger verification](benchmarks/phase16-iteration7-triggers/README.md)
