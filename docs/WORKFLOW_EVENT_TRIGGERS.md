# Experimental workflow event triggers

The `workflow-event-triggers` feature adds authenticated registration and inspection under the existing `workflow_runtime` scheduler. SQLite WAL/FULL remains the production default. Native remains experimental.

Each trigger belongs to one tenant, partition and collection. Registration takes a snapshot of the retained change feed's head and starts after that cursor. Registration with the same key and unchanged definition returns the current trigger. Reusing the key for a different definition returns `IDEMPOTENCY_CONFLICT`. Readers with the collection grant can inspect. Configuration, registration and lifecycle changes require a writer for that collection.

| Event kind | Source | Optional selector |
| --- | --- | --- |
| `document_committed` | Committed insert, update, upsert or delete | `record_id` |
| `workflow_terminal` | System-observed workflow completed, failed or cancelled | `workflow_id` |
| `conversation_finalized` | Existing durable voice turn finalization in collection `voice` | `session_id` |

The voice source represents a finalized turn. Application session end and expiry do not currently have distinct trusted commit markers here. The first implementation accepts only built-in Verify steps in the same collection. Trigger-generated workflows emit no trigger-eligible mutations or observed status events, so trigger outputs cannot recursively create work. External handlers, webhooks and cross-collection actions are outside this capability.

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

## Bounds and recovery

Each collection retains up to 16 immutable trigger definitions. Each registration is limited to 16 KiB. The registration count has a separate durable record, so older job quota writers can keep their existing format. One configured workflow tick examines at most eight definition records, reads one page of up to eight events, and enqueues at most one action. A transaction with multiple selected events can produce one action per event over successive ticks. Dispatch uses the normal job quota and storage budgets. The action ID includes the trigger and source event IDs. The workflow, job rows, quota updates and source cursor have one same-shard commit. A cancelled connection or lost acknowledgement therefore leaves either the prior cursor or the committed action and cursor.

Admission and storage exhaustion apply durable backoff when the scheduler can write the retry record. Backoff begins at 250 ms and caps at eight seconds. Pending work stays on the retained change feed through recovery. The existing periodic worker reauthenticates its configured credential on each tick. Delays and application restarts do not extend outbox retention. If retention moves beyond the checkpoint, inspection shows the gap and no work is queued until explicit restart.

[Workflow runtime](DURABLE_WORKFLOWS.md) · [Trigger verification](benchmarks/phase16-iteration7-triggers/README.md)
