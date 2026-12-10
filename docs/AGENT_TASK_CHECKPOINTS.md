# Experimental agent task checkpoints

RelayDB persists explicit application progress and bounded tool outcome references
in the existing partition-local job store. Enable the `agent-task-checkpoints`
build feature for the Rust API and local CLI. Network use also requires
`remote-durable-workflows`. The corresponding capabilities appear in
`relaydb jobs-capabilities` and authenticated `/v1/agent/capabilities`.

The Rust entry point is `Tenant::durable_job` with
`JobRequest::TaskCheckpoint`. The CLI takes the same JSON from stdin using
`relaydb jobs <collection>` and authenticates with `RELAYDB_API_KEY`. Wrap
the same request in the `request` field of an authenticated
`durable_workflow` command for HTTP. Keep credentials and private model
reasoning out of application state.

```json
{
  "op": "task_checkpoint",
  "request": {
    "op": "start",
    "idempotency_key": "review-build-123",
    "context": {"step": "collect-validation-results"}
  }
}
```

The response includes a stable task ID and logical version. An optional
`workflow_id` on start must identify an existing workflow within the same
tenant, partition and collection. The link is informational and immutable.
Task cancellation fences further task progress. Linked workflow transitions and
external work retain their own lifecycle, authorization and idempotency.

Use `inspect` with the ID to recover the latest committed state. Use a
`transition` with the ID, `expected_version`, `operation_key` and a typed
`action` to advance it. Save replaces the bounded context and appends new tool
references. Each tool reference names a project-local application outcome and
a status. Its first committed reference is retained. An identical reference
can be reused. A changed reference under the same key returns
`IDEMPOTENCY_CONFLICT`. Tool references confer no access to the referenced
documents and do not execute external work.

Compare-and-swap guards every state transition. Retrying an identical
start returns the current checkpoint while the original agent still owns it.
Retried latest transitions replay the committed result under the same identity.
If another committed transition superseded it, the stale version fails. Read
the current checkpoint to resolve the outcome before attempting new work.

An owner with a registered agent identity can offer the task to a different
registered agent. The recipient needs the task ID and offer version, plus a
current write grant to its collection in the same partition. The recipient
cannot inspect the pending checkpoint. An accepted offer atomically changes
ownership, preserves the committed application state and fences the previous
owner. An offer cannot extend credentials or grant collection access. Registered
ownership survives credential rotation. Unregistered ownership follows the
credential's existing private identity.

Each collection retains up to 1,024 task identities in a partition. Each
checkpoint stores at most 2 KiB of encoded context and eight tool references.
Requests and stored checkpoints have an 8 KiB encoded limit and use existing
job admission and document write budgets. Completed and cancelled tasks retain their checkpoints
and count toward the limit. The pilot has no task compaction policy. The
existing tenant purge removes these internal rows, and immutable backups
remain subject to operator retention.

Run the following command to exercise the functional lifecycle on both local engines.

```sh
cargo test --locked -p relay-core --features agent-task-checkpoints,native-shared-wal --test agent_task_checkpoints
```
