# Experimental durable workflows

Build RelayDB with `durable-workflows`, which enables the existing `durable-jobs` feature. The default build reports both capabilities disabled. A jobs-only build reports workflows disabled and returns `UNSUPPORTED_CAPABILITY` for workflow requests through the local CLI. The embedded operation uses the existing `Tenant::durable_job` method and `JobRequest` types with an authenticated partition credential. The CLI uses `relaydb jobs COLLECTION`, with the request on standard input and the credential in `RELAYDB_API_KEY`. Run embedded operations in the database-owning process when another process holds its local lock. The first milestone exposes local CLI and embedded Rust operations.

Each workflow has a stable ID, a definition version and an immutable dependency plan. A definition contains one to eight uniquely named steps, with at most four direct dependencies per step. Steps support the existing registered job types, scheduling, priority and retry bounds. Definition order and payloads participate in the enqueue fingerprint. Plans validate dependency references, reject duplicate dependencies and cycles, and store steps in topological order. The existing 40 KiB request, per-job limits and per-collection job quotas apply. Blocked steps count against active queue capacity and are absent from the due index. Creation uses at most 19 document mutations including the optional attachment. Advancement and cancellation use at most 18, within the existing 32-mutation transaction limit.

| Request | Authorization | Result |
| --- | --- | --- |
| `workflow_enqueue` | Writer on the authenticated partition and collection | Atomically persists the plan, its jobs, root due pointers and quota. The same idempotency key and definition return current status. A different definition under that key returns `IDEMPOTENCY_CONFLICT`. |
| `workflow_inspect` | Reader or writer on that scope | Returns workflow metadata and authoritative per-step state from one document snapshot. |
| `workflow_advance` | Writer on that scope | Reconciles dependencies and persisted status. The transaction activates newly ready steps, cancels blocked descendants of failed or cancelled steps, and persists progress. Repeating it is safe after a lost response. |
| `workflow_cancel` | Writer on that scope | Atomically cancels active steps and fences their leases. Already finished steps retain their status. Repeating cancellation returns current status. |

The reply has `kind` equal to `workflow`. Each step identifies its job, direct dependencies, observed state, attempts and failure. Normal job requests claim and run ready work. Use `workflow_advance` after completion and when resuming an in-progress workflow after restart. The `workflow_id` in a worker's job reply links it to the plan. A caller can retain the ID or recover it by retrying the original enqueue. Inspect is read-only and may report a running workflow with all jobs finished before the next advance settles it. Callers drive progress explicitly, one plan per request.

Retryable steps use the existing delay and attempt policy. A ready step retains its scheduled time. When a step exhausts its attempts or is cancelled individually, its blocked descendants are cancelled with `DEPENDENCY_FAILED`. Independent steps can still finish, after which advance records a failed workflow. Explicit cancellation of an active workflow records `cancelled`. Completed dependencies are immutable, and manual job retry is disabled for workflow members. Use a fresh workflow key for a deliberate replacement run. Workflow cancellation fences future completion. Effects from already started handlers remain subject to the existing at-least-once semantics.

## Atomic document attachment

`workflow_enqueue` may include one ordinary document mutation in `spec.document`. The mutation must name the same public collection as the workflow's authorized request scope. The write atomically commits the document, plan, jobs, indexes and quota in one shard. A failed document condition, invalid plan or exhausted quota rolls back all parts. An enqueue replay returns current state via the persisted fingerprint, with exactly one attached document commit. Resend the original request after `WRITE_OUTCOME_UNKNOWN`. Authorized document replay delivers the attached document's usual event.

```json
{
  "op": "workflow_enqueue",
  "spec": {
    "idempotency_key": "verify-import-1",
    "steps": [
      {"key": "prepare", "task": {"kind": "verify", "payload": {"phase": "prepare"}}},
      {"key": "check-left", "dependencies": ["prepare"], "task": {"kind": "verify", "payload": {"part": "left"}}},
      {"key": "check-right", "dependencies": ["prepare"], "task": {"kind": "verify", "payload": {"part": "right"}}},
      {"key": "finalize", "dependencies": ["check-left", "check-right"], "task": {"kind": "verify", "payload": {"phase": "finalize"}}}
    ]
  }
}
```

The atomicity boundary is one shard-local partition. Plan and job state use the existing SQLite WAL/FULL and Native transaction barriers. Tenant purge removes live workflow state. Existing archive retention governs prior backups. The initial workflow data format is experimental and requires this workflow-aware runtime for supported use. [Job limits and recovery](DURABLE_JOBS.md) · [Transaction contract](TRANSACTIONS.md) · [Manual workflow evidence](benchmarks/phase16-iteration4-workflows/README.md)

## Autonomous execution

Build with `workflow-runtime` to enable the autonomous runtime. Existing workflows remain manually operable. An embedded writer can run bounded ticks with `Tenant::advance_workflows`, `WorkflowTickOptions` and a per-scope `WorkflowCursor`. The server also accepts a trusted local configuration list of up to 16 explicitly authorized scopes.

    {
      "workflow_runtime": [
        {
          "credential_id": "<writer credential ID>",
          "collection": "notes",
          "wake_on_status": true,
          "options": {
            "worker_id": "notes-runner",
            "retain_terminal_ms": 86400000,
            "batch_reconciliation": true
          }
        }
      ]
    }

The service visits one configured scope per 250 ms monotonic tick and resolves its writer grant freshly. A scope with no current writer grant cannot mutate or start work. Each invocation examines up to eight workflow records, dispatches or reclaims at most one workflow step and admits only the registered built-in handlers. A cursor is a round-robin hint held by its caller. Restart reconstructs eligibility from stored jobs, plans, schedule records and leases. A competing worker, manual advancement or cancellation still uses the same transaction preconditions. Lease generation and completion receipts retain the existing at-least-once contract.

With `batch_reconciliation` enabled, a built-in handler's durable completion and its applicable dependency, workflow status, quota and queue-index changes commit together in the same authenticated partition. The scheduler first persists the fenced lease. It executes the handler outside the writer transaction, then stages the result from a fresh workflow snapshot. Compare-and-swap retries reuse that result and validate the same lease generation. External workers and manual job completion keep their existing separate transitions. The option defaults to false.

With `wake_on_status` enabled, the server also consumes scoped system-authored workflow status events as discovery hints. A wake holds one cursor per configured scope, reads at most eight records per verification page and waits at least 100 ms before starting its next watch. It revalidates the configured writer and collection before reading events, and the normal tick authenticates again before mutating. The periodic poll still runs for unobserved work, delayed or reclaimed steps, lost hints and recovery. Event wakeups carry no ownership or durability contract. The option defaults to false. [Runtime comparison](benchmarks/phase16-iteration6-workflows/README.md)

The optional per-scope `continue_after_commit` requires `batch_reconciliation`. After a successful built-in step it allows one more handler in the same configured scheduler cycle. One empty round-robin wrap can be crossed before that handler. Each tick revalidates the writer and retains the existing transaction and lease boundaries. The cycle shares the existing scheduler deadline and the periodic recovery poll stays active. The option defaults to false.

Set `foreground_aware_continuation` alongside `continue_after_commit` to defer each optional dispatch after 25 ms in the current cycle or when the existing runtime reservation counters show voice or other foreground writes. Reservations held by bulk alone do not veto continuation. This policy samples occupancy at dispatch and cannot preempt a running handler. The scheduled first tick, replay, polling and durability contracts remain in force. Read pressure is evaluated in the local benchmark and is outside this reservation signal.

The embedded schedule API provides `schedule_workflow`, `inspect_workflow_schedule` and `control_workflow_schedule`. Templates accept a first Unix timestamp and an optional interval from one second to one year. Omit the interval for a one-shot occurrence. Each scope keeps at most 64 schedules, including terminal identities, with up to 24 KiB per template. At most one due template is dispatched per tick. A recurring template coalesces downtime to the latest eligible slot. The slot identity, schedule cursor and workflow enqueue commit in one transaction. A refused activation leaves the durable schedule unchanged and still allows existing workflows to release active capacity. Pause preserves the cursor and resume uses the same coalescing rule. Cancellation fences future activations at its commit boundary. A workflow committed before that boundary keeps its own cancellation lifecycle. Scheduled timestamps and lease expiry use wall time. Monotonic tick pacing skips missed polls.

## Observed workflow status

`workflow_enqueue_observed` explicitly opts a workflow into durable progress events. It accepts the same spec as `workflow_enqueue`, with a separate enqueue fingerprint. The attached document and initial status commit together when present. Status events mark creation and committed advancement or cancellation. A running event may signal newly ready steps. The normal authorized workflow view provides current per-step details.

An authenticated embedded reader obtains its initial workflow and cursor with `workflow_watch_snapshot`. The operation checks the partition event head around a single workflow snapshot and retries if the head changes. It returns `RESYNC_REQUIRED` if the bounded attempts are exhausted. The returned filter reuses normal scoped event replay, `Subscribe` or `Follow`, including signed reconnect and retention checks. The event operation is `workflow_status`, the topic is `relaydb.workflow.status.v1`, and the existing label carried in `conversation_id` holds the lifecycle state. Apply only events with the system-authored operation `workflow_status` or the equivalent `is_workflow_status` check. Application documents can supply the same topic and ID in ordinary operations. Document subscriptions skip workflow status events while keeping their durable cursor current. Resume behind the retention floor requires a fresh snapshot. The first runtime exposes initial status and schedule controls through the Rust API, with a local CLI observed enqueue and the existing authenticated event transports for delivery.

## Terminal payload retention

Retention is disabled when `retain_terminal_ms` is omitted. With an explicit age from one second to ten years, one tick can compact a terminal workflow and its terminal jobs plus one standalone terminal job. Active plans, blocked dependencies and leases remain intact. Compaction removes stored verifier payloads, result values and failure details while retaining the workflow and job identities, timestamps, outcomes, failure codes, lease history and idempotency digests. Retired job and workflow views carry an explicit timestamp. A retired failed standalone job requires a fresh explicit enqueue key if it needs to run again.

The byte quota credits released task bytes. Retained identity and receipt limits continue to bound the collection. The configured age is eligibility for a bounded visit. Backups and archived history retain their own policy. Runtime and observable workflow qualification results are recorded with the remaining dedicated sustained gate. [Automatic workflow evidence](benchmarks/phase16-iteration5-workflows/README.md)
