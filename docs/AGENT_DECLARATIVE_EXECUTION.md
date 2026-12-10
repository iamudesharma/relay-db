# Declarative agent tasks

The opt-in `agent-declarative-execution` feature extends durable task checkpoints and the execution ledger. Discover the feature through the authenticated agent capabilities or durable-job capabilities. The HTTP command remains `durable_workflow`. Task operations use its nested `task_checkpoint` request, and ledger operations use `tool_execution`.

SQLite remains the production backend. External applications run model inference and registered tool handlers. The ledger issues permission to begin an attempt, and independent reconciliation records an observed outcome when an attempt may have run. A process can fail after receiving permission and before recording its result, so workers must treat an uncertain attempt as potentially executed.

## Definition and progress

A registered agent with a write credential can submit `start_declared`. A version 1 definition has one to eight named steps, a deadline from one second to 24 hours, an attempt cap per model or tool step, context byte and token limits, and a delegation budget of zero or one. A task can also carry a reference to an existing workflow. The definition and initial task context are immutable.

```json
{
  "op": "start_declared",
  "idempotency_key": "review-record",
  "context": {},
  "definition": {
    "version": 1,
    "ttl_seconds": 600,
    "max_context_bytes": 8192,
    "max_context_tokens": 2048,
    "max_tool_attempts": 1,
    "max_delegations": 1,
    "steps": [
      {"kind": "model", "key": "plan", "operation": "local-plan", "skip_next_unless": "requires_review"},
      {"kind": "approval", "key": "confirm-review"},
      {"kind": "tool", "key": "record", "operation": "record-review"}
    ]
  }
}
```

Use the declared step key as the ledger `call_key` and the current task version as `task_version`. The registered operation must match the current step and have an enabled policy for the current agent. The operation policy can require an independent approval and can reduce the task's attempt limit. Workers should execute only when a successful ledger response contains `execute: true`.

Advance a finished step with a task `transition`, the current task version, a distinct operation key and this action.

```json
{"action": "advance_declared", "evidence": {"kind": "ledger", "id": "<call id>", "revision": 3}}
```

RelayDB checks the committed completion, its exact revision, its task and owner, the current operation policy and the deadline. The task stores only the receipt reference. An optional `skip_next_unless` reads a top-level boolean field from that committed output. A false value skips only the immediately following step. A missing or non-boolean field rejects the transition. A condition never changes the registered operation or its approval policy.

An unscoped tenant provisioning writer advances an explicitly declared approval step with `{"action":"advance_declared","evidence":{"kind":"approval"}}`. The task completes when the final step has a receipt. Explicit cancellation prevents new execution and makes a running attempt uncertain. Deadline expiration prevents dispatch, progress mutations and context assembly. The owner may still cancel after the deadline.

## Delegation and context

The existing `offer` and `accept` operations transfer ownership to one registered peer in the same tenant and partition. The recipient must authenticate as the offered peer to accept. Use a scoped [agent inbox message](AGENT_INBOX.md) to notify that peer and include the offered task ID and revision. The ledger reserves a declared step against the same task row used by delegation. An outstanding offer blocks new dispatch, and an existing reservation blocks a new offer. Recheck the task and ownership before acting on an inbox notification.

Context requests for a declared task must fit the declared byte and token budgets. The byte budget can be up to 32 KiB and the token budget can be up to 8,192 conservative tokens. Unified context applies its own minimum request limits and counts serialized bytes conservatively as tokens. Context checkpoints remain subject to the exact task version, source revisions and the earliest source or task expiry.

## Retention and recovery

The ledger distinguishes expired output from unresolved execution. An expired unresolved attempt appears as `unknown` with redacted arguments and output, and an administrator can mark an expired running attempt unknown and reconcile its observed outcome. The task's deadline remains in force after reconciliation.

A provisioning writer can run `{"op":"retire_page","after":null,"limit":4}` through the existing ledger request. It scans at most four rows per page and returns the counts scanned, payloads retired, unresolved attempts preserved and the optional next cursor. Use the returned cursor to continue or repeat the previous page after an interruption. The maintenance pass scrubs expired resolved payloads and retains call identities, request fingerprints, outcome receipt identifiers and latest operation receipt. Unresolved attempts retain reconciliation data. Tombstones still count toward ledger quotas. These operations describe logical retirement.

Run the focused verification with `cargo test --locked -p relay-core --features agent-declarative-execution,native-shared-wal --test agent_declarative_execution`.
