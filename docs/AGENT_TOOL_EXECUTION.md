# Experimental durable tool execution

Enable `agent-tool-execution` on RelayDB. The feature records authorization, attempts and outcomes under the existing partition-local job store. RelayDB stores decisions. The application invokes tools and owns external effects.

Authenticated capability discovery exposes `agent_tool_execution`. Send these operations through the existing command transport as `durable_workflow`, using the task's collection and wrapping the operation in `{"op":"tool_execution","request":{...}}`. The local CLI `jobs <collection>` accepts the same inner workflow request.

## Policy and approval

An unscoped tenant provisioning writer sets each registered agent's allowed operation, approval requirement and attempt limit. Registered agents and delegated keys cannot grant themselves capabilities.

```json
{
  "op": "set_policy",
  "agent_id": "<registered agent>",
  "operation": "verify",
  "enabled": true,
  "approval_required": true,
  "max_attempts": 1,
  "allow_retry": false
}
```

A registered task owner submits `request` with `task_id`, `task_version`, a stable `call_key`, `operation`, `arguments` and `ttl_seconds`. The same agent, task and call key select one stable call ID. Changing the request under an existing identity conflicts. The stored authorization pins the policy record and exact active task revision. A policy or task change fences further execution and context attachment.

## Attempt and outcome protocol

Each `transition` specifies `id`, `expected_revision`, a stable `operation_key` and a typed `action`. An approval-required call starts pending. The tenant provisioning writer performs `approve`. The registered task owner performs `start` with `lease_seconds` in 1–120. The successful start response carries `execute:true` and the attempt number. An identical replay returns the current receipt for the last transition with `execute:false`. The caller verifies the live lease before starting external work.

The owner uses `complete` with the current `attempt` and `result`, or `fail` with that attempt and a definitive failure `code`. Completion publishes the result and its identity together. A missing, ambiguous, cancelled or late outcome must be recorded through `mark_unknown` for its attempt. Cancelling a running attempt also records unknown. An expired execution lease disallows late completion, and an explicit unknown transition records that the prior effect may have happened.

The tenant provisioning writer can reconcile only an unknown attempt and must provide an independently determined `outcome`, either completed with a result or failed with a code. A known failure can be retried only through an explicit `retry` and only within the policy's limit. Unknown state carries no execution permission. Operators must verify or reconcile their external system before authorizing another attempt. External systems retain their own idempotency contracts.

An `inspect` result includes call revision, task and agent association, attempt state and the completed result identity. Requests and results are limited to 2 KiB each, with at most 256 call identities and 256 policy identities per collection. Calls expire within seven days. Once expired, reads redact payloads and the operator can use `expire` to remove payloads from the durable row. Identity tombstones stay retained and count toward the pilot quota. A policy itself may be disabled by its operator. Credentials and private reasoning belong outside arguments, outcome payloads and audit data.

## Context attachment

Enable `agent-context-checkpoints` to compose tool results in the existing unified agent context. Select each completed ledger result by exact `id` and `revision` in `task.ledger_tools`. Results belong to the same registered owner, task, exact task revision and collection. Their policy must still authorize that binding. The API does not follow an independent ordinary document reference for this ledger section. [Unified context contract](UNIFIED_AGENT_CONTEXT.md)

The embedded test exercises SQLite and Native with a deterministic outcome. It checks denied policy administration, approval, racing identical start requests, refusal to retry unknown, restart, explicit reconciliation, old attempt rejection, and cross-task result denial. [Regression test](../crates/relay-core/tests/unified_agent_context.rs)
