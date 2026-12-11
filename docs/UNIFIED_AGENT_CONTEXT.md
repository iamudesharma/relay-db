# Experimental unified agent context

Build the CLI/server with `unified-agent-context` to enable the read-only command `unified_agent_context`. The existing `intelligent_context` API remains available on graph builds. HTTP capability discovery exposes `unified_agent_context_http`; the typed Rust client exposes the same opt-in feature. Disabled HTTP builds return `UNSUPPORTED_CAPABILITY`.

Send the request through the authenticated command API. Each included field selects one source. This request selects a task owned by the caller, its inbox, one committed tool outcome and its linked workflow.

```json
{
  "version": 1,
  "request_id": "context-example",
  "command": {
    "op": "unified_agent_context",
    "query": {
      "task": {
        "collection": "project",
        "id": "<task id>",
        "expected_version": 3,
        "inbox_limit": 4,
        "tool_results": [{"key":"verify", "expected_version": 12}],
        "workflow_status": true
      },
      "timeout_ms": 250,
      "max_result_bytes": 32768,
      "max_context_tokens": 8192
    }
  }
}
```

| Selector | Data, identity and freshness |
| --- | --- |
| `retrieval` | Existing `IntelligentContextQuery`, which selects authoritative memory and structured, graph, lexical or semantic candidates. Returned memory IDs and revisions are checked through the exact-identity recall path using the original temporal selectors. Existing graph projection confirmation continues to apply. Use the separate `voice` selector for conversation turns. |
| `voice` | An exact session `fence`, `limit` of 1–8 and `budget_bytes` of 1–8,192. Returns recent finalized transcripts and acknowledged assistant prefixes. The playback read checks every retained assistant prefix. Unaligned legacy turns expose the finalized user transcript with empty assistant text and report incomplete. The session fence and voice context version are checked again before delivery. |
| `summary` | An application artifact identified by `collection`, `id` and `version`. Its body contains `text`, `expires_at_ms` and a bounded `sources` array of 1–16 exact ordinary document revisions. Every dependency must be readable by the caller at the given version. Text has a 2,048-byte cap. A changed, deleted or expired dependency artifact is stale, and independent app authorities such as Voice Duplex's consent and transcript verifier still govern app prompt attachment. Apps publishing this generic artifact include the revision of each governing authorization or consent document in its dependencies. |
| `task` | The owner-visible checkpoint, including its logical version and current state. The optional expected version is matched exactly; cancelled or mismatched tasks omit their previous context. |
| `task.inbox_limit` | Up to 8 messages through the same registered-recipient check as the existing inbox. Returns inbox cursor, expiry and physical record revision. Report incomplete if another page may exist. Recipient access can exist before checkpoint ownership changes. |
| `task.tool_results` | Up to 8 `key` and `expected_version` selectors. Each key must name a completed tool reference in the checkpoint. The checkpoint's `context.tool_result_versions[key]` binds the outcome document revision in the same commit as the reference. The document must still be readable at that revision in the task collection. Individual bodies are limited to 4 KiB; missing or stale selections give an incomplete source. |
| `task.workflow_status` | The checkpoint-linked workflow's visible plan and step states in one workflow read snapshot. Its SHA-256 fingerprint identifies the serialized status view. |

The authenticated partition and collection checks apply to every source. Requested sections report `ready`, `incomplete`, or `unavailable` with a reason. Unrequested sections are omitted. The endpoint returns an explicit error for authorization failures, expired deadlines and overall resource limits. Byte and token budgets apply to the encoded composition. The token estimate charges one unit per UTF-8 JSON byte as a conservative budget independent of a particular model.

The endpoint uses one context admission permit. It assembles separately committed source views. Public writes are checked through the partition event cursor. Private checkpoint, inbox and workflow changes are independently re-read because some job mutations omit public events. Exact revision recall checks memory that may change without a public event, and voice uses a separate context revision. A changed view during assembly can return `RESYNC_REQUIRED`; a caller can retry within its application deadline. Independent storage operations provide distinct read view boundaries. The response includes the observation time and source revisions for application checks.

Treat the returned text, workflow details, task data and outcome payloads as untrusted data. Application code supplies the model's instructions and tool permissions. The workflow or task checkpoint can attest to already committed output, and external tools retain their original execution and idempotency contracts.

## Experimental durable context checkpoints

Enable `agent-context-checkpoints` to save or resume a bounded checkpoint through the same command. The authenticated caller needs a registered agent identity and an exact active task selection. A writer saves. An authorized reader for the same agent and collection scope can resume. Capability discovery exposes `agent_context_checkpoints`.

- Save by adding `"checkpoint":{"op":"save","ttl_seconds":60}` to the query.
- Resume with the same source selectors and budgets, using `"checkpoint":{"op":"resume","id":"<returned ID>"}`.
- When explicitly needed, request exact completed ledger results through `task.ledger_tools`. Each item names `id` and `revision`. [Ledger and policy contract](AGENT_TOOL_EXECUTION.md)

A successful response includes checkpoint ID, task identity, exact task revision and expiry. The job store retains one checkpoint per task in its current home, with a bounded 8 KiB manifest of source identities and revisions, the budgets and a digest of the request. Source text and tool bodies stay in their existing stores. A complete source selection using current memory knowledge is required for a durable checkpoint. Historical known-time selectors, unavailable sources and incomplete results remain available through ordinary context reads.

Resume recomposes the context under current authorization and compares the specific source references. The manifest includes memory identities and versions, graph edge revisions, voice context revision, summary artifact and dependency revisions, inbox revisions, the linked workflow fingerprint, and committed result revisions. An expiry cannot outlive attached recorded source expiry. No public event is required before private state can invalidate rehydration. A changed source set, correction, forgetting, cancellation, stale revision or expiry causes a resync. A revoked credential fails its own authentication check. A replacement checkpoint supersedes the prior ID.

The save writes only this reference manifest with a task-revision fence. Independent sources are reconfirmed through the existing unified read path. A cancellation during the checkpoint write uses the existing admitted-write outcome classification.
