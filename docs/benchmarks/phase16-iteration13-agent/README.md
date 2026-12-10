# Iteration 13 scoped tool execution and context checkpoints

The opt-in execution ledger uses the existing durable job namespace. Task and policy revisions fence attempt admission and completion. A stable request key and a versioned state transition distinguish an authorized start from replay. The execution client owns external dispatch, and unknown outcomes need explicit reconciliation. The context checkpoint persists a bounded reference manifest, then revalidates its sources under the live agent scope on resume. [Tool ledger contract](../../AGENT_TOOL_EXECUTION.md) · [Context checkpoint contract](../../UNIFIED_AGENT_CONTEXT.md#experimental-durable-context-checkpoints)

## Focused local verification

```sh
cargo test --locked -p relay-core --features agent-context-checkpoints,native-shared-wal --test unified_agent_context
```

Both tests passed. The new case exercises SQLite WAL/FULL and Native global WAL. It checks per-agent policy and approval, racing replay, denial of unknown retry, explicit reconciliation after clean reopen, stale attempt rejection, and denial of cross-task or cross-agent attachment. A second clean reopen verifies bounded context rehydration. The case then verifies invalidation after memory correction, forgetting, policy disable, cancellation and credential revocation. The fixture uses deterministic JSON outcomes. Test elapsed time is not a request latency benchmark. [Final test run](embedded-quotas.log) · [Source and fixture fingerprints](source-and-fixtures.sha256) · [Executable fingerprint](embedded-executable.sha256)

The first compile exposed a concurrent Native encoding receiver error. The first successful compile then exposed the existing object-body requirement for private quota documents. Both failures remain available and the final run used object quota rows. [Initial compile](embedded-first.log) · [Object-body failure](embedded.log)

## Default-stack agent routes

The first all-feature workspace run recorded stack overflows in two legacy agent tests. Unified checkpoint assembly was carried inline as one branch of the shared async command dispatcher. Boxing that branch confines its future state to requests that select it. Both all-feature test targets then passed with the default runtime stack, including the two previously failing routes.

```sh
cargo test --locked --offline --workspace --all-features --test agent_cli --test agent_api --no-fail-fast
```

[All 10 targeted test results](normal-stack-agent.log) · [Dispatcher and executable fingerprints](normal-stack-agent.sha256)
