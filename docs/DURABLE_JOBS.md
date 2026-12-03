# Experimental durable jobs

Build with `--features durable-jobs` to enable the existing embedded runtime and local CLI job operations. The default build reports the capability as disabled. Jobs always require an authenticated partition credential. Each job belongs to one tenant, one partition, and one authorized project collection. The storage engine uses its existing transaction, WAL, backup and recovery paths. Absent an explicit compatibility release, this initial internal job schema is experimental.

## Client contract

Use `Tenant::durable_job(collection, request)` with the types in `relay_core::durable_jobs`. Local CLI users can inspect support without opening a database, then submit a typed request on standard input with their authenticated API key. A build without the experiment returns `UNSUPPORTED_CAPABILITY` for the job command. Provision keys using the existing operator flow. Keep keys out of shell history and logs.

```sh
relaydb jobs-capabilities
relaydb --data-dir /path/to/isolated/database jobs notes <<'JSON'
{"op":"enqueue","spec":{"idempotency_key":"verify-release-v1","task":{"kind":"verify","payload":{"release":1}},"max_attempts":3,"priority":0,"retry_delay_ms":1000}}
JSON
relaydb --data-dir /path/to/isolated/database jobs notes <<'JSON'
{"op":"run_once","worker_id":"local-worker","claim_key":"claim-release-v1"}
JSON
```

The idempotency key yields a stable ID within the queue. An exact enqueue retry returns the current durable job. Different input under the same key returns `IDEMPOTENCY_CONFLICT`. Scheduling uses nonnegative Unix milliseconds, with absent `run_at_ms` defaulting to acceptance. Ready jobs are considered from priority 3 to 0, then by due time and opaque ID. Claims seek bounded due and expired-lease ranges. A competing request can exhaust its candidate budget and find no available work. Repeat with appropriate pacing and a fresh claim key for a new attempt. Each claim or retry increments the lifetime attempt count only on acquiring a lease.

Lease acquisition, renewal, completion and retry update the authoritative job and ordered pointers atomically by version precondition. A claim stores a receipt bound to the credential, worker ID and lease duration. Replay within the same active generation returns that lease. A retired claim key cannot claim another job. Completion and failure check the generation and original credential. Repeating an acknowledged state transition can recover its result while the originating attempt is still the latest transition. A fixed `run_once` replay can recover the same finished attempt without rerunning the handler. A manually renewed lease supplies an absolute, bounded expiration. Jobs observe lease expiration against wall time as transitions are prepared and use the transactional version check to arbitrate a race at that boundary. A reclaimed lease always fences older completions.

Abandoned leases are recovered on a subsequent claim. The queue releases the lease, applies the configured bounded delay, and either schedules the same job or records terminal failure after the allowed attempts. An authorized operator can retry a failed job by giving its current failed attempt number. The generation remains monotonic. Cancellation removes an active job's pointer and fences further completion. Already-started maintenance cleanup has its existing idempotent effect and may finish. A terminal cancellation request returns the durable terminal state.

### Atomic batches

The same authenticated Rust and CLI paths accept `enqueue_many`, `claim_many`, `renew_many` and `complete_many`. Discovery reports `max_batch_size` and `max_batch_request_bytes`. Each request applies to one project collection in the credential's tenant and partition. The transaction covers job records, due or expiry indexes, quota updates and claim receipts together. A request contains 1–8 entries and at most 40 KiB of encoded input. The existing durable shard transaction permits up to 32 mutations. A claim uses at most 25 and a renewal at most 24. The runtime retains four request slots and one local built-in worker slot.

| Request | Input and order | Replay and error behavior |
| --- | --- | --- |
| `enqueue_many` | `specs` in result order | A matching key replays the current job. Changed input for a key rejects the whole write. Duplicate keys in a single request are invalid. |
| `claim_many` | `worker_id`, `claim_key`, `lease_ms`, `limit`. Result order is descending priority, then due time and job ID within the bounded snapshot. | A successful claim returns up to `limit` available jobs and one durable claim receipt. The key binds the credential, worker, duration, limit and ordered lease generations. Exact retry returns the existing leases while all are current. A stale member rejects the replay. An empty claim has no receipt. Use fresh keys for subsequent work. |
| `renew_many` | `renewals`, each with `id`, `generation` and `expires_at_ms` | Every member must be held by the current credential in its specified generation. An identical renewal is idempotent while the lease remains current. Any invalid member rejects the whole write. |
| `complete_many` | `completions`, each with `id`, `generation` and `result` | Reuses the single-completion receipt and fencing. Exact completion replays also work through the single-job API. Any invalid member rejects the whole write. |

The reply has `kind: "batch"` and an ordered `jobs` list. Duplicate IDs in renewal and completion batches are invalid. A caller can retry a `WRITE_OUTCOME_UNKNOWN` with the original identifiers, generations and payloads. If lease time has elapsed or another operation has superseded an observation, inspect the jobs or request a fresh claim. The batch and single claim-key namespaces are distinct. The expiry sweep preceding a claim retains its separate maintenance transaction semantics, so reclaim can make progress even when the subsequent claim returns no jobs. Claims hold at most eight ordered entries per priority and one pinned document view. Renewals and completions perform bounded authoritative hydration and retain CAS checks when committing. These operations use the existing at-least-once contract.

## Bounded operations

| Limit | Initial behavior |
| --- | --- |
| Runtime job request slots | Four. Excess calls return `OVERLOADED`. |
| Built-in worker slots | One explicit `run_once` per runtime. |
| Ready or expired rows per ordered range | Eight. Claims check at most four priority ranges and one expiry range. |
| List page | 1–16 jobs, ordered by ID with an exclusive continuation. |
| Active queue | 1,024 records or 4 MiB of encoded tasks per authorized project collection. |
| Retained queue | 4,096 records or 16 MiB of encoded tasks per collection. Results, pointers and receipts are individually bounded in addition. |
| Input and output | 4 KiB verify payload, 1 KiB completion result, 512-byte failure detail. |
| Attempts | 1–8 attempts per cycle and 3 operator retry cycles. |
| Lease and delay | 20–120,000 ms lease, at most 60,000 ms retry delay. |
| Built-in handler deadline | Five seconds. The initial lease for `run_once` is 30 seconds. |

Metadata and claim receipts persist until tenant purge. The retained cap keeps audit history and idempotency bounded. The optional workflow runtime can retire terminal task payloads and credit their bytes while retaining identities and receipts. Installations that reach the retained identity cap still require a lifecycle policy. The CLI uses the normal local database lock. Run embedded operations in the database-owning process when serving traffic. [Runtime scope and retention](DURABLE_WORKFLOWS.md#terminal-payload-retention)

The `verify` handler returns a deterministic digest of canonical JSON. The `purge_expired_memory` handler reuses one bounded page of at most four expired records in shared memory under the same collection grant. The target remains the same when a different authorized writer claims the job. It uses the existing maintenance permit and memory expiry policy. Other job operations use bulk write admission and its ordinary deadline and reservation contracts. Job state does not appear in ordinary document change replay. Write acknowledgements and retries have the same durability semantics as other partition operations. The worker holds its finite permit while executing a handler and updating durable state.

Execution is **at least once**. The expiry effect and job completion are separate shard-local operations. Retrying a cleanup may see other records that have expired since its previous attempt. A failed or interrupted worker therefore cannot establish exactly-once external effects. A backup preserves job identities, receipts and state at the captured snapshot. An unexpired lease restored from a backup remains historical state for the original credential until it expires or is cancelled. Tenant purge removes live queue state and credential grants while backup retention follows the existing archive policy. [Transactions](TRANSACTIONS.md) · [Memory retention](memory/PRIVACY.md)

## Verification

The focused tests cover duplicate enqueue, competing claimers, lease credential fencing, renewal, exact retry, worker process termination and reopen, automatic exhaustion, operator retry, cancellation, safe handler dispatch, input and queue limits, backup restore, tenant purge, and scoped CLI denial. [Test and benchmark evidence](benchmarks/phase16-durable-jobs/README.md)

The batch regressions cover rollback on mixed valid and invalid members, ordered replay, competing claims, large CLI inputs, tenant and credential scope, and every acknowledged batch lease after worker termination and reopen. [Iteration 3 job evidence](benchmarks/phase16-iteration3-jobs/README.md)

The separate `durable-workflows` build capability runs dependency plans through this same queue. A job in a workflow carries its `workflow_id`. A blocked dependency is visible for inspection and consumes active quota until it becomes ready or is cancelled. [Workflow operations and recovery](DURABLE_WORKFLOWS.md)
